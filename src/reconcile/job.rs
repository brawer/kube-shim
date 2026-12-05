//! Job state machine. Phase 6 built it fully mocked; Phase 8 made volume
//! create/delete real; Phase 9 made the rest of the pipeline real too --
//! real worker VMs, real firewall rules, real volume attachment. Phase 10
//! closes the very last gap: `ContainerRunning` now genuinely detects
//! completion over SSH (`src/ssh.rs`), fetches the real exit code and full
//! container logs, and splits the `Succeeded`/`Failed` fork for real --
//! nothing in this pipeline is mocked or simulated anymore.
//!
//! **This replaces, not extends, Phase 9's own completion mechanism.**
//! Phase 9's `ContainerRunning` polled `get_server` and treated the worker
//! powering itself off (cloud-init's last action) as "done", specifically
//! because no SSH client existed yet to do better. Now that one does,
//! `bootstrap/cloud-init-template.sh` no longer powers the VM off at all --
//! it stays running (and billing) until the shim itself notices completion
//! over SSH and moves on to real cleanup (`VolumeDetaching`/`VMTerminating`
//! delete it shortly after, whether it's still running or not; UpCloud's
//! `delete_server` doesn't require a server to be stopped first). This is
//! a deliberate trade, not an oversight: a shim that crashes between the
//! container finishing and noticing it now leaves the worker running
//! (and billing) indefinitely, with nothing to stop it, where Phase 9's
//! mechanism would have self-terminated on a timer regardless. Closing
//! that gap for real means giving every state a timeout -- already
//! Phase 11's own stated job ("Reconciliation Hardening" lists volume/
//! VM/firewall timeouts as its own deliverable) -- rather than growing a
//! second, cruder timeout mechanism here just for this one transition.
//!
//! **Phase 11 closes that gap, plus two more real ones:**
//! - `advance_all` now enforces both `activeDeadlineSeconds` (the job's
//!   own declared worst-case bound, from `created_at`) and a uniform
//!   5-minute stuck-state timeout (from `last_transition_time`,
//!   reusing `RETRY_ESCALATION_THRESHOLD`) for every state short of
//!   `Succeeded`/`Failed` -- see `is_pre_completion_state`,
//!   `active_deadline_seconds`, and `force_failed`. `ContainerRunning` is
//!   exempt from the 5-minute timeout (issue #129): a started container
//!   is bounded by `activeDeadlineSeconds` only, and one that never got a
//!   container ID fails after `CONTAINER_START_TIMEOUT`. Either bound firing
//!   forces the job straight to `"Failed"`, which rejoins the normal
//!   `VolumeDetaching`/`VMTerminating` cleanup path rather than needing
//!   its own cleanup logic.
//! - `handle_volume_pending`/`handle_vm_pending` now check for an
//!   already-existing, untracked volume/VM (by its exact expected
//!   title) before creating a new one -- closing the window where a
//!   crash between a real `create_volume`/`create_server` call
//!   succeeding and the corresponding DB row committing would otherwise
//!   launch a second, billable duplicate on the next retry. Orphan
//!   scanning (Phase 8/9) was already a backstop for this, eventually --
//!   this avoids creating the duplicate in the first place.
//! - Both `UpCloudProvider`'s HTTP client (`src/providers/upcloud/
//!   mod.rs`) and `src/ssh.rs`'s connections now have real timeouts --
//!   previously, a hung network call to either could block an entire
//!   reconciliation tick indefinitely, which no amount of state-level
//!   timeout logic here would ever notice or recover from.
//!
//! **Two real findings from Phase 9, still true, changing the pipeline's
//! shape from what was originally planned:**
//!
//! 1. **State order.** The original state list (see this project's own
//!    history) had `VolumeAttaching`/`VolumeAttached` *before* any VM
//!    states -- impossible for real: `attach_volume` needs a server UUID
//!    that doesn't exist until a VM is created. `STATE_SEQUENCE` below
//!    reorders VM creation before volume attachment.
//! 2. **Firewall timing.** UpCloud firewall rules are enforced the moment
//!    they're accepted (modulo ~1-2 min propagation, Phase 7), but cloud-
//!    init inside the VM starts running the instant it boots -- entirely
//!    outside this reconciliation loop's control. If firewall rules waited
//!    until the VM was confirmed `started`, the worker would sit fully
//!    open to the internet for its entire boot+`apt-get install podman`
//!    window. So `FirewallApplying` runs immediately after `VMPending`
//!    (server creation), not after `VMCreating` -- as early as physically
//!    possible, minimizing (not eliminating -- the propagation lag is
//!    real) that exposure window.
//!
//! **A third, smaller finding:** `VolumeDetaching`'s real handler now
//! calls `detach_volume` before `delete_volume` (there wasn't a VM to
//! detach from in Phase 8). A retry of this same state after a failed
//! `delete_volume` would call `detach_volume` again on an
//! already-detached volume -- treated as non-fatal (logged, not
//! retried-on) rather than blocking cleanup forever on a call that only
//! ever needs to succeed once; see `handle_volume_detaching`'s own docs.
//!
//! **Two kinds of "not yet" are tracked differently, deliberately.** A
//! one-shot action (`VolumePending`, `VMPending`, `FirewallApplying`,
//! `VolumeAttaching`, `VolumeDetaching`, `VMTerminating`) records a
//! failure via `record_failed_attempt` when its real call errors --
//! that's an actual problem worth escalating to `error` after 5 minutes
//! (see `RETRY_ESCALATION_THRESHOLD`). A polling state
//! (`FirewallVerified`, `VMCreating`, `ContainerRunning`) waiting for a
//! resource to reach a target state it hasn't reached *yet* is not a
//! failure -- normal boot time, normal propagation lag, normal container
//! runtime -- so it only logs at `debug` and never touches
//! `retry_count`/`last_error`. (`ContainerConfiguring` waiting for a
//! fresh worker's SSH is polling too, but keeps the SSH error in
//! `last_error` so a StateTimeout can say why, issue #160.) Phase 11 closes the gap this used to leave
//! open (a resource that never reaches its target state polling
//! silently forever) with a *separate* mechanism layered on top in
//! `advance_all` -- the uniform stuck-state timeout, driven by
//! `last_transition_time` regardless of whether this tick's own handler
//! even runs -- rather than teaching every polling handler its own
//! timeout logic individually.

use crate::api::log_filter;
use crate::providers::{
    CloudProvider, CreateServerRequest, CreateVolumeRequest, FirewallAction, FirewallDirection,
    FirewallFamily, FirewallRule, ProviderError,
};
use crate::shutdown::Shutdown;
use crate::{cloud_init, container_env, job_resources, pricing, ssh, volumes, workload};
use anyhow::Result;
use chrono::Utc;
use serde_json::Value as JsonValue;
use sqlx::{Row, SqlitePool};
use std::sync::Arc;
use uuid::Uuid;

/// The full pipeline a job run passes through -- see this module's own
/// top-level docs for why the order isn't a straight reading of
/// docs/IMPLEMENTATION_PLAN.md's original "Reconciliation Loop State
/// Machine" diagram (that diagram is updated to match this, not the other
/// way around). The real `Succeeded`/`Failed` fork (Phase 10) isn't in
/// this array at all -- `"Failed"` is a lateral branch `next_state`
/// special-cases, not a state ever reached by walking forward from
/// `"Created"`; see that function's own docs.
///
/// **No `"BudgetWait"` state** -- Phase 14b's first attempt at the
/// rolling budget guard added one (a job that couldn't afford to
/// launch sat here, retried until `activeDeadlineSeconds` gave up on
/// it), but that turned out to be more machinery than the problem
/// needed: the guard is now checked at *admission* time instead
/// (`pricing::check_budget`, called from `api::job::create_job` and
/// `reconcile::schedule::create_job_run` before a `jobs` row is ever
/// created at all), the same way a real cluster's `ResourceQuota`
/// admission controller rejects synchronously rather than creating a
/// pending object. Every row that exists in this table has therefore
/// already been admitted -- there's no "waiting to find out" state to
/// represent here.
pub(crate) const STATE_SEQUENCE: &[&str] = &[
    "Created",
    "VolumePending",
    "VolumeCreating",
    "VolumeCreated",
    "VMPending",
    "FirewallApplying",
    "FirewallVerified",
    "VMCreating",
    "VMRunning",
    "VolumeAttaching",
    "VolumeAttached",
    "ContainerConfiguring",
    "ContainerRunning",
    "Succeeded",
    "VolumeDetaching",
    "VolumeDeleted",
    "VMTerminating",
    "Archived",
];

/// `Archived` is the only true terminal state in this pipeline -- even a
/// mocked "Succeeded" run still continues on to cleanup states, matching
/// how a real job run's lifecycle doesn't stop just because the workload
/// itself finished.
pub const TERMINAL_STATE: &str = "Archived";

/// How long a one-shot real action (see this module's top-level docs for
/// the one-shot/polling distinction) will keep silently retrying (still
/// every tick, just at `warn` level) before escalating to `error` --
/// observability only, not a give-up-and-clean-up mechanism. That's Phase
/// 11's job; see this module's own top-level docs on staying in scope.
const RETRY_ESCALATION_THRESHOLD: i64 = 5 * 60;

/// How long a job may sit in `ContainerRunning` before the worker has
/// written `/tmp/container-id.txt` (issue #129). Covers the image pull
/// and `podman run` itself, so it is generous enough for multi-GB images.
/// Once the container has an ID, only `activeDeadlineSeconds` bounds its
/// runtime, as in Kubernetes.
const CONTAINER_START_TIMEOUT: i64 = 30 * 60;

/// Start of the `last_error` that `ContainerConfiguring` records while the
/// worker doesn't accept SSH yet (issue #160). A StateTimeout in that state
/// quotes it, so the reason the worker was unreachable isn't lost.
const SSH_WAIT_ERROR_PREFIX: &str = "SSH to worker ";

/// How often a worker that still doesn't accept SSH gets logged at `warn`
/// (issue #160). Healthy workers accept SSH within about 10 seconds, so
/// waits shorter than this stay at `debug`.
const SSH_WAIT_LOG_INTERVAL: i64 = 60;

/// Reads the end of the worker script's status file, where the DNS
/// setup, the image pull's errors and "Starting container..." are
/// (issue #130). The start of the file is volume and podman setup.
const WORKER_STATUS_COMMAND: &str = "tail -c 4096 /tmp/job-status.txt";

use workload::WORKER_BOOT_DISK_GB;

/// Everything a job-advancing tick needs beyond the database: the real
/// `CloudProvider` to call, whether to actually call it, and the naming/
/// placement/credentials real calls need. Bundled into one struct (rather
/// than a long parameter list) since every real-work handler below needs
/// most of it.
#[derive(Clone)]
pub struct JobContext {
    pub provider: Arc<dyn CloudProvider>,
    /// From `config.toml`'s `[upcloud] dry_run`. Every state whose real
    /// action needs a previously-created resource ID (worker VM, volume)
    /// naturally no-ops in dry-run mode already, since dry-run never
    /// creates one to look up -- see this module's own top-level docs on
    /// why most states below don't need their own explicit dry-run
    /// branch. `VolumePending`/`VMPending` still log an explicit
    /// "DRY-RUN: would ..." line each, matching Phase 7's own convention,
    /// since those are the two places a dry-run trace actually has
    /// something distinct to say (size/tier, chosen plan).
    pub dry_run: bool,
    /// From `config.toml`'s `[shim] resource_prefix` (Phase 5) -- threaded
    /// through real volume/VM naming.
    pub resource_prefix: String,
    /// From `config.toml`'s `[upcloud] zone` (Phase 7).
    pub zone: String,
    /// From `config.toml`'s `[upcloud] worker_template_uuid` (Phase 9).
    pub worker_template_uuid: String,
    /// From `config.toml`'s `[upcloud] worker_ssh_public_keys` (Phase 9).
    pub worker_ssh_public_keys: Vec<String>,
    /// The shim's own current public IPv4, from `metadata::own_public_ipv4()`
    /// (Phase 9), computed once at startup and threaded through rather
    /// than re-queried every tick (it can't change while this process is
    /// running). `None` means "unknown" -- a worker VM created while this
    /// is `None` gets no inbound-SSH-allow rule at all, the safe direction
    /// to fail in, not a crash. See `src/metadata.rs`'s own docs for why
    /// this is queried dynamically rather than a static config value.
    pub own_public_ip: Option<String>,
    /// From `config.toml`'s `[upcloud] worker_ssh_private_key` (Phase 10).
    /// Empty means the shim can't SSH into any worker at all --
    /// `ContainerRunning` degrades to marking the job `Succeeded` with no
    /// real exit code or logs rather than polling forever (see
    /// `handle_container_running`).
    pub worker_ssh_private_key: String,
    /// Always `ssh::SSH_PORT` (22) in production -- a real worker VM's
    /// sshd never listens anywhere else. Exists as its own field only so
    /// tests can point `handle_container_running` at a local mock SSH
    /// server bound to an OS-assigned port, the same seam
    /// `UpCloudProvider::with_base_url` already gives UpCloud API tests
    /// (Phase 7).
    pub worker_ssh_port: u16,
    /// From `config.toml`'s `[shim] main_currency` (Phase 5, first real
    /// use in Phase 14a) -- every cost figure `handle_created`/
    /// `handle_container_running` compute is expressed in this currency,
    /// never the provider's own real billing currency directly (see
    /// `pricing::estimate_job_cost`'s own docs).
    pub main_currency: String,
    /// From `config.toml`'s `[upcloud] worker_plan_*_prefixes` (issue
    /// #85): which catalog plans the daily sync keeps as eligible.
    pub plan_filter: workload::PlanFilter,
}

/// The state one tick after `current`, or `None` if `current` is
/// `TERMINAL_STATE` or not a state this pipeline recognizes at all (e.g.
/// leftover data from a different schema version -- callers should leave
/// such a job alone and log a warning rather than guess).
///
/// `"Failed"` is deliberately *not* in `STATE_SEQUENCE` itself -- it's a
/// lateral branch `handle_container_running` (Phase 10) chooses instead
/// of `"Succeeded"` when the real exit code is nonzero, not a state ever
/// reached by walking the array forward from `"Created"`. It rejoins the
/// same cleanup path either way, so it just needs its own successor here.
pub fn next_state(current: &str) -> Option<&'static str> {
    if current == "Failed" {
        return Some("VolumeDetaching");
    }
    let index = STATE_SEQUENCE.iter().position(|state| *state == current)?;
    STATE_SEQUENCE.get(index + 1).copied()
}

/// True for every state strictly before `"Succeeded"` in `STATE_SEQUENCE`
/// -- the states Phase 11's `activeDeadlineSeconds`/stuck-state
/// enforcement (`advance_all`) actually applies to. `"Succeeded"`,
/// `"Failed"`, and everything in the cleanup tail after them (
/// `VolumeDetaching`/`VolumeDeleted`/`VMTerminating`) are excluded on
/// purpose: a job that's already finished or already cleaning up has
/// nothing left for a deadline to meaningfully cut short, and forcing it
/// to `"Failed"` again would either be a no-op (`next_state("Failed")`
/// already points at `VolumeDetaching`, same place a stuck cleanup state
/// already is) or actively wrong (overwriting a real `"Succeeded"`
/// outcome after the fact).
///
/// `pub(crate)`: also used by `reconcile::metrics_collector` to decide
/// which jobs are even worth an SSH attempt -- combined with
/// `worker_ssh_ip IS NOT NULL`, this naturally resolves to "from
/// `VMRunning` (the first state with a real SSH IP) through
/// `ContainerRunning`," without hardcoding that state list a second
/// time somewhere that could drift from `STATE_SEQUENCE`.
pub(crate) fn is_pre_completion_state(status: &str) -> bool {
    let succeeded_index = STATE_SEQUENCE
        .iter()
        .position(|s| *s == "Succeeded")
        .expect("Succeeded is always in STATE_SEQUENCE");
    match STATE_SEQUENCE.iter().position(|s| s == &status) {
        Some(index) => index < succeeded_index,
        None => false,
    }
}

/// `spec.activeDeadlineSeconds`, Kubernetes' own field name and location
/// (top-level on the pod template's enclosing spec -- see
/// `find_ephemeral_volume`'s own docs on this spec's shape). Phase 5's
/// admission check guarantees every real CronJob has this set, but a
/// missing/malformed value here just disables deadline enforcement for
/// that job rather than erroring -- the per-state stuck-timeout check
/// (`advance_all`) still applies regardless.
///
/// `pub(crate)`: also used by `api::job::create_job`/`reconcile::
/// schedule::create_job_run` (Phase 14b) to extract the same value for
/// the admission-time budget check, rather than a second copy of this
/// one-line JSON lookup.
pub(crate) fn active_deadline_seconds(spec: &JsonValue) -> Option<i64> {
    spec.get("activeDeadlineSeconds")?.as_i64()
}

/// SQL for "this run failed", true once it has entered `Failed`, over a
/// `jobs` row (the table must be named `jobs`, not aliased). Read
/// wherever a finished run's outcome is needed after `status` has moved
/// on to cleanup: the Pod phase and Job status (`api::pods`, `api::job`)
/// and `kubeshim_job_runs_total` (`metrics_export`).
///
/// Both ways into `Failed` record a `Failed` event, which is never
/// deleted: a nonzero exit code (`advance_all`'s transition) and
/// `force_failed`. `last_error` is no signal: a retry sets it on runs
/// that go on to succeed, and a retry during cleanup overwrites the
/// reason `force_failed` stored. A nonzero `exit_code` also counts, for
/// rows from before events were recorded.
pub(crate) const RUN_FAILED_SQL: &str = "(COALESCE(jobs.exit_code, 0) <> 0 OR EXISTS ( \
     SELECT 1 FROM events WHERE events.job_id = jobs.id AND events.reason = 'Failed'))";

/// Force-fails a job that exceeded its `activeDeadlineSeconds` or got
/// stuck in one state for too long (Phase 11) -- sets `status = Failed`
/// directly (bypassing the normal per-state handlers entirely for this
/// tick) and records why in `last_error`. Deliberately does *not* try to
/// synchronously delete whatever volume/VM the job might have -- forcing
/// `"Failed"` is enough, since `next_state("Failed")` already rejoins the
/// exact same `VolumeDetaching` -> `VolumeDeleted` -> `VMTerminating`
/// cleanup path every other failure uses, which already tolerates
/// cleaning up a partial/nonexistent set of resources. A few extra ticks
/// (seconds, not minutes, given `FALLBACK_INTERVAL`) to actually finish
/// deleting things is an acceptable cost for not duplicating that cleanup
/// logic a second time here.
///
/// `pub(crate)`: also called directly by `api::job::delete_job` (Phase
/// 13) when a user deletes a still-running standalone Job -- the exact
/// same real-cleanup path, rather than a second teardown mechanism built
/// just for user-initiated delete.
pub(crate) async fn force_failed(
    pool: &SqlitePool,
    job_id: &str,
    namespace: &str,
    name: &str,
    reason: &str,
    now: i64,
) -> Result<()> {
    tracing::warn!("job {namespace}/{name}: forcing Failed: {reason}");
    sqlx::query(
        "UPDATE jobs SET status = 'Failed', last_error = ?, last_transition_time = ?, \
         updated_at = ?, version = version + 1 WHERE id = ?",
    )
    .bind(reason)
    .bind(now)
    .bind(now)
    .bind(job_id)
    .execute(pool)
    .await?;
    record_event(pool, Some(job_id), "Failed", reason, "Warning").await?;
    Ok(())
}

/// Records one row in `events` (Phase 12) -- `kubectl describe pod` reads
/// these back via `api::events::list_events`, joined against `jobs` for
/// the job's own name/namespace (`events.job_id` is the job's internal
/// UUID, not its user-facing name). Deliberately one row per occurrence,
/// never de-duplicated/counted the way a real apiserver would collapse
/// repeated identical events -- this project's own transitions are each
/// already a distinct, one-time occurrence (a job never re-enters the
/// same state twice on its way from `Created` to `Archived`), so there's
/// nothing to collapse.
///
/// `job_id: None` (Phase 14b) records an event not tied to any one job
/// -- `events.job_id` is already nullable in the schema for exactly
/// this -- for budget top-ups and settings changes
/// (`api::budget`), which aren't about any particular job run.
/// `api::events::list_events` can't surface these (it only ever
/// resolves a specific job's own name/namespace), so this is audit
/// history in the DB for now, not yet exposed through that endpoint.
///
/// `pub(crate)`: also called directly by `api::budget` (Phase 14b).
pub(crate) async fn record_event(
    pool: &SqlitePool,
    job_id: Option<&str>,
    reason: &str,
    message: &str,
    event_type: &str,
) -> Result<()> {
    let id = Uuid::new_v4().to_string();
    let now = Utc::now().timestamp();
    sqlx::query(
        "INSERT INTO events (id, job_id, reason, message, timestamp, type) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(id)
    .bind(job_id)
    .bind(reason)
    .bind(message)
    .bind(now)
    .bind(event_type)
    .execute(pool)
    .await?;
    Ok(())
}

/// Advances every job not yet in `TERMINAL_STATE` by up to one state.
/// States with no real work (see `STATE_SEQUENCE`'s own docs) advance
/// unconditionally; every other state only advances once its real work
/// actually succeeds (a one-shot action) or its polled target is actually
/// reached (a polling state) -- otherwise the job stays put and tries
/// again next tick. `ContainerRunning` is the one state that can advance
/// to somewhere *other* than `next_state(status)` (`"Failed"` instead of
/// `"Succeeded"`), so every handler below reports the actual target
/// status to move to (`None` meaning "stay put"), not just whether to
/// advance. Returns how many jobs were advanced (for logging/testing).
pub async fn advance_all(pool: &SqlitePool, ctx: &JobContext) -> Result<usize> {
    advance_all_until(pool, ctx, &Shutdown::never()).await
}

/// Like [`advance_all`], but stops early once `shutdown` is requested
/// (issue #118). The check sits between jobs, never inside a job's step:
/// a step that has already called the cloud provider always gets to
/// record the result before the loop exits, so a restart can't leave a
/// created VM or volume that no row knows about. Jobs not reached yet
/// are simply advanced after the next start.
pub async fn advance_all_until(
    pool: &SqlitePool,
    ctx: &JobContext,
    shutdown: &Shutdown,
) -> Result<usize> {
    let rows = sqlx::query(
        "SELECT id, name, namespace, status, spec, last_transition_time, created_at, last_error \
         FROM jobs WHERE status != ?",
    )
    .bind(TERMINAL_STATE)
    .fetch_all(pool)
    .await?;

    let now = Utc::now().timestamp();
    let mut advanced = 0;
    for row in rows {
        if shutdown.is_requested() {
            tracing::info!("shutdown requested; leaving the remaining jobs for the next start");
            break;
        }
        let id: String = row.get(0);
        let name: String = row.get(1);
        let namespace: String = row.get(2);
        let status: String = row.get(3);
        let spec_str: String = row.get(4);
        let last_transition_time: Option<i64> = row.get(5);
        let created_at: i64 = row.get(6);
        let last_error: Option<String> = row.get(7);

        let Some(next) = next_state(&status) else {
            tracing::warn!(
                "job {namespace}/{name} is in unrecognized state {status:?}, leaving it alone"
            );
            continue;
        };

        // Phase 11: a job still short of Succeeded/Failed gets force-
        // failed if either bound is exceeded -- checked before, and
        // instead of, this tick's normal per-state handling. See
        // `force_failed`'s own docs for why both checks exist and why
        // forcing "Failed" here (rather than deleting resources
        // synchronously) is enough: it rejoins the same real cleanup
        // path (`VolumeDetaching`/`VMTerminating`) every other failure
        // already uses.
        if is_pre_completion_state(&status) {
            let spec: JsonValue = serde_json::from_str(&spec_str).unwrap_or(JsonValue::Null);
            if let Some(deadline) = active_deadline_seconds(&spec) {
                if now - created_at > deadline {
                    force_failed(
                        pool,
                        &id,
                        &namespace,
                        &name,
                        &format!(
                            "DeadlineExceeded: activeDeadlineSeconds ({deadline}s) exceeded \
                             while in state {status}"
                        ),
                        now,
                    )
                    .await?;
                    advanced += 1;
                    continue;
                }
            }

            // A running container is bounded by activeDeadlineSeconds
            // alone (issue #129); `handle_container_running` has its own,
            // longer timeout for a container that never started.
            let stuck_since = last_transition_time.unwrap_or(created_at);
            if status != "ContainerRunning" && now - stuck_since > RETRY_ESCALATION_THRESHOLD {
                let mut reason = format!(
                    "StateTimeout: stuck in {status} for over {RETRY_ESCALATION_THRESHOLD}s"
                );
                if status == "ContainerConfiguring" {
                    // Issue #160: say why the worker couldn't be reached,
                    // and what UpCloud reported about it, before cleanup
                    // deletes it.
                    let ssh_error = last_error
                        .as_deref()
                        .filter(|e| e.starts_with(SSH_WAIT_ERROR_PREFIX));
                    if let Some(ssh_error) = ssh_error {
                        reason.push_str(&format!(" (last error: {ssh_error})"));
                    }
                    record_worker_server_state(pool, ctx, &id, &namespace, &name).await?;
                }
                force_failed(pool, &id, &namespace, &name, &reason, now).await?;
                advanced += 1;
                continue;
            }
        }

        let target_status: Option<&'static str> = match status.as_str() {
            // "Created" has no special handling of its own anymore --
            // `estimated_cost` is computed and stored at admission time
            // now (`pricing::check_budget`, called from `api::job::
            // create_job`/`reconcile::schedule::create_job_run`), so it
            // just falls through to the generic `_` catch-all below.
            "VolumePending" => handle_volume_pending(
                pool,
                ctx,
                &id,
                &namespace,
                &name,
                &spec_str,
                last_transition_time,
            )
            .await?
            .then_some(next),
            "VMPending" => handle_vm_pending(
                pool,
                ctx,
                &id,
                &namespace,
                &name,
                &spec_str,
                last_transition_time,
            )
            .await?
            .then_some(next),
            "FirewallApplying" => {
                handle_firewall_applying(pool, ctx, &id, &namespace, &name, last_transition_time)
                    .await?
                    .then_some(next)
            }
            "FirewallVerified" => handle_firewall_verified(pool, ctx, &id, &namespace, &name)
                .await?
                .then_some(next),
            "VMCreating" => handle_vm_creating(pool, ctx, &id, &namespace, &name)
                .await?
                .then_some(next),
            "VolumeAttaching" => {
                handle_volume_attaching(pool, ctx, &id, &namespace, &name, last_transition_time)
                    .await?
                    .then_some(next)
            }
            "ContainerConfiguring" => handle_container_configuring(
                pool,
                ctx,
                &id,
                &namespace,
                &name,
                &spec_str,
                last_transition_time,
            )
            .await?
            .then_some(next),
            "ContainerRunning" => {
                handle_container_running(
                    pool,
                    ctx,
                    &id,
                    &namespace,
                    &name,
                    &spec_str,
                    created_at,
                    last_transition_time,
                )
                .await?
            }
            "VolumeDetaching" => {
                handle_volume_detaching(pool, ctx, &id, &namespace, &name, last_transition_time)
                    .await?
                    .then_some(next)
            }
            "VMTerminating" => {
                handle_vm_terminating(pool, ctx, &id, &namespace, &name, last_transition_time)
                    .await?
                    .then_some(next)
            }
            _ => Some(next),
        };

        let Some(target_status) = target_status else {
            continue;
        };

        if target_status == TERMINAL_STATE {
            record_actual_cost(pool, ctx, &id, &namespace, &name, &spec_str, now).await?;
        }

        sqlx::query(
            r#"
            UPDATE jobs
            SET status = ?, last_transition_time = ?, updated_at = ?, version = version + 1
            WHERE id = ?
            "#,
        )
        .bind(target_status)
        .bind(now)
        .bind(now)
        .bind(&id)
        .execute(pool)
        .await?;

        tracing::info!("job {namespace}/{name}: {status} -> {target_status}");
        let event_type = if target_status == "Failed" {
            "Warning"
        } else {
            "Normal"
        };
        record_event(
            pool,
            Some(&id),
            target_status,
            &format!("Transitioned from {status} to {target_status}"),
            event_type,
        )
        .await?;
        advanced += 1;
    }

    Ok(advanced)
}

/// Job `spec` (as stored by `reconcile::schedule::create_job_run`) is the
/// CronJob's `jobTemplate.spec` directly -- `template.spec.volumes[]`,
/// `template.spec.containers[]`, `activeDeadlineSeconds` all live at the
/// top level here, one JSON path segment shorter than in the CronJob's
/// own spec (see `src/admission.rs` for that longer form).
///
/// `pub(crate)`: also used by `pricing::cost_for_duration` (Phase 14a)
/// to know whether a job's cost includes a volume at all -- the exact
/// same extraction `handle_volume_pending` already does for real
/// provisioning, reused rather than duplicated.
pub(crate) fn find_ephemeral_volume(spec: &JsonValue) -> Option<&JsonValue> {
    spec.pointer("/template/spec/volumes")
        .and_then(JsonValue::as_array)?
        .iter()
        .find_map(|v| v.pointer("/ephemeral/volumeClaimTemplate/spec"))
}

/// `pub(crate)`: also used by `api::metrics` (Phase 12) to estimate
/// resource usage across every currently non-terminal job. Returns
/// `(cpu_millicores, memory_mb)` -- full precision, *not* rounded up to
/// whole cores/gigabytes the way `handle_vm_pending`'s own VM-sizing
/// needs (see `workload::parse_cpu_millicores`'s docs for why those are
/// two deliberately different concerns): a job that requested `"500m"`/
/// `"512Mi"` should be reported as having requested exactly that, not
/// `kubectl top`-overstated to a whole core/GB just because that's what
/// ended up provisioned underneath it.
pub(crate) fn extract_resource_requests(spec: &JsonValue) -> (Option<u32>, Option<u32>) {
    let requests = spec.pointer("/template/spec/containers/0/resources/requests");
    let cpu_millicores = requests
        .and_then(|r| r.get("cpu"))
        .and_then(JsonValue::as_str)
        .and_then(|q| workload::parse_cpu_millicores(q).ok());
    let memory_mb = requests
        .and_then(|r| r.get("memory"))
        .and_then(JsonValue::as_str)
        .and_then(|q| volumes::parse_storage_quantity_mb(q).ok());
    (cpu_millicores, memory_mb)
}

/// `VolumePending`: create the job's ephemeral volume for real (or log
/// what would be created, in dry-run mode). Returns whether the job
/// should advance to `VolumeCreating` this tick.
#[allow(clippy::too_many_arguments)]
async fn handle_volume_pending(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec_str: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let spec: JsonValue = serde_json::from_str(spec_str).unwrap_or(JsonValue::Null);
    let Some(volume) = find_ephemeral_volume(&spec) else {
        tracing::debug!("job {namespace}/{name}: no ephemeral volume requested, nothing to create");
        return Ok(true);
    };

    let size_gb = volume
        .pointer("/resources/requests/storage")
        .and_then(JsonValue::as_str)
        .and_then(|q| volumes::parse_storage_quantity_gb(q).ok());
    let tier =
        volumes::StorageTier::parse(volume.get("storageClassName").and_then(JsonValue::as_str))
            .unwrap_or(volumes::StorageTier::Standard);

    let Some(size_gb) = size_gb else {
        tracing::warn!(
            "job {namespace}/{name}: no valid resources.requests.storage found, advancing \
             without creating a volume -- admission-time rejection for this isn't built yet"
        );
        return Ok(true);
    };

    if ctx.dry_run {
        tracing::info!(
            "DRY-RUN: would create volume for job {namespace}/{name}: {size_gb}GB, tier {tier:?}"
        );
        return Ok(true);
    }

    let title = crate::naming::volume_title(&ctx.resource_prefix, namespace, name);

    // Phase 11: idempotency -- a crash between create_volume() succeeding
    // and insert_job_volume() committing below would otherwise create a
    // second, duplicate volume the next time this same retry runs. Check
    // for one with this job's exact expected title first and reuse it if
    // found, rather than relying solely on the orphan scanner (Phase 8)
    // to notice and clean up the duplicate later.
    if let Ok(existing) = ctx.provider.list_volumes(&ctx.zone).await {
        if let Some(found) = existing.into_iter().find(|v| v.title == title) {
            tracing::warn!(
                "job {namespace}/{name}: found existing untracked volume {} titled {title:?} \
                 (likely a crash before this was recorded last time) -- reusing it instead of \
                 creating a duplicate",
                found.id
            );
            insert_job_volume(pool, job_id, size_gb, tier, &found.id, &found.title).await?;
            return Ok(true);
        }
    }

    let request = CreateVolumeRequest {
        size_gb,
        tier: tier.upcloud_tier().to_string(),
        title,
        zone: ctx.zone.clone(),
    };

    match ctx.provider.create_volume(request).await {
        Ok(volume) => {
            tracing::info!(
                "job {namespace}/{name}: created volume {} ({size_gb}GB, {tier:?})",
                volume.id
            );
            insert_job_volume(pool, job_id, size_gb, tier, &volume.id, &volume.title).await?;
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

/// `VMPending`: create the job's worker VM for real (or log what would be
/// launched, in dry-run mode). Picks the smallest server plan that fits
/// the pod template's resource requests (defaulting to the smallest known
/// plan if none are set, matching that real Kubernetes treats them as
/// optional too), generates the worker's cloud-init script, and refuses
/// to create a server at all if no SSH key is configured (see
/// `JobContext::worker_ssh_public_keys`'s own docs on why that's not
/// recoverable after the fact). Returns whether the job should advance to
/// `FirewallApplying` this tick.
#[allow(clippy::too_many_arguments)]
async fn handle_vm_pending(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec_str: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let spec: JsonValue = serde_json::from_str(spec_str).unwrap_or(JsonValue::Null);
    let (cpu_millicores, memory_mb) = extract_resource_requests(&spec);
    // Rounded *up* (inside `whole_units_for_requests`), deliberately:
    // UpCloud has no fractional-core or sub-GB-memory plans, so sizing
    // the actual worker VM needs whole units, even though the request
    // itself (and everything reporting on it, e.g. api::metrics) keeps
    // full precision.
    let (cpu_cores, memory_gb) = workload::whole_units_for_requests(cpu_millicores, memory_mb);
    let plan =
        workload::plan_for_resource_requests(pool, &ctx.zone, cpu_millicores, memory_mb).await?;

    let Some(plan) = plan else {
        let msg = if workload::has_cached_plans(pool).await? {
            format!(
                "no available server plan is big enough for {cpu_cores}/{memory_gb} CPU/GB \
                 requested"
            )
        } else {
            "no server plans cached yet -- waiting for the plan catalog sync".to_string()
        };
        record_failed_attempt(pool, job_id, namespace, name, &msg, last_transition_time).await?;
        return Ok(false);
    };

    // Issue #84: a job whose env can't be resolved (a missing Secret or
    // key) never gets a worker VM -- checked here, before anything
    // billable is created, and again for real in ContainerConfiguring.
    if resolve_container_config(pool, job_id, namespace, name, &spec, last_transition_time)
        .await?
        .is_none()
    {
        return Ok(false);
    }

    if ctx.dry_run {
        tracing::info!(
            "DRY-RUN: would launch VM for job {namespace}/{name}: plan {} \
             ({cpu_cores} CPU / {memory_gb}GB requested)",
            plan.name
        );
        return Ok(true);
    }

    if ctx.worker_ssh_public_keys.is_empty() {
        record_failed_attempt(
            pool,
            job_id,
            namespace,
            name,
            "upcloud.worker_ssh_public_keys is empty -- refusing to create a worker VM with no \
             way to log in (UpCloud's cloud-init templates don't support the create_password \
             fallback)",
            last_transition_time,
        )
        .await?;
        return Ok(false);
    }

    let user_data = match cloud_init::generate(&spec) {
        Ok(script) => script,
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &format!("cloud-init generation failed: {err}"),
                last_transition_time,
            )
            .await?;
            return Ok(false);
        }
    };

    let title = crate::naming::worker_title(&ctx.resource_prefix, namespace, name);

    // Phase 11: idempotency -- same reasoning as handle_volume_pending's
    // own check. A crash between create_server() succeeding and
    // set_worker_vm() committing below would otherwise launch a second,
    // duplicate (and billable) worker VM on this same retry.
    if let Ok(existing) = ctx.provider.list_servers(&ctx.zone).await {
        if let Some(found) = existing.into_iter().find(|s| s.title == title) {
            tracing::warn!(
                "job {namespace}/{name}: found existing untracked worker VM {} titled {title:?} \
                 (likely a crash before this was recorded last time) -- reusing it instead of \
                 creating a duplicate",
                found.id
            );
            set_worker_vm(pool, job_id, &found.id, &title, &plan.name, None).await?;
            return Ok(true);
        }
    }

    let request = CreateServerRequest {
        title: title.clone(),
        hostname: title.clone(),
        zone: ctx.zone.clone(),
        plan: plan.name.clone(),
        template_uuid: ctx.worker_template_uuid.clone(),
        boot_disk_size_gb: WORKER_BOOT_DISK_GB,
        boot_disk_tier: workload::boot_disk_tier(&plan).to_string(),
        ssh_public_keys: ctx.worker_ssh_public_keys.clone(),
        user_data,
    };

    match ctx.provider.create_server(request).await {
        Ok(server) => {
            tracing::info!(
                "job {namespace}/{name}: created worker VM {} ({title}, plan {})",
                server.id,
                plan.name
            );
            set_worker_vm(
                pool,
                job_id,
                &server.id,
                &title,
                &plan.name,
                server.boot_disk_id.as_deref(),
            )
            .await?;
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

/// UpCloud's DNS resolvers, the same in every zone
/// (<https://upcloud.com/docs/guides/dns-servers/>). Job containers get
/// the IPv4 ones as `--dns` (issue #130); the IPv6 ones serve the worker
/// VM itself.
const UPCLOUD_DNS_RESOLVERS: &[(FirewallFamily, &str)] = &[
    (FirewallFamily::Ipv4, "94.237.127.9"),
    (FirewallFamily::Ipv4, "94.237.40.9"),
    (FirewallFamily::Ipv6, "2a04:3540:53::1"),
    (FirewallFamily::Ipv6, "2a04:3544:53::1"),
];

/// Inbound accept rules for replies from UpCloud's DNS resolvers, UDP and
/// TCP from source port 53 (issue #138). UpCloud's firewall is stateless,
/// so the replies to the worker's own outbound DNS queries are dropped
/// like any other inbound packet unless a rule lets them in. systemd-
/// resolved on the VM got by through its TCP fallback, but musl's
/// resolver (alpine, statically linked binaries) only uses UDP, so DNS
/// in job containers failed outright.
fn dns_reply_rules() -> Vec<FirewallRule> {
    let mut rules = Vec::new();
    for &(family, address) in UPCLOUD_DNS_RESOLVERS {
        for protocol in ["udp", "tcp"] {
            rules.push(FirewallRule {
                direction: FirewallDirection::In,
                action: FirewallAction::Accept,
                family,
                protocol: Some(protocol.to_string()),
                source_address: Some(address.to_string()),
                source_port_start: Some("53".to_string()),
                source_port_end: Some("53".to_string()),
                destination_port_start: None,
                destination_port_end: None,
            });
        }
    }
    rules
}

/// Whether `rule` is one of `dns_reply_rules`.
fn is_dns_reply_rule(rule: &FirewallRule) -> bool {
    rule.direction == FirewallDirection::In
        && rule.action == FirewallAction::Accept
        && rule.source_port_start.as_deref() == Some("53")
}

/// `FirewallApplying`: request the worker's firewall rules -- all inbound
/// denied except SSH from the shim's own public IP (if known) and replies
/// from UpCloud's DNS resolvers (issue #138), all outbound allowed (both
/// address families) -- as early as the server UUID exists, per this
/// module's own top-level docs on why that's before `VMCreating`, not
/// after.
async fn handle_firewall_applying(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        // No VM was ever created (dry-run, or an unreachable state) --
        // nothing to apply rules to.
        return Ok(true);
    };
    if ctx.dry_run {
        return Ok(true);
    }

    let mut rules = vec![
        FirewallRule {
            direction: FirewallDirection::Out,
            action: FirewallAction::Accept,
            family: FirewallFamily::Ipv4,
            protocol: None,
            source_address: None,
            source_port_start: None,
            source_port_end: None,
            destination_port_start: None,
            destination_port_end: None,
        },
        FirewallRule {
            direction: FirewallDirection::Out,
            action: FirewallAction::Accept,
            family: FirewallFamily::Ipv6,
            protocol: None,
            source_address: None,
            source_port_start: None,
            source_port_end: None,
            destination_port_start: None,
            destination_port_end: None,
        },
    ];

    match &ctx.own_public_ip {
        Some(own_ip) => rules.push(FirewallRule {
            direction: FirewallDirection::In,
            action: FirewallAction::Accept,
            family: FirewallFamily::Ipv4,
            protocol: Some("tcp".to_string()),
            source_address: Some(own_ip.clone()),
            source_port_start: None,
            source_port_end: None,
            destination_port_start: Some("22".to_string()),
            destination_port_end: Some("22".to_string()),
        }),
        None => tracing::warn!(
            "job {namespace}/{name}: shim's own public IP is unknown, worker VM {vm_id} will \
             have no inbound SSH access at all (see src/metadata.rs)"
        ),
    }

    // Last, so that `FirewallVerified` seeing one of them means the
    // rules before them are in place too.
    rules.extend(dns_reply_rules());

    match ctx.provider.create_firewall_rules(&vm_id, &rules).await {
        Ok(()) => {
            tracing::info!("job {namespace}/{name}: applied firewall rules to {vm_id}");
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

/// `FirewallVerified`: poll until the rules `FirewallApplying` requested
/// are actually visible via `list_firewall_rules` -- UpCloud's own rule
/// application lags the accept-response by roughly 1-2 minutes (Phase 7).
/// A polling state (see this module's top-level docs): not-yet-applied is
/// logged at `debug` and retried, never treated as a failed attempt.
async fn handle_firewall_verified(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
) -> Result<bool> {
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        return Ok(true);
    };
    if ctx.dry_run {
        return Ok(true);
    }

    match ctx.provider.list_firewall_rules(&vm_id).await {
        Ok(rules) => {
            let outbound_allowed = rules.iter().any(|r| {
                r.direction == FirewallDirection::Out && r.action == FirewallAction::Accept
            });
            // Without the DNS reply rules, the container would start
            // with broken DNS (issue #138).
            let dns_replies_allowed = rules.iter().any(is_dns_reply_rule);
            if outbound_allowed && dns_replies_allowed {
                tracing::info!(
                    "job {namespace}/{name}: firewall rules confirmed applied on {vm_id}"
                );
                Ok(true)
            } else {
                tracing::debug!(
                    "job {namespace}/{name}: firewall rules not applied yet on {vm_id}, waiting"
                );
                Ok(false)
            }
        }
        Err(err) => {
            tracing::warn!(
                "job {namespace}/{name}: failed to check firewall rules on {vm_id}, will retry: {err}"
            );
            Ok(false)
        }
    }
}

/// `VMCreating`: poll until the worker VM UpCloud reports it as `started`
/// (server creation is asynchronous -- Phase 7), then record its public
/// IPv4 (`jobs.worker_ssh_ip`, needed by Phase 10's log streaming). A
/// polling state: still booting is logged at `debug`, never a failed
/// attempt.
async fn handle_vm_creating(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
) -> Result<bool> {
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        return Ok(true);
    };
    if ctx.dry_run {
        return Ok(true);
    }

    match ctx.provider.get_server(&vm_id).await {
        Ok(server) if server.is_started() => {
            if let Some(ip) = &server.public_ipv4 {
                set_worker_ssh_ip(pool, job_id, ip).await?;
                job_resources::set_public_ipv4(pool, job_id, ip).await?;
            }
            if let Some(ip) = &server.private_ipv4 {
                job_resources::set_private_ipv4(pool, job_id, ip).await?;
            }
            if let Some(boot_disk_id) = &server.boot_disk_id {
                job_resources::set_boot_disk_id(pool, job_id, boot_disk_id).await?;
            }
            tracing::info!(
                "job {namespace}/{name}: worker VM {vm_id} is running (ip {:?})",
                server.public_ipv4
            );
            Ok(true)
        }
        Ok(server) => {
            tracing::debug!(
                "job {namespace}/{name}: worker VM {vm_id} still {}, waiting",
                server.state
            );
            Ok(false)
        }
        Err(err) => {
            tracing::warn!(
                "job {namespace}/{name}: failed to poll worker VM {vm_id}, will retry: {err}"
            );
            Ok(false)
        }
    }
}

/// `VolumeAttaching`: attach the job's ephemeral volume (if it requested
/// one) to its now-running worker VM. Returns whether the job should
/// advance to `VolumeAttached` this tick.
async fn handle_volume_attaching(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let Some(volume_id) = job_volume_id(pool, job_id).await? else {
        tracing::debug!("job {namespace}/{name}: no volume to attach");
        return Ok(true);
    };
    if ctx.dry_run {
        tracing::info!("DRY-RUN: would attach volume {volume_id} for job {namespace}/{name}");
        return Ok(true);
    }
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        tracing::warn!(
            "job {namespace}/{name}: no worker_vm_id recorded, cannot attach volume {volume_id}"
        );
        return Ok(true);
    };

    match ctx.provider.attach_volume(&vm_id, &volume_id).await {
        Ok(()) => {
            tracing::info!("job {namespace}/{name}: attached volume {volume_id} to {vm_id}");
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

/// Resolves a job's container env (`container_env::resolve`) and builds
/// the files its worker starts the container from
/// (`cloud_init::container_config`). On failure -- a missing Secret or
/// key, a value podman's `--env-file` can't hold -- records a failed
/// attempt plus, the first time a given error shows up, a `Warning`
/// event (`kubectl describe pod` shows it, like Kubernetes'
/// `CreateContainerConfigError`), and returns `None`: the job then stays
/// put and retries until the stuck-state timeout fails it, rather than
/// starting without the variable.
async fn resolve_container_config(
    pool: &SqlitePool,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec: &JsonValue,
    last_transition_time: Option<i64>,
) -> Result<Option<cloud_init::ContainerConfig>> {
    let result = match cloud_init::first_container(spec) {
        Ok(container) => {
            let pod = container_env::PodFields { name, namespace };
            match container_env::resolve(pool, &pod, container).await {
                Ok(env) => cloud_init::container_config(container, &env),
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    };
    match result {
        Ok(config) => Ok(Some(config)),
        Err(err) => {
            let msg = format!("CreateContainerConfigError: {err}");
            let previous: Option<String> =
                sqlx::query_scalar("SELECT last_error FROM jobs WHERE id = ?")
                    .bind(job_id)
                    .fetch_one(pool)
                    .await?;
            if previous.as_deref() != Some(msg.as_str()) {
                record_event(
                    pool,
                    Some(job_id),
                    "CreateContainerConfigError",
                    &err,
                    "Warning",
                )
                .await?;
            }
            record_failed_attempt(pool, job_id, namespace, name, &msg, last_transition_time)
                .await?;
            Ok(None)
        }
    }
}

/// `ContainerConfiguring` (issue #84): deliver the container's env file,
/// command and args to the worker over SSH, into root-only files under
/// `cloud_init::CONFIG_DIR`, then mark them ready -- the worker's
/// cloud-init script waits for that before it starts the container. Kept
/// out of `user_data` on purpose (see `src/cloud_init.rs`'s module docs).
///
/// The env is resolved again here, not reused from `VMPending`'s check,
/// so the container gets the Secret values as they are now. An SSH
/// connection that isn't up yet is a polling case (still booting), but
/// its error is kept in `last_error` and logged at `warn` once the wait
/// passes `SSH_WAIT_LOG_INTERVAL` (see `record_ssh_wait`); a resolution
/// error or a failed remote write is a failed attempt.
async fn handle_container_configuring(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec_str: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let spec: JsonValue = serde_json::from_str(spec_str).unwrap_or(JsonValue::Null);
    let Some(config) =
        resolve_container_config(pool, job_id, namespace, name, &spec, last_transition_time)
            .await?
    else {
        return Ok(false);
    };
    if ctx.dry_run {
        tracing::info!(
            "DRY-RUN: would deliver container config for job {namespace}/{name} \
             ({} bytes of env)",
            config.env_file.len()
        );
        return Ok(true);
    }
    let Some(ip) = worker_ssh_ip(pool, job_id).await? else {
        record_failed_attempt(
            pool,
            job_id,
            namespace,
            name,
            "no worker_ssh_ip recorded, cannot deliver the container config",
            last_transition_time,
        )
        .await?;
        return Ok(false);
    };
    if ctx.worker_ssh_private_key.is_empty() {
        record_failed_attempt(
            pool,
            job_id,
            namespace,
            name,
            "upcloud.worker_ssh_private_key is empty -- cannot deliver the container's env \
             and args to the worker, so its container can never start",
            last_transition_time,
        )
        .await?;
        return Ok(false);
    }

    let uploads: [(&str, &[u8]); 5] = [
        (cloud_init::UPLOAD_ENV_COMMAND, &config.env_file),
        (cloud_init::UPLOAD_SECRET_ENV_COMMAND, &config.secret_env),
        (cloud_init::UPLOAD_COMMAND_COMMAND, &config.command),
        (cloud_init::UPLOAD_ARGS_COMMAND, &config.args),
        (cloud_init::READY_COMMAND, b""),
    ];
    for (command, contents) in uploads {
        match ssh::exec_with_stdin(
            &ip,
            ctx.worker_ssh_port,
            &ctx.worker_ssh_private_key,
            command,
            contents,
        )
        .await
        {
            Ok(output) if output.exit_status == Some(0) => {}
            Ok(output) => {
                record_failed_attempt(
                    pool,
                    job_id,
                    namespace,
                    name,
                    &format!(
                        "writing the container config on worker {ip} failed (exit status {:?})",
                        output.exit_status
                    ),
                    last_transition_time,
                )
                .await?;
                return Ok(false);
            }
            Err(err) => {
                let error = format!("{SSH_WAIT_ERROR_PREFIX}{ip}: {err}");
                record_ssh_wait(pool, job_id, namespace, name, &error, last_transition_time)
                    .await?;
                return Ok(false);
            }
        }
    }
    tracing::info!("job {namespace}/{name}: delivered container config to worker {ip}");
    Ok(true)
}

/// `ContainerRunning`: the container itself was already started
/// autonomously by cloud-init, not by this handler -- there's nothing for
/// the shim to *do* here, only to notice when it's done. SSHes in and
/// checks for `/tmp/exit-code` (written by `bootstrap/cloud-init-
/// template.sh` as its very last action, once `podman wait` returns) --
/// its absence or emptiness means the container is still running, a
/// polling case logged at `debug`, never a failed attempt. Once found,
/// fetches the full container logs too (`podman logs {id}`) and caches
/// both in `jobs.exit_code`/`.cached_logs` before choosing the real next
/// state: `"Succeeded"` for exit code 0, `"Failed"` for anything else --
/// see `next_state`'s own docs for how `"Failed"` rejoins the normal
/// cleanup path from there.
///
/// While there is no exit code yet, a worker that still has no container
/// ID `CONTAINER_START_TIMEOUT` after entering this state (a hung pull, a
/// failed `podman run`) is force-failed with `ContainerNeverStarted`.
/// A container that did start is never timed out here (issue #129).
#[allow(clippy::too_many_arguments)]
async fn handle_container_running(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec_str: &str,
    created_at: i64,
    last_transition_time: Option<i64>,
) -> Result<Option<&'static str>> {
    if ctx.dry_run {
        return Ok(Some("Succeeded"));
    }
    let Some(ip) = worker_ssh_ip(pool, job_id).await? else {
        // Shouldn't happen (VMCreating always records this before
        // advancing) -- treat defensively as "nothing to check".
        return Ok(Some("Succeeded"));
    };
    if ctx.worker_ssh_private_key.is_empty() {
        tracing::warn!(
            "job {namespace}/{name}: upcloud.worker_ssh_private_key is empty, cannot fetch the \
             real exit code/logs from {ip} -- marking Succeeded without them"
        );
        return Ok(Some("Succeeded"));
    }

    let exit_code_output = match ssh::exec_once(
        &ip,
        ctx.worker_ssh_port,
        &ctx.worker_ssh_private_key,
        "cat /tmp/exit-code",
    )
    .await
    {
        Ok(output) => output,
        Err(err) => {
            tracing::debug!(
                "job {namespace}/{name}: SSH to worker {ip} not ready yet, will retry: {err}"
            );
            return Ok(None);
        }
    };
    let Ok(exit_code) = String::from_utf8_lossy(&exit_code_output.stdout)
        .trim()
        .parse::<i64>()
    else {
        // The file doesn't exist yet (or is still empty) -- the script
        // hasn't finished, not a failure.
        let now = Utc::now().timestamp();
        let waiting = now - last_transition_time.unwrap_or(created_at);
        if waiting > CONTAINER_START_TIMEOUT && !has_container_id(ctx, &ip).await {
            record_worker_status(pool, ctx, job_id, namespace, name, &ip).await?;
            force_failed(
                pool,
                job_id,
                namespace,
                name,
                &format!(
                    "ContainerNeverStarted: the worker started no container within \
                     {CONTAINER_START_TIMEOUT}s (no /tmp/container-id.txt on {ip})"
                ),
                now,
            )
            .await?;
            // Already moved to Failed; nothing more for the caller to do.
            return Ok(None);
        }
        tracing::debug!("job {namespace}/{name}: container still running on {ip}");
        return Ok(None);
    };

    let container_id = ssh::exec_once(
        &ip,
        ctx.worker_ssh_port,
        &ctx.worker_ssh_private_key,
        "cat /tmp/container-id.txt",
    )
    .await
    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    .unwrap_or_default();

    // Sanity-checked before ever being interpolated into a shell command
    // below -- container_id is normally our own cloud-init script's own
    // output, but a defensive check costs nothing and means a garbled/
    // unexpected read can never become a shell-injection vector.
    //
    // `podman logs` writes what the container wrote to stderr on its own
    // stderr, so the log is both streams, not just `stdout` (issue #121).
    // This is the only chance to fetch the logs, so they're fetched with
    // timestamps, which `api::logs` strips unless asked for (issue #131).
    let mut logs_fetch_error = None;
    let mut logs_timestamped = false;
    let logs = if !container_id.is_empty() && container_id.chars().all(|c| c.is_ascii_hexdigit()) {
        match ssh::exec_once(
            &ip,
            ctx.worker_ssh_port,
            &ctx.worker_ssh_private_key,
            &format!("podman logs --timestamps {container_id}"),
        )
        .await
        {
            Ok(output) => {
                logs_timestamped = true;
                // Merged by timestamp: SSH carries stdout and stderr as
                // separate streams, so their order is lost (issue #139).
                let logs = log_filter::normalize_timestamps(&log_filter::merge_by_timestamp(&[
                    &output.stdout,
                    &output.stderr,
                ]));
                String::from_utf8_lossy(&logs).into_owned()
            }
            Err(err) => {
                tracing::warn!(
                    "job {namespace}/{name}: fetching container logs from {ip} failed: {err}"
                );
                logs_fetch_error = Some(err.to_string());
                String::new()
            }
        }
    } else {
        // No container was started: the worker script says why, if it
        // refused to start one (runAsNonRoot's image check).
        let start_error = ssh::exec_once(
            &ip,
            ctx.worker_ssh_port,
            &ctx.worker_ssh_private_key,
            "cat /tmp/start-error.txt",
        )
        .await
        .ok()
        .filter(|o| o.exit_status == Some(0))
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default();
        if start_error.is_empty() {
            tracing::warn!(
                "job {namespace}/{name}: no valid container ID read from {ip}, logs unavailable"
            );
            logs_fetch_error = Some("no valid container ID on the worker".to_string());
        }
        start_error
    };

    // Real cost (Phase 14a), from the job's real elapsed wall-clock
    // duration -- not the conservative activeDeadlineSeconds estimate
    // `handle_created` already stored. Best-effort, same as that
    // estimate: a pricing/exchange-rate cache gap just leaves
    // `jobs.actual_cost` unset rather than blocking completion.
    // Provisional: `record_actual_cost` replaces it once the job is
    // archived, from how long its VM and volume really existed.
    let duration_seconds = Utc::now().timestamp() - created_at;
    let spec: JsonValue = serde_json::from_str(spec_str).unwrap_or(JsonValue::Null);
    let main_currency = pricing::effective_main_currency(pool, &ctx.main_currency).await?;
    let worker_plan: Option<String> =
        sqlx::query_scalar("SELECT worker_plan FROM jobs WHERE id = ?")
            .bind(job_id)
            .fetch_one(pool)
            .await?;
    let actual_cost = match pricing::calculate_actual_cost(
        pool,
        &ctx.zone,
        &spec,
        worker_plan.as_deref(),
        Some(duration_seconds),
        Some(duration_seconds),
        &main_currency,
    )
    .await
    {
        Ok(cost) => cost,
        Err(err) => {
            tracing::warn!("job {namespace}/{name}: actual_cost calculation failed: {err:?}");
            None
        }
    };

    record_completion(
        pool,
        job_id,
        exit_code,
        &logs,
        logs_timestamped,
        actual_cost,
    )
    .await?;
    tracing::info!("job {namespace}/{name}: container finished on {ip}, exit code {exit_code}");
    if exit_code != 0 {
        record_worker_status(pool, ctx, job_id, namespace, name, &ip).await?;
    }
    if exit_code != 0 && logs.trim().is_empty() {
        // Without this, `kubectl logs` on a failed job returns an empty
        // body that looks like a container that printed nothing.
        let message = match logs_fetch_error {
            Some(err) => format!(
                "container exited with code {exit_code}, but its logs could not be fetched \
                 from the worker: {err}"
            ),
            None => format!(
                "container exited with code {exit_code} without writing anything to stdout \
                 or stderr"
            ),
        };
        record_event(pool, Some(job_id), "EmptyLogs", &message, "Warning").await?;
    }
    Ok(Some(if exit_code == 0 {
        "Succeeded"
    } else {
        "Failed"
    }))
}

/// Keeps the SSH error of a worker that doesn't accept SSH yet in
/// `last_error` (issue #160), without counting it as a failed attempt:
/// a fresh VM's sshd coming up is expected to take a few seconds. The
/// wait is logged at `debug` for its first `SSH_WAIT_LOG_INTERVAL`, then
/// at `warn` about once per interval and whenever the error changes, so a
/// worker that never comes up is visible at the default log level.
async fn record_ssh_wait(
    pool: &SqlitePool,
    job_id: &str,
    namespace: &str,
    name: &str,
    error: &str,
    last_transition_time: Option<i64>,
) -> Result<()> {
    let now = Utc::now().timestamp();
    let (previous, previous_at): (Option<String>, i64) =
        sqlx::query_as("SELECT last_error, updated_at FROM jobs WHERE id = ?")
            .bind(job_id)
            .fetch_one(pool)
            .await?;
    sqlx::query("UPDATE jobs SET last_error = ?, updated_at = ? WHERE id = ?")
        .bind(error)
        .bind(now)
        .bind(job_id)
        .execute(pool)
        .await?;

    let entered = last_transition_time.unwrap_or(now);
    let previous_wait_at = previous
        .as_deref()
        .filter(|e| e.starts_with(SSH_WAIT_ERROR_PREFIX))
        .map(|_| previous_at);
    let changed = previous.as_deref() != Some(error);
    let waited = now - entered;
    if ssh_wait_log_due(entered, previous_wait_at, now)
        || (changed && waited >= SSH_WAIT_LOG_INTERVAL)
    {
        tracing::warn!(
            "job {namespace}/{name}: worker still not accepting SSH after {waited}s, \
             will retry: {error}"
        );
    } else {
        tracing::debug!(
            "job {namespace}/{name}: worker not accepting SSH yet, will retry: {error}"
        );
    }
    Ok(())
}

/// Whether a still-unreachable worker is due a `warn` line: once the wait
/// since `entered` has reached `SSH_WAIT_LOG_INTERVAL`, the first failure
/// in each interval logs. `previous` is when the last SSH failure for this
/// wait was recorded, if any.
fn ssh_wait_log_due(entered: i64, previous: Option<i64>, now: i64) -> bool {
    let interval = |t: i64| (t - entered) / SSH_WAIT_LOG_INTERVAL;
    interval(now) >= 1 && previous.is_none_or(|p| interval(p) < interval(now))
}

/// Records what UpCloud reports about a worker that never accepted SSH
/// (issue #160) as a `WorkerUnreachable` warning event, just before the
/// StateTimeout tears it down: the server state and its public IPv4.
/// Best-effort: an unknown VM or a failed lookup just leaves no event.
async fn record_worker_server_state(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
) -> Result<()> {
    if ctx.dry_run {
        return Ok(());
    }
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        return Ok(());
    };
    let server = match ctx.provider.get_server(&vm_id).await {
        Ok(server) => server,
        Err(err) => {
            tracing::warn!(
                "job {namespace}/{name}: looking up unreachable worker VM {vm_id} failed: {err}"
            );
            return Ok(());
        }
    };
    let message = format!(
        "worker VM {vm_id} never accepted SSH; UpCloud reports state {:?}, public IPv4 {}",
        server.state,
        server.public_ipv4.as_deref().unwrap_or("none"),
    );
    tracing::warn!("job {namespace}/{name}: {message}");
    record_event(pool, Some(job_id), "WorkerUnreachable", &message, "Warning").await
}

/// Records the end of the worker's `/tmp/job-status.txt` as a
/// `WorkerStatus` warning event, for a job that failed or never started
/// its container (issue #130). It holds what the container's own logs
/// can't: a failed image pull, the DNS servers the container was given
/// and whether the container was started at all. Best-effort: a worker
/// that can't be read just leaves no event.
async fn record_worker_status(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    ip: &str,
) -> Result<()> {
    let output = match ssh::exec_once(
        ip,
        ctx.worker_ssh_port,
        &ctx.worker_ssh_private_key,
        WORKER_STATUS_COMMAND,
    )
    .await
    {
        Ok(output) if output.exit_status == Some(0) => output,
        Ok(_) => return Ok(()),
        Err(err) => {
            tracing::warn!(
                "job {namespace}/{name}: reading the worker status from {ip} failed: {err}"
            );
            return Ok(());
        }
    };
    let status = String::from_utf8_lossy(&output.stdout);
    let status = status.trim();
    if status.is_empty() {
        return Ok(());
    }
    record_event(
        pool,
        Some(job_id),
        "WorkerStatus",
        &format!("worker status (/tmp/job-status.txt):\n{status}"),
        "Warning",
    )
    .await
}

/// Whether the worker has written a container ID. An SSH error counts
/// as "yes": only a worker that answers, without an ID, is known to have
/// started nothing.
async fn has_container_id(ctx: &JobContext, ip: &str) -> bool {
    match ssh::exec_once(
        ip,
        ctx.worker_ssh_port,
        &ctx.worker_ssh_private_key,
        "cat /tmp/container-id.txt",
    )
    .await
    {
        Ok(output) => {
            output.exit_status == Some(0)
                && !String::from_utf8_lossy(&output.stdout).trim().is_empty()
        }
        Err(_) => true,
    }
}

/// `VolumeDetaching`: detach (if a worker VM exists) then delete the
/// job's real volume, if one was ever created. A detach failure is logged
/// but not fatal -- see this module's own top-level docs on why a retry
/// after a failed `delete_volume` must not get stuck re-detaching an
/// already-detached volume forever. Returns whether the job should
/// advance to `VolumeDeleted` this tick.
async fn handle_volume_detaching(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let Some(provider_volume_id) = job_volume_id(pool, job_id).await? else {
        tracing::debug!(
            "job {namespace}/{name}: no volume was ever created for this run, nothing to delete"
        );
        return Ok(true);
    };

    if ctx.dry_run {
        tracing::info!(
            "DRY-RUN: would detach and delete volume {provider_volume_id} for job {namespace}/{name}"
        );
        return Ok(true);
    }

    if let Some(vm_id) = worker_vm_id(pool, job_id).await? {
        if let Err(err) = ctx
            .provider
            .detach_volume(&vm_id, &provider_volume_id)
            .await
        {
            tracing::warn!(
                "job {namespace}/{name}: detach_volume for {provider_volume_id} from {vm_id} \
                 failed (continuing to delete anyway -- a retry would hit this again on an \
                 already-detached volume): {err}"
            );
        }
    }

    match ctx.provider.delete_volume(&provider_volume_id).await {
        Ok(()) => {
            tracing::info!("job {namespace}/{name}: deleted volume {provider_volume_id}");
            delete_job_volume(pool, job_id).await?;
            job_resources::record_deleted(
                pool,
                job_id,
                job_resources::VOLUME,
                Utc::now().timestamp(),
            )
            .await?;
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

/// `VMTerminating`: delete the job's worker VM, if one was ever created.
/// Runs after `VolumeDetaching`/`VolumeDeleted` specifically because
/// detaching a volume needs the server to still exist. Returns whether
/// the job should advance to `Archived` this tick.
async fn handle_vm_terminating(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    last_transition_time: Option<i64>,
) -> Result<bool> {
    let Some(vm_id) = worker_vm_id(pool, job_id).await? else {
        tracing::debug!(
            "job {namespace}/{name}: no worker VM was ever created, nothing to terminate"
        );
        return Ok(true);
    };
    if ctx.dry_run {
        tracing::info!("DRY-RUN: would delete worker VM {vm_id} for job {namespace}/{name}");
        return Ok(true);
    }

    // UpCloud rejects delete_server on a server that isn't already
    // "stopped" (409 SERVER_STATE_ILLEGAL) -- real finding from Phase 11's
    // own live verification, not assumed. Since Phase 10 leaves the worker
    // VM genuinely running right up until this state, this check isn't
    // optional: without it, every real job's cleanup would hit this same
    // error and retry forever (VMTerminating has no stuck-state timeout of
    // its own, by design -- see is_pre_completion_state).
    let server = match ctx.provider.get_server(&vm_id).await {
        Ok(server) => Some(server),
        Err(ProviderError::NotFound(_)) => None,
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            return Ok(false);
        }
    };

    if let Some(server) = &server {
        if !server.is_stopped() {
            if server.is_started() {
                tracing::info!(
                    "job {namespace}/{name}: stopping worker VM {vm_id} before deleting it"
                );
                if let Err(err) = ctx.provider.stop_server(&vm_id).await {
                    record_failed_attempt(
                        pool,
                        job_id,
                        namespace,
                        name,
                        &err.to_string(),
                        last_transition_time,
                    )
                    .await?;
                    return Ok(false);
                }
            } else {
                tracing::debug!(
                    "job {namespace}/{name}: waiting for worker VM {vm_id} to stop \
                     (state: {}) before deleting it",
                    server.state
                );
            }
            return Ok(false);
        }
    }

    match ctx.provider.delete_server(&vm_id).await {
        Ok(()) => {
            tracing::info!("job {namespace}/{name}: deleted worker VM {vm_id}");
            job_resources::record_deleted(
                pool,
                job_id,
                job_resources::SERVER,
                Utc::now().timestamp(),
            )
            .await?;
            Ok(true)
        }
        Err(err) => {
            record_failed_attempt(
                pool,
                job_id,
                namespace,
                name,
                &err.to_string(),
                last_transition_time,
            )
            .await?;
            Ok(false)
        }
    }
}

async fn insert_job_volume(
    pool: &SqlitePool,
    job_id: &str,
    size_gb: u32,
    tier: volumes::StorageTier,
    provider_volume_id: &str,
    provider_volume_name: &str,
) -> Result<()> {
    let id = Uuid::new_v4().to_string();
    let now = Utc::now().timestamp();
    sqlx::query(
        r#"
        INSERT INTO job_volumes (id, job_id, size_gb, storage_class_name, provider_volume_id, provider_volume_name, mount_point, created_at)
        VALUES (?, ?, ?, ?, ?, ?, NULL, ?)
        "#,
    )
    .bind(id)
    .bind(job_id)
    .bind(size_gb)
    .bind(tier.class_name())
    .bind(provider_volume_id)
    .bind(provider_volume_name)
    .bind(now)
    .execute(pool)
    .await?;
    // Its billing starts now, whatever way the job ends (issue #148).
    job_resources::record_created(
        pool,
        job_id,
        job_resources::VOLUME,
        provider_volume_id,
        provider_volume_name,
        now,
    )
    .await?;
    Ok(())
}

async fn job_volume_id(pool: &SqlitePool, job_id: &str) -> Result<Option<String>> {
    let id: Option<String> =
        sqlx::query_scalar("SELECT provider_volume_id FROM job_volumes WHERE job_id = ?")
            .bind(job_id)
            .fetch_optional(pool)
            .await?
            .flatten();
    Ok(id)
}

async fn delete_job_volume(pool: &SqlitePool, job_id: &str) -> Result<()> {
    sqlx::query("DELETE FROM job_volumes WHERE job_id = ?")
        .bind(job_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Also records the plan the VM was created with (issue #85), so actual
/// cost and the status page use what was really provisioned.
///
/// Also records the VM in `job_resources` (issue #148): its billing
/// starts now, whatever way the job ends.
async fn set_worker_vm(
    pool: &SqlitePool,
    job_id: &str,
    vm_id: &str,
    vm_name: &str,
    plan: &str,
    boot_disk_id: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE jobs SET worker_vm_id = ?, worker_vm_name = ?, worker_plan = ? WHERE id = ?",
    )
    .bind(vm_id)
    .bind(vm_name)
    .bind(plan)
    .bind(job_id)
    .execute(pool)
    .await?;
    let now = Utc::now().timestamp();
    job_resources::record_created(pool, job_id, job_resources::SERVER, vm_id, vm_name, now).await?;
    if let Some(boot_disk_id) = boot_disk_id {
        job_resources::set_boot_disk_id(pool, job_id, boot_disk_id).await?;
    }
    Ok(())
}

async fn worker_vm_id(pool: &SqlitePool, job_id: &str) -> Result<Option<String>> {
    let id: Option<String> = sqlx::query_scalar("SELECT worker_vm_id FROM jobs WHERE id = ?")
        .bind(job_id)
        .fetch_one(pool)
        .await?;
    Ok(id)
}

async fn set_worker_ssh_ip(pool: &SqlitePool, job_id: &str, ip: &str) -> Result<()> {
    sqlx::query("UPDATE jobs SET worker_ssh_ip = ? WHERE id = ?")
        .bind(ip)
        .bind(job_id)
        .execute(pool)
        .await?;
    Ok(())
}

async fn worker_ssh_ip(pool: &SqlitePool, job_id: &str) -> Result<Option<String>> {
    let ip: Option<String> = sqlx::query_scalar("SELECT worker_ssh_ip FROM jobs WHERE id = ?")
        .bind(job_id)
        .fetch_one(pool)
        .await?;
    Ok(ip)
}

/// Records a job's real completion (Phase 10): its exit code and the
/// worker's full container logs, fetched over SSH by
/// `handle_container_running` while the worker VM is still up -- the only
/// time they're ever fetchable, since `VMTerminating` deletes the VM a
/// few states later regardless of whether cleanup succeeds.
/// `jobs.cached_logs` is what `api::logs`'s non-follow/fallback path
/// serves once the worker is gone.
async fn record_completion(
    pool: &SqlitePool,
    job_id: &str,
    exit_code: i64,
    logs: &str,
    logs_timestamped: bool,
    actual_cost: Option<f64>,
) -> Result<()> {
    sqlx::query(
        "UPDATE jobs SET exit_code = ?, cached_logs = ?, cached_logs_timestamped = ?, \
         actual_cost = ?, completed_at = ? WHERE id = ?",
    )
    .bind(exit_code)
    .bind(logs)
    .bind(logs_timestamped)
    .bind(actual_cost)
    .bind(Utc::now().timestamp())
    .bind(job_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Sets `jobs.actual_cost` for a job about to be archived (issue #148),
/// from how long its worker VM and volume really existed
/// (`job_resources`) -- from creation to deletion, which is what the
/// provider bills, whatever way the job ended. A job that is force-failed
/// (`StateTimeout`, `DeadlineExceeded`) or whose provisioning failed after
/// creating a VM or volume never reaches `handle_container_running`'s own
/// cost calculation, but its resources were billed all the same.
///
/// Cleanup has finished by the time a job is archived, so any resource
/// not yet recorded as deleted is recorded as deleted now. A job with no
/// recorded resources (it never got that far, it ran in dry-run mode, or
/// it was provisioned before `job_resources` existed) keeps whatever
/// `actual_cost` it has. Best-effort like every other cost calculation:
/// a pricing or exchange-rate gap keeps the existing value.
async fn record_actual_cost(
    pool: &SqlitePool,
    ctx: &JobContext,
    job_id: &str,
    namespace: &str,
    name: &str,
    spec_str: &str,
    now: i64,
) -> Result<()> {
    job_resources::record_all_deleted(pool, job_id, now).await?;
    let resources = job_resources::for_job(pool, job_id).await?;
    if resources.is_empty() {
        return Ok(());
    }
    let (server_seconds, volume_seconds) = job_resources::lifetimes(&resources);
    let spec: JsonValue = serde_json::from_str(spec_str).unwrap_or(JsonValue::Null);
    let main_currency = pricing::effective_main_currency(pool, &ctx.main_currency).await?;
    let worker_plan: Option<String> =
        sqlx::query_scalar("SELECT worker_plan FROM jobs WHERE id = ?")
            .bind(job_id)
            .fetch_one(pool)
            .await?;
    let cost = match pricing::calculate_actual_cost(
        pool,
        &ctx.zone,
        &spec,
        worker_plan.as_deref(),
        server_seconds,
        volume_seconds,
        &main_currency,
    )
    .await
    {
        Ok(Some(cost)) => cost,
        Ok(None) => return Ok(()),
        Err(err) => {
            tracing::warn!("job {namespace}/{name}: actual_cost calculation failed: {err:?}");
            return Ok(());
        }
    };
    sqlx::query("UPDATE jobs SET actual_cost = ? WHERE id = ?")
        .bind(cost)
        .bind(job_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Records a failed real-call attempt (`retry_count`/`last_error`,
/// both existing columns front-loaded in Phase 1's original schema) and
/// logs it -- at `warn` normally, escalating to `error` once it's been
/// failing for more than `RETRY_ESCALATION_THRESHOLD`. The job always
/// stays in its current state and retries next tick either way: deciding
/// when to actually give up and clean up is Phase 11's job, not this
/// one's -- this is purely about making a stuck job impossible to miss
/// in the logs. Only ever called for a one-shot action's real failure --
/// see this module's own top-level docs on why polling states don't use
/// this for "not ready yet".
async fn record_failed_attempt(
    pool: &SqlitePool,
    job_id: &str,
    namespace: &str,
    name: &str,
    error: &str,
    last_transition_time: Option<i64>,
) -> Result<()> {
    let now = Utc::now().timestamp();
    sqlx::query("UPDATE jobs SET retry_count = retry_count + 1, last_error = ?, updated_at = ? WHERE id = ?")
        .bind(error)
        .bind(now)
        .bind(job_id)
        .execute(pool)
        .await?;

    let retry_count: i64 = sqlx::query_scalar("SELECT retry_count FROM jobs WHERE id = ?")
        .bind(job_id)
        .fetch_one(pool)
        .await?;
    let elapsed = now - last_transition_time.unwrap_or(now);

    if elapsed > RETRY_ESCALATION_THRESHOLD {
        tracing::error!(
            "job {namespace}/{name}: still failing after {elapsed}s (retry #{retry_count}): \
             {error} -- no automatic give-up/cleanup exists yet (Phase 11)"
        );
    } else {
        tracing::warn!(
            "job {namespace}/{name}: attempt failed (retry #{retry_count}), will retry: {error}"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::upcloud::UpCloudProvider;
    use std::collections::HashMap;

    fn mock_ctx(dry_run: bool) -> JobContext {
        JobContext {
            provider: Arc::new(UpCloudProvider::new("unused-in-dry-run")),
            dry_run,
            resource_prefix: "kube-shim-test".to_string(),
            zone: "de-fra1".to_string(),
            worker_template_uuid: "01000000-0000-4000-8000-000030240200".to_string(),
            worker_ssh_public_keys: vec!["ssh-ed25519 AAAA test".to_string()],
            own_public_ip: Some("203.0.113.5".to_string()),
            worker_ssh_private_key: crate::ssh::tests::throwaway_private_key_pem(),
            worker_ssh_port: ssh::SSH_PORT,
            main_currency: "EUR".to_string(),
            plan_filter: Default::default(),
        }
    }

    #[test]
    fn test_next_state_walks_the_full_sequence() {
        let mut state = "Created";
        let mut steps = 0;
        while let Some(next) = next_state(state) {
            state = next;
            steps += 1;
            assert!(steps < 100, "state sequence should terminate");
        }
        assert_eq!(state, TERMINAL_STATE);
        assert_eq!(steps, STATE_SEQUENCE.len() - 1);
    }

    #[test]
    fn test_next_state_terminal_has_no_successor() {
        assert_eq!(next_state(TERMINAL_STATE), None);
    }

    #[test]
    fn test_next_state_unknown_state_returns_none() {
        assert_eq!(next_state("SomeStateFromAFutureSchemaVersion"), None);
    }

    #[test]
    fn test_vm_states_come_before_volume_attach_states() {
        // The real ordering finding this module's top-level docs describe
        // -- attach_volume needs a server UUID, so VM creation must
        // precede it.
        let vm_pending = STATE_SEQUENCE
            .iter()
            .position(|s| *s == "VMPending")
            .unwrap();
        let attaching = STATE_SEQUENCE
            .iter()
            .position(|s| *s == "VolumeAttaching")
            .unwrap();
        assert!(vm_pending < attaching);
    }

    #[tokio::test]
    async fn test_advance_all_moves_each_job_one_step() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'Created', ?, ?, 1)",
        )
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumePending");
    }

    #[tokio::test]
    async fn test_advance_all_ignores_terminal_jobs() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'Archived', 0, 0, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 0);
    }

    #[tokio::test]
    async fn test_advance_all_increments_version() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'Created', ?, ?, 1)",
        )
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        advance_all(&pool, &mock_ctx(true)).await.unwrap();

        let version: i64 = sqlx::query_scalar("SELECT version FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, 2);
    }

    fn ephemeral_volume_spec() -> String {
        serde_json::json!({
            "template": {"spec": {
                "volumes": [{"ephemeral": {"volumeClaimTemplate": {"spec": {
                    "resources": {"requests": {"storage": "1Gi"}},
                    "storageClassName": "kube-shim-fast"
                }}}}],
                "containers": [{"image": "busybox:latest"}]
            }}
        })
        .to_string()
    }

    #[tokio::test]
    async fn test_volume_pending_dry_run_advances_without_provider_call() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumeCreating");

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_volumes WHERE job_id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "dry-run must never write a job_volumes row");
    }

    #[tokio::test]
    async fn test_volume_pending_with_no_ephemeral_volume_advances_without_creating_one() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{\"template\":{\"spec\":{}}}', 'VolumePending', ?, ?, 1)",
        )
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(false)).await.unwrap();
        assert_eq!(advanced, 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_volumes WHERE job_id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_volume_pending_real_success_creates_volume_and_advances() {
        let app = axum::Router::new().route(
            "/1.3/storage",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({
                    "storage": {"uuid": "vol-real-1", "size": 1, "tier": "maxiops", "title": "t", "zone": "de-fra1"}
                }))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumeCreating");

        let (provider_volume_id, storage_class_name): (String, String) = sqlx::query_as(
            "SELECT provider_volume_id, storage_class_name FROM job_volumes WHERE job_id = 'j1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(provider_volume_id, "vol-real-1");
        assert_eq!(storage_class_name, "kube-shim-fast");
    }

    /// Issue #118: a shutdown requested while a job's step is waiting on
    /// the cloud provider lets that step finish and record its volume,
    /// then stops before touching the next job.
    #[tokio::test]
    async fn test_shutdown_mid_tick_finishes_current_job_then_stops() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (trigger, shutdown) = crate::shutdown::channel();
        let trigger = Arc::new(trigger);
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_trigger = trigger.clone();
        let handler_calls = calls.clone();
        let app = axum::Router::new().route(
            "/1.3/storage",
            axum::routing::post(move || {
                let trigger = handler_trigger.clone();
                let calls = handler_calls.clone();
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    // SIGTERM arrives while UpCloud is still answering.
                    trigger.trigger();
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    axum::Json(serde_json::json!({
                        "storage": {"uuid": format!("vol-{n}"), "size": 1, "tier": "maxiops", "title": "t", "zone": "de-fra1"}
                    }))
                }
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        for id in ["j1", "j2"] {
            sqlx::query(
                "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
                 VALUES (?, ?, 'default', ?, 'VolumePending', ?, ?, 1)",
            )
            .bind(id)
            .bind(format!("job-{id}"))
            .bind(ephemeral_volume_spec())
            .bind(now)
            .bind(now)
            .execute(&pool)
            .await
            .unwrap();
        }

        let advanced = advance_all_until(&pool, &ctx, &shutdown).await.unwrap();
        assert_eq!(advanced, 1, "only the job already in flight should advance");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "no new cloud call after shutdown"
        );

        let statuses: Vec<String> = sqlx::query_scalar("SELECT status FROM jobs ORDER BY status")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(statuses, vec!["VolumeCreating", "VolumePending"]);

        // The volume UpCloud created is recorded against the job that
        // asked for it, so nothing is left for the orphan scan to find.
        let recorded: Vec<(String, String)> = sqlx::query_as(
            "SELECT jv.provider_volume_id, j.status FROM job_volumes jv JOIN jobs j ON j.id = jv.job_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            recorded,
            vec![("vol-1".to_string(), "VolumeCreating".to_string())]
        );
    }

    #[tokio::test]
    async fn test_volume_pending_real_failure_retries_and_records_error() {
        let app = axum::Router::new().route(
            "/1.3/storage",
            axum::routing::post(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0, "a failed real call must not advance the job");

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumePending", "must stay put to retry next tick");

        let (retry_count, last_error): (i64, Option<String>) =
            sqlx::query_as("SELECT retry_count, last_error FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(retry_count, 1);
        assert!(!last_error.unwrap().is_empty());

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_volumes WHERE job_id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            count, 0,
            "a failed create must never leave a job_volumes row behind"
        );
    }

    #[tokio::test]
    async fn test_vm_pending_dry_run_advances_without_provider_call() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, worker_vm_id): (String, Option<String>) =
            sqlx::query_as("SELECT status, worker_vm_id FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "FirewallApplying");
        assert!(
            worker_vm_id.is_none(),
            "dry-run must never create a real VM"
        );
    }

    #[tokio::test]
    async fn test_vm_pending_rounds_fractional_request_up_to_a_whole_plan() {
        // UpCloud has no fractional-core/sub-GB-memory plans -- a job
        // that asked for "500m"/"512Mi" must still get sized onto a
        // real, whole-unit plan (the smallest one that fits), even
        // though extract_resource_requests itself now preserves that
        // fractional precision for api::metrics's own purposes.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        let now = Utc::now().timestamp();
        let spec = serde_json::json!({
            "template": {"spec": {
                "containers": [{"image": "x", "resources": {"requests": {"cpu": "500m", "memory": "512Mi"}}}]
            }}
        })
        .to_string();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(spec)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(
            advanced, 1,
            "a fractional request must still find a fitting plan, not error out"
        );

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "FirewallApplying");
    }

    #[tokio::test]
    async fn test_vm_pending_refuses_with_no_ssh_keys_configured() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_public_keys = vec![];

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0);

        let (status, last_error): (String, Option<String>) =
            sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "VMPending");
        assert!(last_error.unwrap().contains("worker_ssh_public_keys"));
    }

    #[tokio::test]
    async fn test_vm_pending_real_success_creates_server_and_advances() {
        let app = axum::Router::new().route(
            "/1.3/server",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({
                    "server": {"uuid": "srv-real-1", "title": "t", "state": "maintenance"}
                }))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();

        crate::workload::seed_test_plans(&pool).await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, worker_vm_id, worker_vm_name): (String, Option<String>, Option<String>) =
            sqlx::query_as("SELECT status, worker_vm_id, worker_vm_name FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "FirewallApplying");
        assert_eq!(worker_vm_id.as_deref(), Some("srv-real-1"));
        assert_eq!(
            worker_vm_name.as_deref(),
            Some("kube-shim-test-worker-default-job-one")
        );
    }

    #[tokio::test]
    async fn test_vm_pending_picks_the_cheapest_catalog_plan_and_records_it() {
        // Issue #85's acceptance case: osmdiffs asks for 6 CPU / 8 GiB.
        // The body UpCloud receives is captured so the test can check
        // the plan and boot-disk tier really sent.
        let captured = Arc::new(std::sync::Mutex::new(None::<serde_json::Value>));
        let sink = captured.clone();
        let app = axum::Router::new().route(
            "/1.3/server",
            axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                let sink = sink.clone();
                async move {
                    *sink.lock().unwrap() = Some(body);
                    axum::Json(serde_json::json!({
                        "server": {"uuid": "srv-osm", "title": "t", "state": "maintenance"}
                    }))
                }
            }),
        );
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(crate::providers::upcloud::tests::mock_server(app).await);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let plan = |name: &str, storage_gb: u32, tier: Option<&str>| crate::providers::PlanInfo {
            name: name.to_string(),
            cpu_cores: 6,
            memory_mb: 16384,
            storage_gb,
            storage_tier: tier.map(str::to_string),
            gpu_count: 0,
            current_offering: true,
        };
        crate::workload::store_plans(
            &pool,
            &[
                plan("6xCPU-16GB", 320, Some("maxiops")),
                plan("CLOUDNATIVE-6xCPU-16GB", 0, None),
            ],
            &Default::default(),
            0,
        )
        .await
        .unwrap();
        insert_provider_price(&pool, "server_plan_6xCPU-16GB", 1.0, 15.4761).await;
        insert_provider_price(&pool, "server_plan_CLOUDNATIVE-6xCPU-16GB", 1.0, 11.0119).await;
        insert_provider_price(&pool, "storage_standard", 1.0, 0.0118).await;
        insert_provider_price(&pool, "ipv4_address", 1.0, 0.4812).await;

        let spec = serde_json::json!({
            "template": {"spec": {
                "containers": [{"image": "x", "resources": {"requests": {"cpu": "6", "memory": "8Gi"}}}]
            }}
        })
        .to_string();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'osmdiffs', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(spec)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let worker_plan: Option<String> =
            sqlx::query_scalar("SELECT worker_plan FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(worker_plan.as_deref(), Some("CLOUDNATIVE-6xCPU-16GB"));
        let body = captured.lock().unwrap().clone().unwrap();
        assert_eq!(body["server"]["plan"], "CLOUDNATIVE-6xCPU-16GB");
        assert_eq!(
            body["server"]["storage_devices"]["storage_device"][0]["tier"],
            "standard"
        );
    }

    #[tokio::test]
    async fn test_vm_pending_no_fitting_plan_records_error() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        let spec = serde_json::json!({
            "template": {"spec": {
                "containers": [{"image": "x", "resources": {"requests": {"cpu": "64", "memory": "256Gi"}}}]
            }}
        })
        .to_string();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(spec)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(false)).await.unwrap();
        assert_eq!(advanced, 0);

        let last_error: Option<String> =
            sqlx::query_scalar("SELECT last_error FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(last_error.unwrap().contains("no available server plan"));
    }

    async fn insert_job_with_vm(pool: &SqlitePool, status: &str, vm_id: &str) {
        // created_at/last_transition_time must be realistic (not the
        // literal epoch) -- Phase 11's stuck-timeout/deadline enforcement
        // in advance_all() treats a row that looks decades old exactly
        // like a real, genuinely stuck job and force-fails it.
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', '{}', ?, ?, ?, ?, ?, 1)",
        )
        .bind(status)
        .bind(vm_id)
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_firewall_applying_includes_ssh_rule_from_own_ip() {
        // create_firewall_rules POSTs one rule per call (outbound x2, then
        // inbound) -- collect every body rather than asserting inline in
        // the handler, since only the *last* call carries the IP.
        let bodies: Arc<std::sync::Mutex<Vec<String>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let bodies_clone = bodies.clone();
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::post(move |body: String| {
                let bodies = bodies_clone.clone();
                async move {
                    bodies.lock().unwrap().push(body);
                    axum::Json(serde_json::json!({"firewall_rule": {}}))
                }
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallApplying", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "FirewallVerified");

        let bodies = bodies.lock().unwrap();
        assert_eq!(
            bodies.len(),
            11,
            "2 outbound rules + 1 inbound SSH rule + 8 DNS reply rules"
        );
        assert!(bodies
            .iter()
            .any(|b| b.contains("203.0.113.5") && b.contains("\"destination_port_start\":\"22\"")));
    }

    #[tokio::test]
    async fn test_firewall_applying_accepts_dns_replies_from_upcloud_resolvers() {
        // Issue #138: UpCloud's firewall is stateless, so replies from its
        // resolvers need their own inbound rules, UDP and TCP from port 53.
        let bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let bodies_clone = bodies.clone();
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                let bodies = bodies_clone.clone();
                async move {
                    bodies.lock().unwrap().push(body["firewall_rule"].clone());
                    axum::Json(serde_json::json!({"firewall_rule": {}}))
                }
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallApplying", "srv1").await;
        advance_all(&pool, &ctx).await.unwrap();

        let bodies = bodies.lock().unwrap();
        for (family, address) in [
            ("IPv4", "94.237.127.9"),
            ("IPv4", "94.237.40.9"),
            ("IPv6", "2a04:3540:53::1"),
            ("IPv6", "2a04:3544:53::1"),
        ] {
            for protocol in ["udp", "tcp"] {
                let expected = serde_json::json!({
                    "direction": "in", "action": "accept", "family": family,
                    "protocol": protocol,
                    "source_address_start": address, "source_address_end": address,
                    "source_port_start": "53", "source_port_end": "53"
                });
                assert!(
                    bodies.contains(&expected),
                    "missing {protocol} rule for {address}"
                );
            }
        }
        // The DNS rules come last, which `FirewallVerified` relies on.
        assert_eq!(bodies.last().unwrap()["source_port_start"], "53");
    }

    #[tokio::test]
    async fn test_firewall_applying_with_unknown_own_ip_skips_ssh_rule() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::post(|body: String| async move {
                assert!(!body.contains("\"destination_port_start\":\"22\""));
                axum::Json(serde_json::json!({"firewall_rule": {}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);
        ctx.own_public_ip = None;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallApplying", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
    }

    #[tokio::test]
    async fn test_firewall_verified_waits_until_rules_present() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"firewall_rules": {"firewall_rule": []}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallVerified", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(
            advanced, 0,
            "must not advance until rules are actually visible"
        );

        let (retry_count, status): (i64, String) =
            sqlx::query_as("SELECT retry_count, status FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "FirewallVerified");
        assert_eq!(
            retry_count, 0,
            "not-ready-yet must not count as a failed attempt"
        );
    }

    #[tokio::test]
    async fn test_firewall_verified_advances_once_outbound_and_dns_rules_present() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"firewall_rules": {"firewall_rule": [
                    {"direction": "out", "action": "accept", "family": "IPv4"},
                    {"direction": "in", "action": "accept", "family": "IPv6",
                     "protocol": "tcp", "source_address_start": "2a04:3544:53::1",
                     "source_port_start": "53", "source_port_end": "53"}
                ]}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallVerified", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
    }

    #[tokio::test]
    async fn test_firewall_verified_waits_for_dns_reply_rules() {
        // Outbound alone isn't enough: the DNS reply rules are posted
        // last and may not be visible yet (issue #138).
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"firewall_rules": {"firewall_rule": [
                    {"direction": "out", "action": "accept", "family": "IPv4"}
                ]}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "FirewallVerified", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0);
    }

    #[tokio::test]
    async fn test_vm_creating_waits_while_maintenance_then_advances_once_started() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "server": {"uuid": "srv1", "title": "t", "state": "started",
                               "ip_addresses": {"ip_address": [
                                   {"access": "public", "family": "IPv4", "address": "1.2.3.4"}
                               ]}}
                }))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMCreating", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, worker_ssh_ip): (String, Option<String>) =
            sqlx::query_as("SELECT status, worker_ssh_ip FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "VMRunning");
        assert_eq!(worker_ssh_ip.as_deref(), Some("1.2.3.4"));
    }

    #[tokio::test]
    async fn test_vm_creating_still_maintenance_does_not_advance() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "maintenance"}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMCreating", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0);
    }

    #[tokio::test]
    async fn test_volume_attaching_calls_provider_when_volume_tracked() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/storage/attach",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"server": {}})) }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VolumeAttaching", "srv1").await;
        sqlx::query(
            "INSERT INTO job_volumes (id, job_id, size_gb, storage_class_name, provider_volume_id, created_at) \
             VALUES ('jv1', 'j1', 1, 'kube-shim-standard', 'vol1', 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
    }

    #[tokio::test]
    async fn test_volume_attaching_with_no_volume_advances_without_calling_provider() {
        // No route registered -- would fail loudly if attach_volume were
        // called for a job that never requested a volume.
        let app = axum::Router::new();
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VolumeAttaching", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
    }

    // --- Issue #84: container env/command/args delivered over SSH ---

    /// The osmdiffs container from issue #84.
    fn osmdiffs_spec() -> String {
        serde_json::json!({"template": {"spec": {"containers": [{
            "image": "ghcr.io/brawer/osmdiffs:latest",
            "env": [{"name": "RUN_ID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}],
            "envFrom": [{"secretRef": {"name": "osmdiffs-s3-credentials"}}],
            "args": ["run", "--workdir", "/workdir", "--run_id", "$(RUN_ID)"]
        }]}}})
        .to_string()
    }

    async fn insert_job_with_spec(pool: &SqlitePool, status: &str, spec: &str, ip: Option<&str>) {
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, worker_ssh_ip, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'osmdiffs-1762410000', 'default', ?, ?, 'srv1', ?, ?, ?, ?, 1)",
        )
        .bind(spec)
        .bind(status)
        .bind(ip)
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn insert_s3_secret(pool: &SqlitePool) {
        use base64::Engine;
        let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let data = serde_json::json!({
            "PUBLIC_S3_ENDPOINT": b64("https://s3.example"),
            "PUBLIC_S3_SECRET_KEY": b64("hunter2"),
            "TLS_KEY": b64("-----BEGIN KEY-----\nabc\n-----END KEY-----\n")
        });
        sqlx::query(
            "INSERT INTO secrets (id, name, namespace, data, created_at, updated_at, version) \
             VALUES ('s1', 'osmdiffs-s3-credentials', 'default', ?, 0, 0, 1)",
        )
        .bind(data.to_string())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn job_status_and_error(pool: &SqlitePool) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = 'j1'")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_container_configuring_delivers_env_and_args_over_ssh() {
        let (host, port, received) = crate::ssh::tests::mock_upload_ssh_server(0).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_s3_secret(&pool).await;
        insert_job_with_spec(&pool, "ContainerConfiguring", &osmdiffs_spec(), Some(&host)).await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);
        assert_eq!(job_status_and_error(&pool).await.0, "ContainerRunning");

        let received = received.lock().unwrap().clone();
        let commands: Vec<&str> = received.iter().map(|(c, _)| c.as_str()).collect();
        assert_eq!(
            commands,
            [
                cloud_init::UPLOAD_ENV_COMMAND,
                cloud_init::UPLOAD_SECRET_ENV_COMMAND,
                cloud_init::UPLOAD_COMMAND_COMMAND,
                cloud_init::UPLOAD_ARGS_COMMAND,
                cloud_init::READY_COMMAND,
            ]
        );
        assert_eq!(
            String::from_utf8(received[0].1.clone()).unwrap(),
            "PUBLIC_S3_ENDPOINT=https://s3.example\n\
             PUBLIC_S3_SECRET_KEY=hunter2\n\
             RUN_ID=osmdiffs-1762410000\n"
        );
        assert_eq!(
            received[1].1,
            b"TLS_KEY\0-----BEGIN KEY-----\nabc\n-----END KEY-----\n\0".to_vec()
        );
        assert!(received[2].1.is_empty());
        assert_eq!(
            received[3].1,
            b"run\0--workdir\0/workdir\0--run_id\0osmdiffs-1762410000\0".to_vec()
        );
    }

    #[tokio::test]
    async fn test_container_configuring_waits_while_ssh_is_not_up() {
        // Nothing listens on this port: still booting, not a failure.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_s3_secret(&pool).await;
        insert_job_with_spec(
            &pool,
            "ContainerConfiguring",
            &osmdiffs_spec(),
            Some("127.0.0.1"),
        )
        .await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 0);
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "ContainerConfiguring");
        // Issue #160: the SSH error is kept, but not as a failed attempt.
        let last_error = last_error.unwrap();
        assert!(
            last_error.starts_with("SSH to worker 127.0.0.1: "),
            "{last_error}"
        );
        let retry_count: i64 = sqlx::query_scalar("SELECT retry_count FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(retry_count, 0);
    }

    #[test]
    fn test_ssh_wait_log_due_once_per_interval_after_the_first() {
        let entered = 1000;
        // Quiet during the first interval: a fresh VM's sshd takes ~10s.
        assert!(!ssh_wait_log_due(entered, None, entered + 10));
        assert!(!ssh_wait_log_due(entered, Some(entered + 10), entered + 59));
        // First failure in each later interval logs, the rest don't.
        assert!(ssh_wait_log_due(entered, Some(entered + 59), entered + 60));
        assert!(!ssh_wait_log_due(entered, Some(entered + 60), entered + 90));
        assert!(ssh_wait_log_due(entered, Some(entered + 90), entered + 125));
        // First failure seen at all, already late (e.g. after a restart).
        assert!(ssh_wait_log_due(entered, None, entered + 200));
    }

    #[tokio::test]
    async fn test_container_configuring_timeout_reports_ssh_error_and_server_state() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "server": {"uuid": "srv1", "title": "t", "state": "maintenance",
                               "ip_addresses": {"ip_address": [
                                   {"access": "public", "family": "IPv4", "address": "1.2.3.4"}
                               ]}}
                }))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_spec(
            &pool,
            "ContainerConfiguring",
            &osmdiffs_spec(),
            Some("1.2.3.4"),
        )
        .await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "UPDATE jobs SET last_transition_time = ?, \
             last_error = 'SSH to worker 1.2.3.4: connection timed out after 10s' WHERE id = 'j1'",
        )
        .bind(now - (RETRY_ESCALATION_THRESHOLD + 1))
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "Failed");
        assert_eq!(
            last_error.unwrap(),
            format!(
                "StateTimeout: stuck in ContainerConfiguring for over \
                 {RETRY_ESCALATION_THRESHOLD}s (last error: SSH to worker 1.2.3.4: \
                 connection timed out after 10s)"
            )
        );
        let message: String = sqlx::query_scalar(
            "SELECT message FROM events WHERE job_id = 'j1' AND reason = 'WorkerUnreachable'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(message.contains("state \"maintenance\""), "{message}");
        assert!(message.contains("1.2.3.4"), "{message}");
    }

    #[tokio::test]
    async fn test_state_timeout_ignores_an_unrelated_last_error() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_spec(&pool, "VolumeAttached", &osmdiffs_spec(), Some("1.2.3.4")).await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "UPDATE jobs SET last_transition_time = ?, last_error = 'attach failed' WHERE id = 'j1'",
        )
        .bind(now - (RETRY_ESCALATION_THRESHOLD + 1))
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(advance_all(&pool, &mock_ctx(false)).await.unwrap(), 1);
        let last_error = job_status_and_error(&pool).await.1.unwrap();
        assert!(!last_error.contains("attach failed"), "{last_error}");
    }

    #[tokio::test]
    async fn test_container_configuring_failed_remote_write_is_a_failed_attempt() {
        let (host, port, _received) = crate::ssh::tests::mock_upload_ssh_server(1).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_s3_secret(&pool).await;
        insert_job_with_spec(&pool, "ContainerConfiguring", &osmdiffs_spec(), Some(&host)).await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 0);
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "ContainerConfiguring");
        assert!(last_error.unwrap().contains("exit status Some(1)"));
    }

    #[tokio::test]
    async fn test_missing_secret_blocks_vm_creation_with_one_warning_event() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        insert_job_with_spec(&pool, "VMPending", &osmdiffs_spec(), None).await;

        for _ in 0..2 {
            assert_eq!(advance_all(&pool, &mock_ctx(true)).await.unwrap(), 0);
        }
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "VMPending", "no worker VM without its Secret");
        let last_error = last_error.unwrap();
        assert!(
            last_error.contains("secret \"osmdiffs-s3-credentials\" not found"),
            "{last_error}"
        );

        let events: Vec<(String, String)> =
            sqlx::query_as("SELECT reason, type FROM events WHERE job_id = 'j1'")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            events,
            [(
                "CreateContainerConfigError".to_string(),
                "Warning".to_string()
            )],
            "one event per distinct error, not one per retry"
        );

        // Once the Secret exists, the job moves on.
        insert_s3_secret(&pool).await;
        assert_eq!(advance_all(&pool, &mock_ctx(true)).await.unwrap(), 1);
        assert_eq!(job_status_and_error(&pool).await.0, "FirewallApplying");
    }

    async fn insert_job_with_ssh_ip(pool: &SqlitePool, status: &str, ip: &str) {
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, worker_ssh_ip, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', '{}', ?, 'srv1', ?, ?, ?, ?, 1)",
        )
        .bind(status)
        .bind(ip)
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_container_running_waits_while_no_exit_code_file_yet() {
        // No "cat /tmp/exit-code" entry -- the mock server's default
        // (empty stdout, exit 1) simulates the file not existing yet.
        let (host, port) = crate::ssh::tests::mock_ssh_server(HashMap::new()).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0, "must not advance until /tmp/exit-code exists");

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "ContainerRunning");
    }

    #[tokio::test]
    async fn test_container_running_zero_exit_code_advances_to_succeeded() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("0", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert(
            "podman logs --timestamps abc123",
            ("hello from the container\n", 0),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, exit_code, cached_logs): (String, Option<i64>, Option<String>) =
            sqlx::query_as("SELECT status, exit_code, cached_logs FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Succeeded");
        assert_eq!(exit_code, Some(0));
        assert_eq!(cached_logs.as_deref(), Some("hello from the container\n"));
    }

    #[tokio::test]
    async fn test_container_running_caches_logs_with_normalized_timestamps() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("0", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert(
            "podman logs --timestamps abc123",
            (
                "2026-11-07T10:26:27.5012345+00:00 first\n2026-11-07T10:26:28.5+00:00 second\n",
                0,
            ),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        advance_all(&pool, &ctx).await.unwrap();

        let (cached_logs, timestamped): (Option<String>, i64) =
            sqlx::query_as("SELECT cached_logs, cached_logs_timestamped FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            cached_logs.as_deref(),
            Some("2026-11-07T10:26:27.501234500Z first\n2026-11-07T10:26:28.500000000Z second\n")
        );
        assert_eq!(timestamped, 1);
    }

    #[tokio::test]
    async fn test_container_running_caches_stdout_and_stderr_in_time_order() {
        use crate::ssh::tests::MockOut;
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", (vec![MockOut::Stdout("0")], 0));
        responses.insert(
            "cat /tmp/container-id.txt",
            (vec![MockOut::Stdout("abc123")], 0),
        );
        responses.insert(
            "podman logs --timestamps abc123",
            (
                vec![
                    MockOut::Stdout(
                        "2026-11-07T12:30:32.473409+00:00 first line\n\
                         2026-11-07T12:30:33.475578+00:00 nameserver 94.237.127.9\n",
                    ),
                    MockOut::Stderr("2026-11-07T12:30:33.473721+00:00 to stderr\n"),
                ],
                0,
            ),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server_with_output(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        advance_all(&pool, &ctx).await.unwrap();

        let cached_logs: Option<String> =
            sqlx::query_scalar("SELECT cached_logs FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            cached_logs.as_deref(),
            Some(
                "2026-11-07T12:30:32.473409000Z first line\n\
                 2026-11-07T12:30:33.473721000Z to stderr\n\
                 2026-11-07T12:30:33.475578000Z nameserver 94.237.127.9\n"
            )
        );
    }

    async fn insert_provider_price(pool: &SqlitePool, price_key: &str, amount: f64, price: f64) {
        sqlx::query(
            "INSERT INTO provider_pricing (zone, price_key, amount, price, currency, fetched_at) \
             VALUES ('de-fra1', ?, ?, ?, 'EUR', 0)",
        )
        .bind(price_key)
        .bind(amount)
        .bind(price)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_container_running_records_actual_cost_on_completion() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("0", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("hello\n", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();

        crate::workload::seed_test_plans(&pool).await;
        insert_provider_price(&pool, "server_plan_DEV-1xCPU-1GB-10GB", 1.0, 0.4464).await;
        let now = Utc::now().timestamp();
        let one_hour_ago = now - 3600;
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, worker_ssh_ip, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'ContainerRunning', 'srv1', ?, ?, ?, ?, 1)",
        )
        .bind(&host)
        .bind(one_hour_ago) // created_at: the job genuinely started an hour ago
        .bind(now)
        .bind(now) // last_transition_time: recently entered this state, not "stuck"
        .execute(&pool)
        .await
        .unwrap();

        advance_all(&pool, &ctx).await.unwrap();

        let actual_cost: Option<f64> =
            sqlx::query_scalar("SELECT actual_cost FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        // Real elapsed duration was ~1 hour -- same cost as the 1-hour
        // estimate test above, computed from real wall-clock time now,
        // not the (here, absent) activeDeadlineSeconds. The tolerance is
        // wide enough to absorb the real seconds that pass between
        // `one_hour_ago` being computed above and `advance_all` calling
        // `Utc::now()` again internally (observed to exceed 1s on a
        // loaded CI runner) without masking an actually-wrong result.
        assert!((actual_cost.unwrap() - 0.004464).abs() < 0.0005);
    }

    #[tokio::test]
    async fn test_container_running_nonzero_exit_code_advances_to_failed() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("1", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("boom\n", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, exit_code): (String, Option<i64>) =
            sqlx::query_as("SELECT status, exit_code FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Failed");
        assert_eq!(exit_code, Some(1));

        // "Failed" must rejoin the normal cleanup path, same as "Succeeded".
        assert_eq!(next_state("Failed"), Some("VolumeDetaching"));
    }

    async fn worker_status_events(pool: &SqlitePool) -> Vec<(String, String)> {
        sqlx::query_as("SELECT message, type FROM events WHERE reason = 'WorkerStatus'")
            .fetch_all(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_failed_container_records_worker_status_event() {
        // Issue #130: the status file says what the container's own logs
        // can't, such as the DNS servers it was given.
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("1", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("dns error\n", 0));
        responses.insert(
            WORKER_STATUS_COMMAND,
            (
                "Container DNS servers: 94.237.127.9\nStarting container...\n",
                0,
            ),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let events = worker_status_events(&pool).await;
        assert_eq!(events.len(), 1);
        let (message, event_type) = &events[0];
        assert_eq!(event_type, "Warning");
        assert!(message.contains("Container DNS servers: 94.237.127.9"));
        assert!(message.contains("Starting container..."));
    }

    #[tokio::test]
    async fn test_succeeded_container_records_no_worker_status_event() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("0", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("ok\n", 0));
        responses.insert(WORKER_STATUS_COMMAND, ("Starting container...\n", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        assert!(worker_status_events(&pool).await.is_empty());
    }

    #[tokio::test]
    async fn test_failed_container_without_status_file_records_no_event() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("1", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("boom\n", 0));
        responses.insert(WORKER_STATUS_COMMAND, ("", 1));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        assert!(worker_status_events(&pool).await.is_empty());
    }

    #[tokio::test]
    async fn test_container_never_started_reports_start_error_as_logs() {
        // runAsNonRoot's image check refused to start the container.
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("1", 0));
        responses.insert("cat /tmp/container-id.txt", ("", 1));
        responses.insert(
            "cat /tmp/start-error.txt",
            (
                "kube-shim: runAsNonRoot is set and image x will run as root\n",
                0,
            ),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let (status, logs): (String, Option<String>) =
            sqlx::query_as("SELECT status, cached_logs FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Failed");
        assert!(logs.unwrap().contains("will run as root"));
    }

    #[tokio::test]
    async fn test_failed_container_caches_both_stdout_and_stderr() {
        use crate::ssh::tests::MockOut;
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", (vec![MockOut::Stdout("1")], 0));
        responses.insert(
            "cat /tmp/container-id.txt",
            (vec![MockOut::Stdout("abc123")], 0),
        );
        responses.insert(
            "podman logs --timestamps abc123",
            (vec![MockOut::Stdout("out\n"), MockOut::Stderr("err\n")], 0),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server_with_output(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let (status, logs): (String, Option<String>) =
            sqlx::query_as("SELECT status, cached_logs FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Failed");
        assert_eq!(logs.as_deref(), Some("out\nerr\n"));

        let empty_log_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE reason = 'EmptyLogs'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(empty_log_events, 0, "the log isn't empty");
    }

    #[tokio::test]
    async fn test_failed_container_with_empty_logs_records_a_warning() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("1", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let events: Vec<(String, String)> = sqlx::query_as(
            "SELECT type, message FROM events WHERE job_id = 'j1' AND reason = 'EmptyLogs'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "Warning");
        assert!(
            events[0].1.contains("exited with code 1"),
            "{}",
            events[0].1
        );
    }

    #[tokio::test]
    async fn test_succeeded_container_with_empty_logs_records_no_warning() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/exit-code", ("0", 0));
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        responses.insert("podman logs --timestamps abc123", ("", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;
        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);

        let empty_log_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE reason = 'EmptyLogs'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(empty_log_events, 0);
    }

    #[tokio::test]
    async fn test_container_running_with_no_ssh_key_configured_advances_without_exit_code() {
        let (host, port) = crate::ssh::tests::mock_ssh_server(HashMap::new()).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;
        ctx.worker_ssh_private_key = String::new();

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_ssh_ip(&pool, "ContainerRunning", &host).await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, exit_code): (String, Option<i64>) =
            sqlx::query_as("SELECT status, exit_code FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Succeeded");
        assert_eq!(exit_code, None);
    }

    #[tokio::test]
    async fn test_volume_detaching_with_no_tracked_volume_advances_immediately() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'VolumeDetaching', 0, 0, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumeDeleted");
    }

    #[tokio::test]
    async fn test_volume_detaching_real_success_detaches_deletes_and_advances() {
        let app = axum::Router::new()
            .route(
                "/1.3/server/:uuid/storage/detach",
                axum::routing::post(|| async { axum::Json(serde_json::json!({"server": {}})) }),
            )
            .route(
                "/1.3/storage/:uuid",
                axum::routing::delete(|| async { axum::http::StatusCode::NO_CONTENT }),
            );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VolumeDetaching", "srv1").await;
        sqlx::query(
            "INSERT INTO job_volumes (id, job_id, size_gb, storage_class_name, provider_volume_id, created_at) \
             VALUES ('jv1', 'j1', 1, 'kube-shim-standard', 'vol-real-1', 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VolumeDeleted");

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_volumes WHERE job_id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_volume_detaching_tolerates_detach_failure_and_still_deletes() {
        // No /storage/attach|detach route registered at all -- the detach
        // call 404s, which must be logged and ignored, not block delete.
        let app = axum::Router::new().route(
            "/1.3/storage/:uuid",
            axum::routing::delete(|| async { axum::http::StatusCode::NO_CONTENT }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VolumeDetaching", "srv1").await;
        sqlx::query(
            "INSERT INTO job_volumes (id, job_id, size_gb, storage_class_name, provider_volume_id, created_at) \
             VALUES ('jv1', 'j1', 1, 'kube-shim-standard', 'vol-real-1', 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1, "a detach failure must not block delete_volume");
    }

    #[tokio::test]
    async fn test_volume_detaching_dry_run_does_not_delete_tracked_row() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'VolumeDetaching', 0, 0, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_volumes (id, job_id, size_gb, storage_class_name, provider_volume_id, created_at) \
             VALUES ('jv1', 'j1', 1, 'kube-shim-standard', 'vol-abc', 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        advance_all(&pool, &mock_ctx(true)).await.unwrap();

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_volumes WHERE job_id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            count, 1,
            "dry-run must not touch a real-looking tracked row"
        );
    }

    #[tokio::test]
    async fn test_vm_terminating_with_no_vm_advances_immediately() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'VMTerminating', 0, 0, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "Archived");
    }

    #[tokio::test]
    async fn test_vm_terminating_real_success_deletes_and_advances() {
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "stopped"}}))
            })
            .delete(|| async { axum::http::StatusCode::NO_CONTENT }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMTerminating", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "Archived");
    }

    #[tokio::test]
    async fn test_archiving_a_force_failed_job_records_its_actual_cost() {
        // Issue #148: a job force-failed with a StateTimeout never reaches
        // ContainerRunning's own cost calculation, but its VM and volume
        // were billed from creation until deletion.
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "stopped"}}))
            })
            .delete(|| async { axum::http::StatusCode::NO_CONTENT }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        crate::workload::seed_test_plans(&pool).await;
        for (key, price) in [
            ("server_plan_DEV-1xCPU-1GB-10GB", 0.4464),
            ("storage_standard", 0.0118),
        ] {
            sqlx::query(
                "INSERT INTO provider_pricing (zone, price_key, amount, price, currency, fetched_at) \
                 VALUES ('de-fra1', ?, 1, ?, 'EUR', 0)",
            )
            .bind(key)
            .bind(price)
            .execute(&pool)
            .await
            .unwrap();
        }
        let now = Utc::now().timestamp();
        let spec = serde_json::json!({"template": {"spec": {
            "containers": [{"image": "busybox:latest"}],
            "volumes": [{"ephemeral": {"volumeClaimTemplate": {"spec": {
                "resources": {"requests": {"storage": "10Gi"}},
                "storageClassName": "kube-shim-standard"
            }}}}]
        }}})
        .to_string();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, worker_plan, \
             last_error, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMTerminating', 'srv1', \
             'DEV-1xCPU-1GB-10GB', 'StateTimeout: stuck in ContainerRunning', ?, ?, ?, 1)",
        )
        .bind(&spec)
        .bind(now - 7300)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();
        // The VM existed for two hours (until this tick deletes it), the
        // volume for one.
        job_resources::record_created(&pool, "j1", job_resources::SERVER, "srv1", "w", now - 7200)
            .await
            .unwrap();
        job_resources::record_created(&pool, "j1", job_resources::VOLUME, "vol1", "v", now - 7200)
            .await
            .unwrap();
        job_resources::record_deleted(&pool, "j1", job_resources::VOLUME, now - 3600)
            .await
            .unwrap();

        advance_all(&pool, &ctx).await.unwrap();

        let (status, actual_cost): (String, Option<f64>) =
            sqlx::query_as("SELECT status, actual_cost FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Archived");
        // 2h of the VM (0.004464/h) plus 1h of the 10GB volume (0.000118/GB/h).
        let expected = 2.0 * 0.004464 + 10.0 * 0.000118;
        assert!(
            (actual_cost.unwrap() - expected).abs() < 1e-4,
            "{actual_cost:?}"
        );
        let resources = job_resources::for_job(&pool, "j1").await.unwrap();
        assert!(resources.iter().all(|r| r.deleted_at.is_some()));
    }

    #[tokio::test]
    async fn test_archiving_a_job_that_created_nothing_leaves_actual_cost_unset() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'VMTerminating', 0, 0, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        advance_all(&pool, &mock_ctx(false)).await.unwrap();

        let actual_cost: Option<f64> =
            sqlx::query_scalar("SELECT actual_cost FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(actual_cost, None);
    }

    #[tokio::test]
    async fn test_vm_terminating_stops_a_running_server_before_deleting_it() {
        // Phase 11's real live finding: UpCloud refuses delete_server on a
        // server that's still "started" (409 SERVER_STATE_ILLEGAL). This
        // tick must call stop_server instead of delete_server, and must
        // NOT advance the job yet -- deletion only happens once a later
        // tick observes "stopped".
        let delete_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let delete_called_clone = delete_called.clone();
        let stop_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_called_clone = stop_called.clone();
        let app = axum::Router::new()
            .route(
                "/1.3/server/:uuid",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "started"}}))
                })
                .delete(move || {
                    delete_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    async { axum::http::StatusCode::NO_CONTENT }
                }),
            )
            .route(
                "/1.3/server/:uuid/stop",
                axum::routing::post(move || {
                    stop_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    async {
                        axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "started"}}))
                    }
                }),
            );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMTerminating", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(
            advanced, 0,
            "must not advance until the server is actually stopped"
        );
        assert!(stop_called.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            !delete_called.load(std::sync::atomic::Ordering::SeqCst),
            "must not call delete_server while the server is still started"
        );

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VMTerminating");
    }

    #[tokio::test]
    async fn test_vm_terminating_waits_while_server_is_stopping() {
        // An intermediate state (neither "started" nor "stopped" yet) must
        // not re-issue stop_server, and must not advance.
        let app = axum::Router::new().route(
            "/1.3/server/:uuid",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"server": {"uuid": "srv1", "title": "t", "state": "stopping"}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMTerminating", "srv1").await;

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 0);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "VMTerminating");
    }

    // --- Phase 11: activeDeadlineSeconds / stuck-state enforcement ---

    #[test]
    fn test_is_pre_completion_state_covers_the_working_states_only() {
        for state in [
            "Created",
            "VolumePending",
            "VolumeCreating",
            "VolumeCreated",
            "VMPending",
            "FirewallApplying",
            "FirewallVerified",
            "VMCreating",
            "VMRunning",
            "VolumeAttaching",
            "VolumeAttached",
            "ContainerConfiguring",
            "ContainerRunning",
        ] {
            assert!(is_pre_completion_state(state), "{state} should be covered");
        }
        for state in [
            "Succeeded",
            "Failed",
            "VolumeDetaching",
            "VolumeDeleted",
            "VMTerminating",
            "Archived",
            "SomeUnknownState",
        ] {
            assert!(
                !is_pre_completion_state(state),
                "{state} should not be covered"
            );
        }
    }

    async fn insert_job_with_deadline(
        pool: &SqlitePool,
        status: &str,
        created_at: i64,
        last_transition_time: i64,
        active_deadline_seconds: i64,
    ) {
        let spec = serde_json::json!({
            "activeDeadlineSeconds": active_deadline_seconds,
            "template": {"spec": {"containers": [{"image": "busybox:latest"}]}}
        })
        .to_string();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', ?, ?, ?, ?, ?, 1)",
        )
        .bind(spec)
        .bind(status)
        .bind(created_at)
        .bind(created_at)
        .bind(last_transition_time)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_active_deadline_seconds_exceeded_forces_failed() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        // Created 100s ago with a 60s deadline -- already exceeded, even
        // though this particular state (VolumeAttached, a mock
        // passthrough) hasn't itself been "stuck" for long at all.
        insert_job_with_deadline(&pool, "VolumeAttached", now - 100, now - 5, 60).await;

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, last_error): (String, Option<String>) =
            sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Failed");
        assert!(last_error.unwrap().contains("DeadlineExceeded"));

        let (reason, event_type, message): (String, String, String) =
            sqlx::query_as("SELECT reason, type, message FROM events WHERE job_id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(reason, "Failed");
        assert_eq!(event_type, "Warning");
        assert!(message.contains("DeadlineExceeded"));
    }

    #[tokio::test]
    async fn test_normal_transition_records_a_normal_event() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "VMTerminating", "srv1").await;

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let (reason, event_type): (String, String) =
            sqlx::query_as("SELECT reason, type FROM events WHERE job_id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(reason, "Archived");
        assert_eq!(event_type, "Normal");
    }

    #[tokio::test]
    async fn test_active_deadline_seconds_not_yet_exceeded_advances_normally() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        // Created 10s ago with a 3600s deadline -- nowhere close.
        insert_job_with_deadline(&pool, "VolumeAttached", now - 10, now - 5, 3600).await;

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "ContainerConfiguring");
    }

    #[tokio::test]
    async fn test_active_deadline_seconds_does_not_apply_once_in_cleanup() {
        // A job whose deadline passed ages ago but is already cleaning up
        // (VolumeDetaching, past Succeeded/Failed) must not be yanked back
        // to "Failed" -- is_pre_completion_state excludes this state.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        insert_job_with_deadline(&pool, "VolumeDetaching", now - 100_000, now - 100_000, 60).await;

        let advanced = advance_all(&pool, &mock_ctx(true)).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            status, "VolumeDeleted",
            "normal cleanup must proceed untouched"
        );
    }

    #[tokio::test]
    async fn test_stuck_one_shot_state_times_out_to_failed() {
        // VolumePending, repeatedly failing against a real provider error,
        // for far longer than RETRY_ESCALATION_THRESHOLD -- must give up
        // rather than retry forever (the gap Phase 8/9 explicitly left
        // open for Phase 11 to close).
        let app = axum::Router::new().route(
            "/1.3/storage",
            axum::routing::post(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        // No activeDeadlineSeconds this time -- only the per-state stuck
        // timeout should fire.
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, last_transition_time, retry_count, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, ?, 40, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now - 1000)
        .bind(now - 1000)
        .bind(now - (RETRY_ESCALATION_THRESHOLD + 1))
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let (status, last_error): (String, Option<String>) =
            sqlx::query_as("SELECT status, last_error FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "Failed");
        assert!(last_error.unwrap().contains("StateTimeout"));
    }

    #[tokio::test]
    async fn test_stuck_polling_state_times_out_to_failed() {
        // FirewallVerified, never seeing the expected rules appear, for
        // far longer than RETRY_ESCALATION_THRESHOLD.
        let app = axum::Router::new().route(
            "/1.3/server/:uuid/firewall_rule",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"firewall_rules": {"firewall_rule": []}}))
            }),
        );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', '{}', 'FirewallVerified', 'srv1', ?, ?, ?, 1)",
        )
        .bind(now - 1000)
        .bind(now - 1000)
        .bind(now - (RETRY_ESCALATION_THRESHOLD + 1))
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);

        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'j1'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "Failed");
    }

    /// A `ContainerRunning` job with a worker IP and an
    /// `activeDeadlineSeconds` spec, for the issue #129 tests.
    async fn insert_running_job(
        pool: &SqlitePool,
        ip: &str,
        created_at: i64,
        last_transition_time: i64,
        active_deadline_seconds: i64,
    ) {
        let spec = serde_json::json!({
            "activeDeadlineSeconds": active_deadline_seconds,
            "template": {"spec": {"containers": [{"image": "busybox:latest"}]}}
        })
        .to_string();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_id, worker_ssh_ip, created_at, updated_at, last_transition_time, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'ContainerRunning', 'srv1', ?, ?, ?, ?, 1)",
        )
        .bind(spec)
        .bind(ip)
        .bind(created_at)
        .bind(created_at)
        .bind(last_transition_time)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_running_container_is_not_timed_out_before_its_deadline() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        insert_running_job(&pool, &host, now - 700, now - 600, 3600).await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 0);
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "ContainerRunning");
        assert_eq!(last_error, None);
    }

    #[tokio::test]
    async fn test_running_container_past_its_deadline_is_failed() {
        let mut responses = HashMap::new();
        responses.insert("cat /tmp/container-id.txt", ("abc123", 0));
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        insert_running_job(&pool, &host, now - 3700, now - 600, 3600).await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 1);
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "Failed");
        assert!(last_error.unwrap().contains("DeadlineExceeded"));
    }

    #[tokio::test]
    async fn test_container_without_id_fails_after_start_timeout() {
        // No container-id.txt: the mock's default reply is exit 1.
        let (host, port) = crate::ssh::tests::mock_ssh_server(HashMap::new()).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        let entered = now - (CONTAINER_START_TIMEOUT + 1);
        insert_running_job(&pool, &host, entered - 60, entered, 86400).await;

        advance_all(&pool, &ctx).await.unwrap();
        let (status, last_error) = job_status_and_error(&pool).await;
        assert_eq!(status, "Failed");
        assert!(last_error.unwrap().contains("ContainerNeverStarted"));
    }

    #[tokio::test]
    async fn test_container_never_started_records_worker_status_event() {
        // Issue #130: a stuck pull is otherwise indistinguishable from a
        // silent container.
        let mut responses = HashMap::new();
        responses.insert(
            WORKER_STATUS_COMMAND,
            (
                "Starting container...\nTrying to pull docker.io/library/busybox:1.36.1...\n",
                0,
            ),
        );
        let (host, port) = crate::ssh::tests::mock_ssh_server(responses).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        let entered = now - (CONTAINER_START_TIMEOUT + 1);
        insert_running_job(&pool, &host, entered - 60, entered, 86400).await;

        advance_all(&pool, &ctx).await.unwrap();
        let (status, _) = job_status_and_error(&pool).await;
        assert_eq!(status, "Failed");
        let events = worker_status_events(&pool).await;
        assert_eq!(events.len(), 1);
        assert!(events[0]
            .0
            .contains("Trying to pull docker.io/library/busybox"));
    }

    #[tokio::test]
    async fn test_container_without_id_waits_within_start_timeout() {
        let (host, port) = crate::ssh::tests::mock_ssh_server(HashMap::new()).await;
        let mut ctx = mock_ctx(false);
        ctx.worker_ssh_port = port;

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        insert_running_job(&pool, &host, now - 700, now - 600, 86400).await;

        assert_eq!(advance_all(&pool, &ctx).await.unwrap(), 0);
        assert_eq!(job_status_and_error(&pool).await.0, "ContainerRunning");
    }

    #[tokio::test]
    async fn test_volume_pending_reuses_existing_untracked_volume_instead_of_duplicating() {
        // Simulates a crash between create_volume() succeeding and
        // insert_job_volume() committing: the real volume already exists
        // (with the exact expected title) but nothing tracks it yet.
        let create_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let create_called_clone = create_called.clone();
        let app = axum::Router::new()
            .route(
                "/1.3/storage/normal",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"storages": {"storage": [
                        {"uuid": "vol-existing", "size": 1, "tier": "maxiops", "title": "kube-shim-test-vol-default-job-one", "zone": "de-fra1"}
                    ]}}))
                }),
            )
            .route(
                "/1.3/storage",
                axum::routing::post(move || {
                    create_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }
                }),
            );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
        assert!(
            !create_called.load(std::sync::atomic::Ordering::SeqCst),
            "must reuse the existing volume, never call create_volume"
        );

        let provider_volume_id: String =
            sqlx::query_scalar("SELECT provider_volume_id FROM job_volumes WHERE job_id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(provider_volume_id, "vol-existing");
    }

    /// Phase 16: a job named identically to one in a *different*
    /// namespace must never have the Phase 11 idempotency-reuse check
    /// above alias onto that other namespace's volume -- `name` alone
    /// is only unique per-namespace (`api::job::create_job`'s own
    /// uniqueness check), so the title built from it must include
    /// `namespace` too (see `naming`'s own docs for the bug this
    /// closes). The existing volume here is titled for "staging",
    /// this job is "default" -- real creation must still happen.
    #[tokio::test]
    async fn test_volume_pending_does_not_reuse_another_namespaces_identically_named_job() {
        let create_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let create_called_clone = create_called.clone();
        let app = axum::Router::new()
            .route(
                "/1.3/storage/normal",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"storages": {"storage": [
                        {"uuid": "vol-other-ns", "size": 1, "tier": "maxiops", "title": "kube-shim-test-vol-staging-job-one", "zone": "de-fra1"}
                    ]}}))
                }),
            )
            .route(
                "/1.3/storage",
                axum::routing::post(move || {
                    create_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    async {
                        axum::Json(serde_json::json!({"storage": {
                            "uuid": "vol-new", "size": 1, "tier": "maxiops",
                            "title": "kube-shim-test-vol-default-job-one", "zone": "de-fra1"
                        }}))
                    }
                }),
            );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VolumePending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
        assert!(
            create_called.load(std::sync::atomic::Ordering::SeqCst),
            "must create its own volume, never alias onto another namespace's"
        );

        let provider_volume_id: String =
            sqlx::query_scalar("SELECT provider_volume_id FROM job_volumes WHERE job_id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(provider_volume_id, "vol-new");
    }

    #[tokio::test]
    async fn test_vm_pending_reuses_existing_untracked_server_instead_of_duplicating() {
        let create_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let create_called_clone = create_called.clone();
        let app = axum::Router::new()
            .route(
                "/1.3/server",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({"servers": {"server": [
                        {"uuid": "srv-existing", "title": "kube-shim-test-worker-default-job-one", "state": "started", "zone": "de-fra1"}
                    ]}}))
                })
                .post(move || {
                    create_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }
                }),
            );
        let provider = crate::providers::upcloud::tests::mock_server(app).await;
        let mut ctx = mock_ctx(false);
        ctx.provider = Arc::new(provider);

        let pool = crate::db::init_pool(":memory:").await.unwrap();

        crate::workload::seed_test_plans(&pool).await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, created_at, updated_at, version) \
             VALUES ('j1', 'job-one', 'default', ?, 'VMPending', ?, ?, 1)",
        )
        .bind(ephemeral_volume_spec())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        let advanced = advance_all(&pool, &ctx).await.unwrap();
        assert_eq!(advanced, 1);
        assert!(
            !create_called.load(std::sync::atomic::Ordering::SeqCst),
            "must reuse the existing server, never call create_server"
        );

        let worker_vm_id: Option<String> =
            sqlx::query_scalar("SELECT worker_vm_id FROM jobs WHERE id = 'j1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(worker_vm_id.as_deref(), Some("srv-existing"));
    }
}
