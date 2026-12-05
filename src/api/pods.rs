//! Minimal synthetic Pod GET (Phase 12) -- exists so `kubectl describe
//! pod` has a base object to fetch before it goes on to list events for
//! it (`api::events`). This project has no standalone Pod resource
//! otherwise -- `api::logs`'s own `/log` subresource is the only other
//! place "pod name" means anything (see that module's docs on the 1:1
//! job/pod mapping, which this reuses).
//!
//! **What `kubectl get pod` prints (issue #159).** Besides the phase,
//! the Pod carries what upstream's `printPod` reads, derived from the
//! job's own state:
//!
//! - `spec.nodeName` is the worker VM, once one exists -- the job's
//!   pod is scheduled the moment its VM is created. Until then there is
//!   no `containerStatuses`, as for an unscheduled real pod.
//! - `status.containerStatuses[0]` is `waiting` (`ContainerCreating`)
//!   while the VM is still being set up, `running` and ready once the
//!   job reaches `ContainerRunning`, and `terminated` with the
//!   container's exit code (`Completed` or `Error`) after that.
//!   `restartCount` is always 0: kube-shim never restarts a container.
//! - A run that failed without the container exiting (a deadline, a
//!   worker that never started it) has no exit code to report. Its
//!   container status is left out and `status.reason`/`message` say
//!   why instead, from the `Failed` event, as a real pod does for
//!   `DeadlineExceeded`.
//! - `status.hostIP` is the worker's public IPv4. There is no
//!   `podIPs`: the container sits on podman's default bridge network,
//!   whose address can't be reached from outside the worker VM.

use super::secret::ObjectMeta;
use crate::reconcile::job::RUN_FAILED_SQL;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqlitePool};

/// The one container a job run has: `containers[0]` of the job's pod
/// template, which is the only container kube-shim runs.
#[derive(Debug, Serialize, Deserialize)]
pub struct Container {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
}

/// `kubectl logs` reads `spec.containers[0].name` to pick the container
/// when none is given, and panics if the list is empty (issue #155), so
/// it always holds exactly one entry.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodSpec {
    pub containers: Vec<Container>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
}

/// Kubernetes' `ContainerState`: exactly one of the three is set.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ContainerState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<ContainerStateWaiting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<ContainerStateRunning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminated: Option<ContainerStateTerminated>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct ContainerStateWaiting {
    pub reason: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerStateRunning {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerStateTerminated {
    pub exit_code: i64,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerStatus {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    pub ready: bool,
    pub started: bool,
    pub restart_count: i64,
    pub state: ContainerState,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct HostIp {
    pub ip: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodStatus {
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "hostIP")]
    pub host_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", rename = "hostIPs")]
    pub host_ips: Vec<HostIp>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub container_statuses: Vec<ContainerStatus>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pod {
    pub api_version: String,
    pub kind: String,
    pub metadata: ObjectMeta,
    pub spec: PodSpec,
    pub status: PodStatus,
}

/// The pod's one container, from `template.spec.containers[0]` of the
/// stored job spec. A real Job always names its container; a spec
/// without one (or one that doesn't parse) falls back to the pod's own
/// name, so the list is never empty.
///
/// `pub(crate)`: `api::logs` checks a `?container=` against this same
/// name, so the name kubectl copies from the Pod always passes.
pub(crate) fn container_for(job_spec: &str, pod_name: &str) -> Container {
    let spec: serde_json::Value = serde_json::from_str(job_spec).unwrap_or_default();
    let container = spec.pointer("/template/spec/containers/0");
    let field = |key: &str| {
        container
            .and_then(|c| c.get(key))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    Container {
        name: field("name").unwrap_or_else(|| pod_name.to_string()),
        image: field("image"),
    }
}

/// Maps this project's own job state machine
/// (`reconcile::job::STATE_SEQUENCE`) onto the handful of phases a real
/// Pod reports. Everything before `ContainerRunning` is still
/// provisioning (`Pending`, same as a real pod whose containers haven't
/// started yet); the cleanup tail (`VolumeDetaching` onward) keeps
/// reporting whatever terminal phase the job already reached. `failed`
/// is `reconcile::job::RUN_FAILED_SQL` for the row, since `status`
/// itself has moved on to a cleanup state by then and no longer says
/// `Succeeded`/`Failed` directly.
///
/// `pub(crate)`: also reused by `api::job::status_for` (Phase 13) to
/// derive a standalone `Job`'s own `active`/`succeeded`/`failed`
/// status fields -- one state->outcome inference, two representations,
/// not a second copy of this same three-way mapping.
pub(crate) fn phase_for(status: &str, failed: bool) -> &'static str {
    match status {
        "ContainerRunning" => "Running",
        "Succeeded" => "Succeeded",
        "Failed" => "Failed",
        "VolumeDetaching" | "VolumeDeleted" | "VMTerminating" | "Archived" => {
            if failed {
                "Failed"
            } else {
                "Succeeded"
            }
        }
        _ => "Pending",
    }
}

/// What `container_status_for` derives a container's status from: one
/// job row, plus the time of its `ContainerRunning` event.
struct Run<'a> {
    phase: &'a str,
    scheduled: bool,
    exit_code: Option<i64>,
    started_at: Option<i64>,
    finished_at: Option<i64>,
}

/// The pod's one container status, or `None` when there is nothing
/// honest to report: the pod isn't scheduled yet, or its run failed
/// without the container exiting (see this module's docs).
fn container_status_for(container: &Container, run: &Run) -> Option<ContainerStatus> {
    let time = |t: Option<i64>| t.map(super::secret::rfc3339);
    let state = match run.phase {
        "Pending" if run.scheduled => ContainerState {
            waiting: Some(ContainerStateWaiting {
                reason: "ContainerCreating".to_string(),
            }),
            ..Default::default()
        },
        "Running" => ContainerState {
            running: Some(ContainerStateRunning {
                started_at: time(run.started_at),
            }),
            ..Default::default()
        },
        "Succeeded" | "Failed" => {
            let exit_code = match (run.exit_code, run.phase) {
                (Some(code), _) => code,
                (None, "Succeeded") => 0,
                (None, _) => return None,
            };
            ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code,
                    reason: if exit_code == 0 { "Completed" } else { "Error" }.to_string(),
                    started_at: time(run.started_at),
                    finished_at: time(run.finished_at),
                }),
                ..Default::default()
            }
        }
        _ => return None,
    };
    let running = state.running.is_some();
    Some(ContainerStatus {
        name: container.name.clone(),
        image: container.image.clone(),
        ready: running,
        started: running,
        restart_count: 0,
        state,
    })
}

/// A force-failed run's `Failed` event message starts with a reason,
/// as in `DeadlineExceeded: activeDeadlineSeconds (60s) exceeded`.
/// Returns that reason and the whole message.
fn failure_reason(message: &str) -> Option<(String, String)> {
    let (reason, _) = message.split_once(':')?;
    let is_reason = reason.starts_with(|c: char| c.is_ascii_uppercase())
        && reason.chars().all(|c| c.is_ascii_alphanumeric());
    is_reason.then(|| (reason.to_string(), message.to_string()))
}

pub async fn get_pod(
    State(pool): State<SqlitePool>,
    Path((namespace, name)): Path<(String, String)>,
) -> Result<Json<Pod>, (StatusCode, String)> {
    let row = sqlx::query(&format!(
        "SELECT status, {RUN_FAILED_SQL}, created_at, spec, worker_vm_name, worker_ssh_ip, \
                exit_code, completed_at, \
                (SELECT MIN(timestamp) FROM events \
                 WHERE events.job_id = jobs.id AND events.reason = 'ContainerRunning'), \
                (SELECT message FROM events \
                 WHERE events.job_id = jobs.id AND events.reason = 'Failed' \
                 ORDER BY timestamp DESC LIMIT 1) \
         FROM jobs WHERE namespace = ? AND name = ?"
    ))
    .bind(&namespace)
    .bind(&name)
    .fetch_optional(&pool)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let Some(row) = row else {
        return Err((StatusCode::NOT_FOUND, "Pod not found".to_string()));
    };
    let status: String = row.get(0);
    let failed: bool = row.get(1);
    let spec: String = row.get(3);
    let container = container_for(&spec, &name);
    let node_name: Option<String> = row.get(4);
    let host_ip: Option<String> = row.get(5);
    let phase = phase_for(&status, failed);
    let run = Run {
        phase,
        scheduled: node_name.is_some(),
        exit_code: row.get(6),
        started_at: row.get(8),
        finished_at: row.get(7),
    };
    let container_status = container_status_for(&container, &run);
    let failed_message: Option<String> = row.get(9);
    let (reason, message) = match (&container_status, phase) {
        (None, "Failed") => failed_message
            .as_deref()
            .and_then(failure_reason)
            .map_or((None, None), |(r, m)| (Some(r), Some(m))),
        _ => (None, None),
    };

    Ok(Json(Pod {
        api_version: "v1".to_string(),
        kind: "Pod".to_string(),
        metadata: ObjectMeta {
            name,
            namespace: Some(namespace),
            uid: None,
            creation_timestamp: Some(super::secret::rfc3339(row.get(2))),
            ..Default::default()
        },
        spec: PodSpec {
            containers: vec![container],
            node_name,
        },
        status: PodStatus {
            phase: phase.to_string(),
            reason,
            message,
            host_ips: host_ip.iter().map(|ip| HostIp { ip: ip.clone() }).collect(),
            host_ip,
            container_statuses: container_status.into_iter().collect(),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{routing::get, Router};
    use tower::ServiceExt;

    async fn insert_job(pool: &SqlitePool, name: &str, status: &str, last_error: Option<&str>) {
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, last_error, created_at, updated_at, version) \
             VALUES (?, ?, 'default', '{}', ?, ?, 0, 0, 1)",
        )
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(name)
        .bind(status)
        .bind(last_error)
        .execute(pool)
        .await
        .unwrap();
    }

    fn router(pool: SqlitePool) -> Router {
        Router::new()
            .route("/api/v1/namespaces/:namespace/pods/:name", get(get_pod))
            .with_state(pool)
    }

    async fn get_phase(pool: &SqlitePool, name: &str) -> String {
        fetch_pod(pool, name).await.status.phase
    }

    async fn fetch_pod(pool: &SqlitePool, name: &str) -> Pod {
        let response = router(pool.clone())
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!("/api/v1/namespaces/default/pods/{name}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn test_spec_names_the_job_templates_container() {
        // Issue #155: `kubectl logs <pod>` indexes spec.containers[0]
        // and panicked on a Pod without one.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "ContainerRunning", None).await;
        sqlx::query("UPDATE jobs SET spec = ? WHERE name = 'p1'")
            .bind(
                serde_json::json!({"template": {"spec": {"containers": [
                    {"name": "osmdiffs", "image": "ghcr.io/example/osmdiffs:1"}
                ]}}})
                .to_string(),
            )
            .execute(&pool)
            .await
            .unwrap();
        let pod = fetch_pod(&pool, "p1").await;
        assert_eq!(pod.spec.containers.len(), 1);
        assert_eq!(pod.spec.containers[0].name, "osmdiffs");
        assert_eq!(
            pod.spec.containers[0].image.as_deref(),
            Some("ghcr.io/example/osmdiffs:1")
        );
    }

    #[tokio::test]
    async fn test_spec_without_a_container_name_falls_back_to_the_pod_name() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "Archived", None).await;
        let pod = fetch_pod(&pool, "p1").await;
        assert_eq!(pod.spec.containers.len(), 1);
        assert_eq!(pod.spec.containers[0].name, "p1");
        assert_eq!(pod.spec.containers[0].image, None);
    }

    #[tokio::test]
    async fn test_pre_container_states_are_pending() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VMPending", None).await;
        assert_eq!(get_phase(&pool, "p1").await, "Pending");
    }

    #[tokio::test]
    async fn test_container_running_is_running() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "ContainerRunning", None).await;
        assert_eq!(get_phase(&pool, "p1").await, "Running");
    }

    #[tokio::test]
    async fn test_cleanup_tail_after_success_stays_succeeded() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VMTerminating", None).await;
        assert_eq!(get_phase(&pool, "p1").await, "Succeeded");
    }

    #[tokio::test]
    async fn test_cleanup_tail_after_forced_failure_stays_failed() {
        // force_failed records a Failed event; a later cleanup retry
        // overwrote last_error with something unrelated.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VolumeDetaching", Some("delete_volume failed")).await;
        insert_failed_event(&pool, "p1").await;
        assert_eq!(get_phase(&pool, "p1").await, "Failed");
    }

    #[tokio::test]
    async fn test_archived_after_nonzero_exit_code_stays_failed() {
        // The first OSMDiffs run on the live instance (issue #120): exit
        // code 1, no last_error, then cleanup through to Archived.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "Archived", None).await;
        set_exit_code(&pool, "p1", 1).await;
        assert_eq!(get_phase(&pool, "p1").await, "Failed");
    }

    #[tokio::test]
    async fn test_archived_after_success_with_earlier_retry_stays_succeeded() {
        // A retry before completion left last_error set; the run then
        // exited 0.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "Archived", Some("create_server failed")).await;
        set_exit_code(&pool, "p1", 0).await;
        assert_eq!(get_phase(&pool, "p1").await, "Succeeded");
    }

    async fn set_exit_code(pool: &SqlitePool, name: &str, exit_code: i64) {
        sqlx::query("UPDATE jobs SET exit_code = ? WHERE name = ?")
            .bind(exit_code)
            .bind(name)
            .execute(pool)
            .await
            .unwrap();
    }

    async fn insert_failed_event(pool: &SqlitePool, name: &str) {
        sqlx::query(
            "INSERT INTO events (id, job_id, reason, message, timestamp, type) \
             SELECT 'e1', id, 'Failed', '', 0, 'Warning' FROM jobs WHERE name = ?",
        )
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
    }

    /// The cells `kubectl get pod -o wide` prints for the Pod:
    /// READY, STATUS, RESTARTS, IP, NODE.
    async fn printed(pool: &SqlitePool, name: &str) -> Vec<String> {
        let pod = serde_json::to_value(fetch_pod(pool, name).await).unwrap();
        let table = crate::table::to_table(
            &pod,
            "v1",
            crate::table::IncludeObject::None,
            chrono::Utc::now(),
        )
        .unwrap();
        let cells = table["rows"][0]["cells"].as_array().unwrap().clone();
        [1, 2, 3, 5, 6]
            .iter()
            .map(|&i| cells[i].as_str().unwrap().to_string())
            .collect()
    }

    async fn schedule(pool: &SqlitePool, name: &str) {
        sqlx::query(
            "UPDATE jobs SET worker_vm_name = 'kube-shim-worker-a', worker_ssh_ip = '203.0.113.7' \
             WHERE name = ?",
        )
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn insert_event(pool: &SqlitePool, name: &str, reason: &str, message: &str, at: i64) {
        sqlx::query(
            "INSERT INTO events (id, job_id, reason, message, timestamp, type) \
             SELECT ?, id, ?, ?, ?, 'Normal' FROM jobs WHERE name = ?",
        )
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(reason)
        .bind(message)
        .bind(at)
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_unscheduled_pod_has_no_container_status() {
        // Issue #159: no worker VM yet, like a real pod not yet bound
        // to a node.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VolumeCreating", None).await;
        let pod = fetch_pod(&pool, "p1").await;
        assert!(pod.status.container_statuses.is_empty());
        assert_eq!(pod.spec.node_name, None);
        assert_eq!(
            printed(&pool, "p1").await,
            ["0/1", "Pending", "0", "<none>", "<none>"]
        );
    }

    #[tokio::test]
    async fn test_scheduled_pending_pod_is_container_creating() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VMCreating", None).await;
        schedule(&pool, "p1").await;
        let pod = fetch_pod(&pool, "p1").await;
        assert_eq!(pod.spec.node_name.as_deref(), Some("kube-shim-worker-a"));
        assert_eq!(pod.status.host_ip.as_deref(), Some("203.0.113.7"));
        assert_eq!(
            printed(&pool, "p1").await,
            [
                "0/1",
                "ContainerCreating",
                "0",
                "<none>",
                "kube-shim-worker-a"
            ]
        );
    }

    #[tokio::test]
    async fn test_running_pod_is_ready() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "ContainerRunning", None).await;
        schedule(&pool, "p1").await;
        insert_event(&pool, "p1", "ContainerRunning", "", 1_764_158_400).await;
        let pod = fetch_pod(&pool, "p1").await;
        let status = &pod.status.container_statuses[0];
        assert!(status.ready);
        assert_eq!(status.restart_count, 0);
        assert_eq!(
            status.state.running.as_ref().unwrap().started_at.as_deref(),
            Some("2025-11-26T12:00:00Z")
        );
        assert_eq!(
            printed(&pool, "p1").await,
            ["1/1", "Running", "0", "<none>", "kube-shim-worker-a"]
        );
    }

    #[tokio::test]
    async fn test_succeeded_pod_is_completed() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "Archived", None).await;
        schedule(&pool, "p1").await;
        set_exit_code(&pool, "p1", 0).await;
        assert_eq!(
            printed(&pool, "p1").await,
            ["0/1", "Completed", "0", "<none>", "kube-shim-worker-a"]
        );
    }

    #[tokio::test]
    async fn test_nonzero_exit_is_error_with_its_exit_code() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "VMTerminating", None).await;
        schedule(&pool, "p1").await;
        set_exit_code(&pool, "p1", 3).await;
        let pod = fetch_pod(&pool, "p1").await;
        let terminated = pod.status.container_statuses[0]
            .state
            .terminated
            .as_ref()
            .unwrap();
        assert_eq!(terminated.exit_code, 3);
        assert_eq!(printed(&pool, "p1").await[1], "Error");
    }

    #[tokio::test]
    async fn test_force_failed_pod_shows_the_failure_reason() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job(&pool, "p1", "Archived", None).await;
        schedule(&pool, "p1").await;
        insert_event(
            &pool,
            "p1",
            "Failed",
            "DeadlineExceeded: activeDeadlineSeconds (60s) exceeded",
            1,
        )
        .await;
        let pod = fetch_pod(&pool, "p1").await;
        assert!(pod.status.container_statuses.is_empty());
        assert_eq!(pod.status.reason.as_deref(), Some("DeadlineExceeded"));
        assert_eq!(printed(&pool, "p1").await[..2], ["0/1", "DeadlineExceeded"]);
    }

    #[test]
    fn test_failure_reason() {
        assert_eq!(
            failure_reason("StateTimeout: stuck in VMCreating").map(|(r, _)| r),
            Some("StateTimeout".to_string())
        );
        assert_eq!(
            failure_reason("Transitioned from Succeeded to Failed"),
            None
        );
        assert_eq!(failure_reason("deleted by user: x"), None);
    }

    #[tokio::test]
    async fn test_unknown_pod_is_404() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        let response = router(pool)
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v1/namespaces/default/pods/nope")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
