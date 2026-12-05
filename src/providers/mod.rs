//! `CloudProvider`: the seam between the reconciliation loop and whichever
//! cloud actually provisions volumes/servers/firewalls (Phase 7).
//! `UpCloudProvider` (`src/providers/upcloud/`) is the only implementation
//! for now. This is a lightweight seam, not a finished multi-cloud
//! abstraction -- its exact method signatures should be expected to
//! change once a second provider (Hetzner or Infomaniak, see
//! docs/IMPLEMENTATION_PLAN.md "Future Work") is actually implemented
//! against it, rather than guessed correctly in advance.

pub mod upcloud;

use async_trait::async_trait;
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProviderError {
    /// The provider rejected our credentials outright (HTTP 401/403).
    /// Kept distinct from `Api` so callers can react differently -- e.g.
    /// the startup connectivity check (`main.rs`) logs this as a clear,
    /// actionable warning rather than a generic failure.
    #[error("authentication failed: {0}")]
    AuthenticationFailed(String),
    #[error("resource not found: {0}")]
    NotFound(String),
    #[error("provider API error ({status}): {message}")]
    Api { status: u16, message: String },
    #[error("request failed: {0}")]
    Request(#[from] reqwest::Error),
}

#[derive(Debug, Clone)]
pub struct CreateVolumeRequest {
    pub size_gb: u32,
    /// Provider-specific tier name -- e.g. `StorageTier::upcloud_tier()`
    /// (Phase 5) for `UpCloudProvider`. Deliberately a plain string, not a
    /// shared enum: which tier names exist is entirely provider-specific
    /// (see `src/volumes.rs`'s own module docs on why this project
    /// doesn't try to unify that further).
    pub tier: String,
    pub title: String,
    pub zone: String,
}

#[derive(Debug, Clone)]
pub struct Volume {
    pub id: String,
    pub size_gb: u32,
    pub tier: String,
    pub title: String,
    pub zone: String,
}

#[derive(Debug, Clone)]
pub struct CreateServerRequest {
    pub title: String,
    pub hostname: String,
    pub zone: String,
    /// Provider-specific server plan name, e.g. `"DEV-1xCPU-1GB-10GB"`
    /// (see `src/workload.rs`'s `ServerPlan`, Phase 5).
    pub plan: String,
    /// UUID of the OS template to clone the boot disk from.
    pub template_uuid: String,
    /// Boot disk size in GB -- separate from any ephemeral scratch volume
    /// attached later via `attach_volume`.
    pub boot_disk_size_gb: u32,
    /// Provider-specific storage tier for the boot disk (issue #85): the
    /// plan's own tier when the plan includes storage, so the disk is
    /// billed as part of the plan.
    pub boot_disk_tier: String,
    pub ssh_public_keys: Vec<String>,
    /// UpCloud's own "server setup script" mechanism (their `user_data`
    /// field): a plain-text shell script (not base64, not a URL -- just
    /// the literal script body) executed as root on first boot. Phase 9's
    /// `src/cloud_init.rs` builds this; see its own docs for why
    /// job-supplied values inside it are never interpolated as raw shell
    /// text.
    pub user_data: String,
}

#[derive(Debug, Clone)]
pub struct Server {
    pub id: String,
    pub title: String,
    /// Provider-native state string (e.g. `"maintenance"`, `"started"`,
    /// `"stopped"` for UpCloud) -- not normalized into a shared enum yet,
    /// since there's only one provider to normalize against. A closed
    /// Rust enum here would need a catch-all variant anyway (UpCloud can
    /// introduce a new transitional value any time, same reasoning as
    /// `CreateVolumeRequest::tier`'s own doc comment), and would mean
    /// leaking one specific provider's vocabulary into a struct meant to
    /// stay provider-agnostic. `is_started`/`is_stopped` below exist so
    /// callers compare against one named place instead of a scattered
    /// string literal at each call site.
    pub state: String,
    pub public_ipv4: Option<String>,
    pub public_ipv6: Option<String>,
    /// The server's IPv4 address on the provider's private network
    /// (UpCloud's "utility" network), if it has one -- the Node's
    /// `InternalIP` (issue #159).
    pub private_ipv4: Option<String>,
    /// The provider's ID for the disk the server boots from, if the
    /// response listed it -- the cost report's `ResourceId` for the
    /// boot disk's charge (issue #148).
    pub boot_disk_id: Option<String>,
}

impl Server {
    pub fn is_started(&self) -> bool {
        self.state == "started"
    }

    pub fn is_stopped(&self) -> bool {
        self.state == "stopped"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirewallDirection {
    In,
    Out,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirewallAction {
    Accept,
    Drop,
}

/// Mirrors UpCloud's own firewall rule shape closely (rather than
/// inventing a different abstraction) -- there's no second provider yet
/// to unify against, and the real API requires one rule per IP family, so
/// `family` is part of a single rule, not implied. `source_address`
/// covers this project's actual needs (an exact single address, e.g. the
/// shim's own VPS IP) -- serialized as a single-address range
/// (`source_address_start == source_address_end`) against UpCloud's own
/// range-shaped fields, which is a real, simpler subset of what the API
/// allows, not the full range feature.
///
/// `source_port_start`/`source_port_end` exist because UpCloud's firewall
/// is stateless (issue #138): a reply to an outbound request is just
/// another inbound packet, so e.g. DNS replies need an inbound rule
/// matching their source port 53. UpCloud only accepts port fields
/// together with a `protocol` of `tcp` or `udp`.
#[derive(Debug, Clone)]
pub struct FirewallRule {
    pub direction: FirewallDirection,
    pub action: FirewallAction,
    pub family: FirewallFamily,
    pub protocol: Option<String>,
    pub source_address: Option<String>,
    pub source_port_start: Option<String>,
    pub source_port_end: Option<String>,
    pub destination_port_start: Option<String>,
    pub destination_port_end: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirewallFamily {
    Ipv4,
    Ipv6,
}

/// One entry from the provider's pricing catalog -- deliberately raw and
/// unnormalized (`amount`/`price` straight from UpCloud's own `GET
/// /1.3/price` response, cents per `amount` units) rather than a rich
/// typed cost model: Phase 14a is where that model actually gets
/// designed, once ECB-rate conversion and budget accrual exist to build
/// it for. Committing to a shape now would just mean redesigning it then.
///
/// `currency` is the account's *own real* billing currency for this
/// price, read directly from the response's own top-level
/// `prices.currency` field -- verified hands-on against a live UpCloud
/// account (`EUR`), but **not a fixed, UpCloud-wide constant**: UpCloud
/// bills other accounts in `USD`. An earlier version of this struct had
/// no `currency` field at all, silently dropping it; Phase 14a's own
/// cost calculation is what actually needs to know which currency these
/// numbers are in, rather than assuming.
#[derive(Debug, Clone, PartialEq)]
pub struct PriceEntry {
    pub amount: f64,
    pub price: f64,
    pub currency: String,
}

/// One server plan from the provider's own catalog (`GET /1.3/plan` for
/// UpCloud) -- synced daily into `provider_plans` by
/// `reconcile::pricing` (issue #85), never hardcoded: UpCloud adds and
/// retires plans often enough that a hand-maintained list goes stale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanInfo {
    pub name: String,
    pub cpu_cores: u32,
    pub memory_mb: u32,
    /// Storage the plan includes, in GB (`0` for e.g. UpCloud's
    /// `CLOUDNATIVE-*` family, whose boot disk is billed separately).
    pub storage_gb: u32,
    /// Tier of the included storage (`"maxiops"`, `"standard"`), `None`
    /// when the plan includes none.
    pub storage_tier: Option<String>,
    pub gpu_count: u32,
    /// `false` for plans UpCloud lists but no longer sells
    /// (`current_offering: "no"`, e.g. `DEV-1xCPU-1GB-10GB`).
    pub current_offering: bool,
}

#[async_trait]
pub trait CloudProvider: Send + Sync {
    /// The provider's own display/brand name (e.g. `"UpCloud"`) --
    /// used wherever FOCUS wants to know which cloud actually
    /// hosts/provides the resource (`HostProviderName`,
    /// `ServiceProviderName` in `api::cost_report`), so a future
    /// second provider doesn't require editing that module at all.
    fn provider_name(&self) -> &str;
    /// The legal entity that actually issues invoices for this
    /// provider (e.g. `"UpCloud Ltd"`) -- kept separate from
    /// `provider_name` since it can genuinely differ (a reseller, or
    /// a brand name vs. the registered company name); used for
    /// `InvoiceIssuerName`.
    fn invoice_issuer_name(&self) -> &str;

    async fn create_volume(&self, req: CreateVolumeRequest) -> Result<Volume, ProviderError>;
    async fn delete_volume(&self, volume_id: &str) -> Result<(), ProviderError>;
    /// Every volume that currently exists in `zone` -- not filtered by
    /// title/prefix; callers do that themselves (Phase 8's orphan scan is
    /// the first one). Added alongside orphan scanning specifically:
    /// there's no way to find an *untracked* resource without first being
    /// able to list what actually exists.
    async fn list_volumes(&self, zone: &str) -> Result<Vec<Volume>, ProviderError>;
    async fn attach_volume(&self, server_id: &str, volume_id: &str) -> Result<(), ProviderError>;
    async fn detach_volume(&self, server_id: &str, volume_id: &str) -> Result<(), ProviderError>;

    async fn create_server(&self, req: CreateServerRequest) -> Result<Server, ProviderError>;
    /// For polling after `create_server`: UpCloud's own server creation is
    /// asynchronous (the response returns before the server is actually
    /// ready) -- verified against the real API reference, not assumed;
    /// see docs/IMPLEMENTATION_PLAN.md Phase 7. Phase 9 is what actually
    /// builds the poll loop; this method is the primitive it polls with.
    async fn get_server(&self, server_id: &str) -> Result<Server, ProviderError>;
    /// UpCloud rejects `delete_server` on a server whose `state` isn't
    /// `"stopped"` yet (`409 SERVER_STATE_ILLEGAL`) -- verified live
    /// against the real API (docs/IMPLEMENTATION_PLAN.md Phase 11's real
    /// finding), not assumed. Every caller of `delete_server` on a worker
    /// VM that might still be running must call this first and wait for
    /// `get_server` to actually report `"stopped"` before deleting --
    /// this call itself only *requests* the stop, which UpCloud carries
    /// out asynchronously, same as `create_server`/`create_firewall_rules`.
    async fn stop_server(&self, server_id: &str) -> Result<Server, ProviderError>;
    async fn delete_server(&self, server_id: &str) -> Result<(), ProviderError>;
    /// Every server that currently exists in `zone` -- not filtered by
    /// title/prefix, same convention as `list_volumes`. Added in Phase 9
    /// specifically so orphan scanning (Phase 8) can find an *untracked*
    /// worker VM, now that real worker VMs exist to leak in the first
    /// place.
    async fn list_servers(&self, zone: &str) -> Result<Vec<Server>, ProviderError>;

    /// Replaces every firewall rule on the server with `rules`. UpCloud's
    /// own rule application is asynchronous *in effect*: this call
    /// returns once the API has accepted the rules, but they take
    /// roughly 1-2 minutes to actually start being enforced (verified
    /// against the real API reference). Phase 9 is what actually builds
    /// the wait/verify step before trusting a worker VM is unreachable;
    /// this method and `list_firewall_rules` below are the primitives it
    /// verifies with -- callers must not treat this call's return as
    /// proof the rules are already enforced.
    async fn create_firewall_rules(
        &self,
        server_id: &str,
        rules: &[FirewallRule],
    ) -> Result<(), ProviderError>;
    async fn list_firewall_rules(
        &self,
        server_id: &str,
    ) -> Result<Vec<FirewallRule>, ProviderError>;

    /// Every price-catalog entry for `zone`, keyed by the provider's own
    /// catalog keys verbatim (e.g. `"server_plan_DEV-1xCPU-1GB-10GB"`,
    /// `"storage_maxiops"`) -- see `PriceEntry`'s own docs for why this
    /// stays a raw passthrough. One call returns the whole zone, so the
    /// daily sync fetches the catalog once rather than once per key.
    async fn get_zone_prices(
        &self,
        zone: &str,
    ) -> Result<HashMap<String, PriceEntry>, ProviderError>;
    /// The provider's whole server-plan catalog (issue #85). UpCloud
    /// documents every plan as available in every zone, with only the
    /// price differing -- so this takes no zone.
    async fn list_plans(&self) -> Result<Vec<PlanInfo>, ProviderError>;
}

#[cfg(test)]
mod tests {
    use super::Server;

    fn server_with_state(state: &str) -> Server {
        Server {
            id: "srv1".to_string(),
            title: "t".to_string(),
            state: state.to_string(),
            public_ipv4: None,
            public_ipv6: None,
            private_ipv4: None,
            boot_disk_id: None,
        }
    }

    #[test]
    fn test_is_started_true_only_for_started() {
        assert!(server_with_state("started").is_started());
        assert!(!server_with_state("stopped").is_started());
        assert!(!server_with_state("maintenance").is_started());
    }

    #[test]
    fn test_is_stopped_true_only_for_stopped() {
        assert!(server_with_state("stopped").is_stopped());
        assert!(!server_with_state("started").is_stopped());
        assert!(!server_with_state("stopping").is_stopped());
    }
}
