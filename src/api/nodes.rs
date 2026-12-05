//! Minimal synthetic core v1 Node list -- `kubectl top nodes` needs a
//! real Node object to correlate against `metrics.k8s.io`'s own
//! `NodeMetrics` by name, not just the metrics themselves (verified
//! hands-on: without this, `kubectl top nodes` calls `GET /api/v1/nodes`,
//! gets a 404, and gives up before even trying the metrics endpoint).
//! See `api::metrics`'s own docs for why reporting one entry per
//! currently-sampled worker VM is the honest mapping here, not a
//! fiction: a worker VM genuinely is a node in the real Kubernetes
//! sense, a machine running exactly one pod, for exactly as long as it
//! and its one job exist.
//!
//! `status.capacity`/`allocatable` are the worker's *real, measured*
//! `nproc`/`free -b` totals (`reconcile::metrics_collector`'s own
//! sample), not derived from the job's `resources.requests` or looked
//! up in `workload`'s server-plan table -- the whole point of "actual
//! metrics, not fake numbers" applies to a node's own capacity just as
//! much as to usage.
//!
//! The rest of a real Node's fields that `kubectl get nodes` prints
//! (issue #159) are just as real: `creationTimestamp` is when the
//! provider created the worker VM (`job_resources`), `status.addresses`
//! its private and public IPv4 addresses, and `status.nodeInfo` what
//! `reconcile::metrics_collector` read from it -- except
//! `kubeletVersion`, which is kube-shim's own version, since kube-shim
//! does the kubelet's job for this node.

use super::metrics::{real_worker_samples, NodeDetails};
use axum::{extract::State, http::StatusCode, Json};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeMetadata {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_timestamp: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeAddress {
    #[serde(rename = "type")]
    pub address_type: String,
    pub address: String,
}

/// Kubernetes' `NodeSystemInfo`, with the fields kube-shim knows. A
/// field it doesn't know is an empty string, as the real type's
/// `json:"..."` tags (no `omitempty`) would serialize it.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeSystemInfo {
    pub kernel_version: String,
    pub os_image: String,
    pub container_runtime_version: String,
    pub kubelet_version: String,
    pub operating_system: String,
    pub architecture: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeResources {
    pub cpu: String,
    pub memory: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeCondition {
    #[serde(rename = "type")]
    pub condition_type: String,
    pub status: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatus {
    /// `allocatable` is the same as `capacity`: there's no
    /// system-reserved overhead to subtract, since nothing but the
    /// one job's own container ever runs on this VM.
    pub capacity: NodeResources,
    pub allocatable: NodeResources,
    pub conditions: Vec<NodeCondition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub addresses: Vec<NodeAddress>,
    pub node_info: NodeSystemInfo,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Node {
    pub api_version: String,
    pub kind: String,
    pub metadata: NodeMetadata,
    pub status: NodeStatus,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeList {
    pub api_version: String,
    pub kind: String,
    pub items: Vec<Node>,
}

/// The worker's addresses, private first, as a real Node lists its
/// `InternalIP` before its `ExternalIP`.
fn addresses_for(node: &NodeDetails) -> Vec<NodeAddress> {
    [
        ("InternalIP", &node.private_ipv4),
        ("ExternalIP", &node.public_ipv4),
    ]
    .into_iter()
    .filter_map(|(address_type, ip)| {
        ip.as_ref().map(|ip| NodeAddress {
            address_type: address_type.to_string(),
            address: ip.clone(),
        })
    })
    .collect()
}

/// `uname -m`'s machine name in the Go `GOARCH` form a Node reports.
fn goarch(machine: &str) -> String {
    match machine {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
    .to_string()
}

fn node_info_for(node: &NodeDetails) -> NodeSystemInfo {
    NodeSystemInfo {
        kernel_version: node.kernel_version.clone().unwrap_or_default(),
        os_image: node.os_image.clone().unwrap_or_default(),
        container_runtime_version: node.container_runtime_version.clone().unwrap_or_default(),
        kubelet_version: concat!("kube-shim/", env!("CARGO_PKG_VERSION")).to_string(),
        operating_system: "linux".to_string(),
        architecture: node.architecture.as_deref().map(goarch).unwrap_or_default(),
    }
}

pub async fn list_nodes(
    State(pool): State<SqlitePool>,
) -> Result<Json<NodeList>, (StatusCode, String)> {
    let samples = real_worker_samples(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let items = samples
        .into_iter()
        .map(|s| {
            let resources = NodeResources {
                cpu: s.node_cpu_count.to_string(),
                memory: format!("{}Ki", s.node_memory_total_bytes / 1024),
            };
            Node {
                api_version: "v1".to_string(),
                kind: "Node".to_string(),
                metadata: NodeMetadata {
                    name: s.vm_name,
                    creation_timestamp: s.node.created_at.map(super::secret::rfc3339),
                },
                status: NodeStatus {
                    allocatable: NodeResources {
                        cpu: resources.cpu.clone(),
                        memory: resources.memory.clone(),
                    },
                    capacity: resources,
                    conditions: vec![NodeCondition {
                        condition_type: "Ready".to_string(),
                        status: "True".to_string(),
                    }],
                    addresses: addresses_for(&s.node),
                    node_info: node_info_for(&s.node),
                },
            }
        })
        .collect();

    Ok(Json(NodeList {
        api_version: "v1".to_string(),
        kind: "NodeList".to_string(),
        items,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{routing::get, Router};
    use tower::ServiceExt;

    async fn insert_job_with_vm(pool: &SqlitePool, id: &str, vm_name: &str) {
        sqlx::query(
            "INSERT INTO jobs (id, name, namespace, spec, status, worker_vm_name, created_at, updated_at, version) \
             VALUES (?, ?, 'default', '{}', 'ContainerRunning', ?, 0, 0, 1)",
        )
        .bind(id)
        .bind(id)
        .bind(vm_name)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn insert_sample(
        pool: &SqlitePool,
        job_id: &str,
        node_memory_total_bytes: i64,
        node_cpu_count: i64,
    ) {
        sqlx::query(
            "INSERT INTO worker_metrics (job_id, cpu_millicores, memory_usage_bytes, \
             node_memory_total_bytes, node_memory_used_bytes, node_cpu_count, node_load1, sampled_at) \
             VALUES (?, 0, 0, ?, 0, ?, 0.0, 0)",
        )
        .bind(job_id)
        .bind(node_memory_total_bytes)
        .bind(node_cpu_count)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_list_nodes_one_per_real_sample_with_real_capacity() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "j1", "kube-shim-worker-a").await;
        insert_sample(&pool, "j1", 2_147_483_648, 2).await; // 2GiB, 2 cores

        let router = Router::new()
            .route("/api/v1/nodes", get(list_nodes))
            .with_state(pool);
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v1/nodes")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let list: NodeList = serde_json::from_slice(&body).unwrap_or_else(|_| {
            panic!("response did not deserialize as NodeList");
        });
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].metadata.name, "kube-shim-worker-a");
        assert_eq!(list.items[0].status.capacity.cpu, "2");
        assert_eq!(list.items[0].status.capacity.memory, "2097152Ki");
        assert_eq!(list.items[0].status.conditions[0].condition_type, "Ready");
        assert_eq!(list.items[0].status.conditions[0].status, "True");
    }

    #[tokio::test]
    async fn test_list_nodes_fills_age_version_and_wide_columns() {
        // Issue #159: `kubectl get nodes` showed AGE <unknown> and an
        // empty VERSION.
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "j1", "kube-shim-worker-a").await;
        insert_sample(&pool, "j1", 2_147_483_648, 2).await;
        crate::job_resources::record_created(
            &pool,
            "j1",
            crate::job_resources::SERVER,
            "srv-1",
            "kube-shim-worker-a",
            1_764_158_400,
        )
        .await
        .unwrap();
        crate::job_resources::set_public_ipv4(&pool, "j1", "203.0.113.7")
            .await
            .unwrap();
        crate::job_resources::set_private_ipv4(&pool, "j1", "10.4.0.1")
            .await
            .unwrap();
        sqlx::query(
            "UPDATE worker_metrics SET os_image = 'Ubuntu 24.04.1 LTS', \
             kernel_version = '6.8.0-48-generic', architecture = 'x86_64', \
             container_runtime_version = 'podman://4.9.3' WHERE job_id = 'j1'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let Json(list) = list_nodes(State(pool)).await.unwrap();
        let node = serde_json::to_value(&list.items[0]).unwrap();
        assert_eq!(
            node["metadata"]["creationTimestamp"],
            "2025-11-26T12:00:00Z"
        );
        assert_eq!(
            node["status"]["addresses"],
            serde_json::json!([
                {"type": "InternalIP", "address": "10.4.0.1"},
                {"type": "ExternalIP", "address": "203.0.113.7"},
            ])
        );
        let info = &node["status"]["nodeInfo"];
        assert_eq!(info["architecture"], "amd64");
        assert_eq!(info["operatingSystem"], "linux");

        let mut list_json = serde_json::to_value(&list).unwrap();
        list_json["kind"] = "NodeList".into();
        let now = chrono::DateTime::from_timestamp(1_764_158_400 + 3 * 86_400, 0).unwrap();
        let table =
            crate::table::to_table(&list_json, "v1", crate::table::IncludeObject::None, now)
                .unwrap();
        let cells = &table["rows"][0]["cells"];
        assert_eq!(
            cells,
            &serde_json::json!([
                "kube-shim-worker-a",
                "Ready",
                "<none>",
                "3d",
                concat!("kube-shim/", env!("CARGO_PKG_VERSION")),
                "10.4.0.1",
                "203.0.113.7",
                "Ubuntu 24.04.1 LTS",
                "6.8.0-48-generic",
                "podman://4.9.3",
            ])
        );
    }

    #[tokio::test]
    async fn test_list_nodes_empty_when_no_samples_yet() {
        let pool = crate::db::init_pool(":memory:").await.unwrap();
        insert_job_with_vm(&pool, "j1", "kube-shim-worker-a").await;
        // No insert_sample call -- the job exists and has a worker VM,
        // but no real measurement has arrived yet.

        let router = Router::new()
            .route("/api/v1/nodes", get(list_nodes))
            .with_state(pool);
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v1/nodes")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let list: NodeList = serde_json::from_slice(&body).unwrap();
        assert!(list.items.is_empty());
    }
}
