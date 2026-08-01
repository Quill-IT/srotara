//! Rust smart-client topology discovery and direct partition routing.

use std::sync::Arc;
use std::time::Duration;

use srotara_api::v1 as api;
use srotara_cluster::{ClusterError, Key, Node, PartitionOwner, Topology};
use thiserror::Error;
use tokio::sync::RwLock;
use tonic::transport::Endpoint;
use uuid::Uuid;

/// Bounded seed discovery and topology refresh policy.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Seed gRPC URIs tried in order until a valid snapshot is received.
    pub seeds: Vec<String>,
    /// Optional expected cluster identity, preventing cross-cluster seed mistakes.
    pub expected_cluster_id: Option<Uuid>,
    /// Connect and RPC timeout per seed.
    pub timeout: Duration,
}

/// Smart-client discovery or routing failure.
#[derive(Debug, Error)]
pub enum ClientError {
    /// No seed URI was configured.
    #[error("at least one seed address is required")]
    NoSeeds,
    /// Every seed failed or returned invalid topology.
    #[error("no seed returned an acceptable topology")]
    DiscoveryFailed,
    /// A topology snapshot was malformed.
    #[error(transparent)]
    Topology(#[from] ClusterError),
    /// A seed returned an invalid UUID or incomplete wire snapshot.
    #[error("invalid topology response")]
    InvalidResponse,
    /// A refresh attempted to regress the cached topology epoch.
    #[error("topology epoch regression")]
    EpochRegression,
}

/// Thread-safe smart routing state. Data requests can clone the cached `Arc` without network I/O.
#[derive(Clone, Debug)]
pub struct SmartClient {
    config: ClientConfig,
    topology: Arc<RwLock<Arc<Topology>>>,
}

impl SmartClient {
    /// Discovers and validates a complete topology from configured seeds.
    pub async fn discover(config: ClientConfig) -> Result<Self, ClientError> {
        if config.seeds.is_empty() {
            return Err(ClientError::NoSeeds);
        }
        let topology = discover_snapshot(&config).await?;
        Ok(Self {
            config,
            topology: Arc::new(RwLock::new(Arc::new(topology))),
        })
    }

    /// Returns the current immutable snapshot.
    pub async fn topology(&self) -> Arc<Topology> {
        Arc::clone(&*self.topology.read().await)
    }

    /// Resolves the public primary-owner endpoint for a typed key without a network round trip.
    pub async fn route(&self, key: Key<'_>) -> Result<Node, ClientError> {
        let topology = self.topology.read().await;
        let partition_id = topology.partition_for_key(key)?;
        Ok(topology.owner(partition_id)?.clone())
    }

    /// Refreshes from seeds and publishes only a same-cluster, non-regressing snapshot.
    pub async fn refresh(&self) -> Result<Arc<Topology>, ClientError> {
        let candidate = discover_snapshot(&self.config).await?;
        let mut current = self.topology.write().await;
        if candidate.cluster_id != current.cluster_id {
            return Err(ClientError::InvalidResponse);
        }
        if candidate.epoch < current.epoch {
            return Err(ClientError::EpochRegression);
        }
        if candidate.epoch > current.epoch {
            *current = Arc::new(candidate);
        }
        Ok(Arc::clone(&*current))
    }
}

async fn discover_snapshot(config: &ClientConfig) -> Result<Topology, ClientError> {
    for seed in &config.seeds {
        let endpoint = match Endpoint::from_shared(seed.clone()) {
            Ok(endpoint) => endpoint
                .connect_timeout(config.timeout)
                .timeout(config.timeout),
            Err(_) => continue,
        };
        let channel = match endpoint.connect().await {
            Ok(channel) => channel,
            Err(_) => continue,
        };
        let mut client = api::topology_service_client::TopologyServiceClient::new(channel);
        let request = api::GetTopologyRequest {
            expected_cluster_id: config
                .expected_cluster_id
                .map(|cluster_id| cluster_id.to_string())
                .unwrap_or_default(),
        };
        let snapshot = match client.get_topology(request).await {
            Ok(response) => response.into_inner(),
            Err(_) => continue,
        };
        let topology = topology_from_api(snapshot)?;
        if config
            .expected_cluster_id
            .is_some_and(|expected| topology.cluster_id != expected)
        {
            continue;
        }
        topology.validate()?;
        return Ok(topology);
    }
    Err(ClientError::DiscoveryFailed)
}

/// Converts the public Protobuf snapshot into the validated routing model.
pub fn topology_from_api(snapshot: api::TopologySnapshot) -> Result<Topology, ClientError> {
    let cluster_id =
        Uuid::parse_str(&snapshot.cluster_id).map_err(|_| ClientError::InvalidResponse)?;
    let topology = Topology {
        cluster_id,
        epoch: snapshot.epoch,
        hash_algorithm: snapshot.hash_algorithm,
        partition_count: snapshot.partition_count,
        nodes: snapshot
            .nodes
            .into_iter()
            .map(|node| Node {
                id: node.node_id,
                client_endpoint: node.client_endpoint,
                internode_endpoint: node.internode_endpoint,
            })
            .collect(),
        owners: snapshot
            .owners
            .into_iter()
            .map(|owner| PartitionOwner {
                partition_id: owner.partition_id,
                node_id: owner.primary_node_id,
            })
            .collect(),
    };
    topology.validate()?;
    Ok(topology)
}

#[cfg(test)]
mod tests {
    use super::*;
    use srotara_cluster::HASH_ALGORITHM;

    #[test]
    fn rejects_incomplete_wire_snapshot() {
        let result = topology_from_api(api::TopologySnapshot {
            cluster_id: Uuid::from_u128(1).to_string(),
            epoch: 1,
            hash_algorithm: HASH_ALGORITHM.to_owned(),
            partition_count: 2,
            nodes: vec![api::ClusterNode {
                node_id: "n1".to_owned(),
                client_endpoint: "http://127.0.0.1:1".to_owned(),
                internode_endpoint: "http://127.0.0.1:2".to_owned(),
            }],
            owners: vec![api::PartitionOwnership {
                partition_id: 0,
                primary_node_id: "n1".to_owned(),
            }],
            request_id: String::new(),
        });
        assert!(matches!(
            result,
            Err(ClientError::Topology(ClusterError::InvalidOwnership))
        ));
    }
}
