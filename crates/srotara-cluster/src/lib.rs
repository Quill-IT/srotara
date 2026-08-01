//! Deterministic partition routing and bounded distributed-query reduction.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use thiserror::Error;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;

/// Stable hashing contract used by topology snapshots and clients.
pub const HASH_ALGORITHM: &str = "xxh3-64-v1";
/// Maximum number of virtual partitions accepted from a topology source.
pub const MAX_PARTITIONS: u32 = 65_536;
/// Current signed cursor envelope version.
const CURSOR_VERSION: u8 = 1;

/// One routable cluster member.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    /// Stable identity, independent of its address.
    pub id: String,
    /// Public/smart-client gRPC URI.
    pub client_endpoint: String,
    /// Private node-to-node gRPC URI.
    pub internode_endpoint: String,
}

/// Immutable, complete ownership snapshot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Topology {
    /// Stable cluster identity.
    pub cluster_id: Uuid,
    /// Monotonically increasing ownership epoch.
    pub epoch: u64,
    /// Hash contract identifier.
    pub hash_algorithm: String,
    /// Number of virtual partitions in the routing ring.
    pub partition_count: u32,
    /// Known members.
    pub nodes: Vec<Node>,
    /// Primary owner by virtual partition.
    pub owners: Vec<PartitionOwner>,
}

/// Primary ownership for one virtual partition.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionOwner {
    /// Virtual partition number.
    pub partition_id: u32,
    /// Primary node identity.
    pub node_id: String,
}

/// A canonical key accepted by the routing contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Key<'a> {
    /// UTF-8 string key.
    String(&'a str),
    /// Signed 64-bit key.
    Int64(i64),
    /// Arbitrary byte key.
    Bytes(&'a [u8]),
}

/// One result row emitted by a partition-local query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartitionRow<T> {
    /// Source partition.
    pub partition_id: u32,
    /// Partition-local stable document identity.
    pub document_id: u64,
    /// Result payload.
    pub value: T,
}

/// Result of a bounded global reduction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReducedPage<T> {
    /// Globally ordered, identity-deduplicated rows.
    pub rows: Vec<PartitionRow<T>>,
    /// Opaque continuation position, when another row exists.
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct CursorPayload {
    version: u8,
    cluster_id: Uuid,
    topology_epoch: u64,
    partition_id: u32,
    document_id: u64,
}

/// Validated distributed cursor position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPosition {
    /// Epoch against which the cursor was issued.
    pub topology_epoch: u64,
    /// Last returned partition.
    pub partition_id: u32,
    /// Last returned document identity.
    pub document_id: u64,
}

/// Cluster contract violation.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum ClusterError {
    /// Epoch zero cannot identify an ownership snapshot.
    #[error("topology epoch must be nonzero")]
    ZeroEpoch,
    /// Partition count is outside the supported range.
    #[error("partition count must be between 1 and {MAX_PARTITIONS}")]
    InvalidPartitionCount,
    /// The topology advertises a different hashing contract.
    #[error("unsupported hash algorithm")]
    UnsupportedHashAlgorithm,
    /// A node identity, endpoint, or ownership entry is malformed.
    #[error("malformed topology")]
    MalformedTopology,
    /// Ownership is incomplete or duplicated.
    #[error("topology must assign exactly one primary owner to every partition")]
    InvalidOwnership,
    /// The requested node or partition has no owner.
    #[error("topology route does not exist")]
    RouteNotFound,
    /// Cursor bytes, signature, identity, or epoch are invalid.
    #[error("distributed cursor is invalid")]
    InvalidCursor,
    /// Limit must be positive and allocation-safe.
    #[error("distributed result limit is invalid")]
    InvalidLimit,
}

impl Topology {
    /// Validates identity, endpoints, hashing, and exact ownership coverage.
    pub fn validate(&self) -> Result<(), ClusterError> {
        if self.epoch == 0 {
            return Err(ClusterError::ZeroEpoch);
        }
        if self.partition_count == 0 || self.partition_count > MAX_PARTITIONS {
            return Err(ClusterError::InvalidPartitionCount);
        }
        if self.hash_algorithm != HASH_ALGORITHM {
            return Err(ClusterError::UnsupportedHashAlgorithm);
        }
        if self.nodes.is_empty() {
            return Err(ClusterError::MalformedTopology);
        }
        let mut node_ids = BTreeSet::new();
        for node in &self.nodes {
            if !valid_node_id(&node.id)
                || !valid_endpoint(&node.client_endpoint)
                || !valid_endpoint(&node.internode_endpoint)
                || !node_ids.insert(node.id.as_str())
            {
                return Err(ClusterError::MalformedTopology);
            }
        }
        if self.owners.len() != self.partition_count as usize {
            return Err(ClusterError::InvalidOwnership);
        }
        let mut partitions = BTreeSet::new();
        for owner in &self.owners {
            if owner.partition_id >= self.partition_count
                || !node_ids.contains(owner.node_id.as_str())
                || !partitions.insert(owner.partition_id)
            {
                return Err(ClusterError::InvalidOwnership);
            }
        }
        Ok(())
    }

    /// Resolves the primary owner of a virtual partition.
    pub fn owner(&self, partition_id: u32) -> Result<&Node, ClusterError> {
        let owner = self
            .owners
            .iter()
            .find(|owner| owner.partition_id == partition_id)
            .ok_or(ClusterError::RouteNotFound)?;
        self.nodes
            .iter()
            .find(|node| node.id == owner.node_id)
            .ok_or(ClusterError::RouteNotFound)
    }

    /// Returns the virtual partition for one primary key.
    pub fn partition_for_key(&self, key: Key<'_>) -> Result<u32, ClusterError> {
        self.validate()?;
        Ok(partition_for_key(key, self.partition_count))
    }

    /// Returns all partitions owned by a node in ascending order.
    pub fn partitions_for_node(&self, node_id: &str) -> Vec<u32> {
        let mut partitions: Vec<_> = self
            .owners
            .iter()
            .filter(|owner| owner.node_id == node_id)
            .map(|owner| owner.partition_id)
            .collect();
        partitions.sort_unstable();
        partitions
    }
}

/// Hashes a typed key without cross-type collisions and maps it to a virtual partition.
#[must_use]
pub fn partition_for_key(key: Key<'_>, partition_count: u32) -> u32 {
    debug_assert!(partition_count > 0);
    let hash = match key {
        Key::String(value) => hash_tagged(1, value.as_bytes()),
        Key::Int64(value) => hash_tagged(2, &value.to_le_bytes()),
        Key::Bytes(value) => hash_tagged(3, value),
    };
    // Jump-free modulo is intentional: the partition count belongs to the immutable cluster
    // identity contract and cannot change in-place.
    (hash % u64::from(partition_count)) as u32
}

fn hash_tagged(tag: u8, value: &[u8]) -> u64 {
    let mut bytes = Vec::with_capacity(value.len() + 1);
    bytes.push(tag);
    bytes.extend_from_slice(value);
    xxh3_64(&bytes)
}

/// Reduces partition-sorted pages into `(partition_id, document_id)` order with bounded output.
///
/// Input may arrive in any partition order. Each partition page must itself be strictly ordered;
/// duplicates are removed by logical identity. At most `limit + 1` rows are retained.
pub fn reduce_page<T>(
    cluster_id: Uuid,
    topology_epoch: u64,
    pages: impl IntoIterator<Item = Vec<PartitionRow<T>>>,
    limit: usize,
    after: Option<CursorPosition>,
    cursor_key: &[u8],
) -> Result<ReducedPage<T>, ClusterError> {
    if limit == 0 || limit == usize::MAX {
        return Err(ClusterError::InvalidLimit);
    }
    let mut by_identity = BTreeMap::new();
    let maximum = limit.checked_add(1).ok_or(ClusterError::InvalidLimit)?;
    for page in pages {
        let mut previous = None;
        for row in page {
            if previous.is_some_and(|document_id| document_id >= row.document_id) {
                return Err(ClusterError::MalformedTopology);
            }
            previous = Some(row.document_id);
            let identity = (row.partition_id, row.document_id);
            if after
                .is_some_and(|position| identity <= (position.partition_id, position.document_id))
            {
                continue;
            }
            by_identity.entry(identity).or_insert(row);
            if by_identity.len() > maximum {
                let last = by_identity
                    .last_key_value()
                    .map(|(identity, _)| *identity)
                    .ok_or(ClusterError::InvalidLimit)?;
                by_identity.remove(&last);
            }
        }
    }
    let has_more = by_identity.len() > limit;
    if has_more {
        by_identity.pop_last();
    }
    let rows: Vec<_> = by_identity.into_values().collect();
    let next_cursor = if has_more {
        rows.last()
            .map(|row| {
                encode_cursor(
                    cluster_id,
                    CursorPosition {
                        topology_epoch,
                        partition_id: row.partition_id,
                        document_id: row.document_id,
                    },
                    cursor_key,
                )
            })
            .transpose()?
    } else {
        None
    };
    Ok(ReducedPage { rows, next_cursor })
}

/// Encodes a tamper-evident cursor. The key is process configuration, never cursor content.
pub fn encode_cursor(
    cluster_id: Uuid,
    position: CursorPosition,
    cursor_key: &[u8],
) -> Result<String, ClusterError> {
    if cursor_key.is_empty() {
        return Err(ClusterError::InvalidCursor);
    }
    let payload = serde_json::to_vec(&CursorPayload {
        version: CURSOR_VERSION,
        cluster_id,
        topology_epoch: position.topology_epoch,
        partition_id: position.partition_id,
        document_id: position.document_id,
    })
    .map_err(|_| ClusterError::InvalidCursor)?;
    let signature = cursor_signature(cursor_key, &payload)?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(payload),
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

/// Decodes and authenticates a cursor against the expected cluster and exact epoch.
pub fn decode_cursor(
    encoded: &str,
    expected_cluster_id: Uuid,
    expected_epoch: u64,
    cursor_key: &[u8],
) -> Result<CursorPosition, ClusterError> {
    let (payload, signature) = encoded.split_once('.').ok_or(ClusterError::InvalidCursor)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| ClusterError::InvalidCursor)?;
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| ClusterError::InvalidCursor)?;
    let mut verifier =
        Hmac::<Sha256>::new_from_slice(cursor_key).map_err(|_| ClusterError::InvalidCursor)?;
    verifier.update(b"srotara-distributed-cursor-v1\0");
    verifier.update(&payload);
    if verifier.verify_slice(&signature).is_err() {
        return Err(ClusterError::InvalidCursor);
    }
    let cursor: CursorPayload =
        serde_json::from_slice(&payload).map_err(|_| ClusterError::InvalidCursor)?;
    if cursor.version != CURSOR_VERSION
        || cursor.cluster_id != expected_cluster_id
        || cursor.topology_epoch != expected_epoch
    {
        return Err(ClusterError::InvalidCursor);
    }
    Ok(CursorPosition {
        topology_epoch: cursor.topology_epoch,
        partition_id: cursor.partition_id,
        document_id: cursor.document_id,
    })
}

fn cursor_signature(key: &[u8], payload: &[u8]) -> Result<[u8; 32], ClusterError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| ClusterError::InvalidCursor)?;
    mac.update(b"srotara-distributed-cursor-v1\0");
    mac.update(payload);
    Ok(mac.finalize().into_bytes().into())
}

fn valid_node_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn valid_endpoint(value: &str) -> bool {
    (value.starts_with("http://") || value.starts_with("https://"))
        && value.len() <= 2_048
        && !value.bytes().any(|byte| byte.is_ascii_whitespace())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn topology() -> Topology {
        Topology {
            cluster_id: Uuid::from_u128(1),
            epoch: 7,
            hash_algorithm: HASH_ALGORITHM.to_owned(),
            partition_count: 4,
            nodes: vec![
                Node {
                    id: "n1".to_owned(),
                    client_endpoint: "http://127.0.0.1:1".to_owned(),
                    internode_endpoint: "http://127.0.0.1:2".to_owned(),
                },
                Node {
                    id: "n2".to_owned(),
                    client_endpoint: "http://127.0.0.1:3".to_owned(),
                    internode_endpoint: "http://127.0.0.1:4".to_owned(),
                },
            ],
            owners: (0..4)
                .map(|partition_id| PartitionOwner {
                    partition_id,
                    node_id: if partition_id % 2 == 0 { "n1" } else { "n2" }.to_owned(),
                })
                .collect(),
        }
    }

    #[test]
    fn validates_complete_topology_and_routes() -> Result<(), ClusterError> {
        let topology = topology();
        topology.validate()?;
        assert_eq!(topology.partitions_for_node("n1"), vec![0, 2]);
        assert_eq!(topology.owner(3)?.id, "n2");
        Ok(())
    }

    #[test]
    fn rejects_duplicate_partition_ownership() {
        let mut topology = topology();
        topology.owners[3].partition_id = 2;
        assert_eq!(topology.validate(), Err(ClusterError::InvalidOwnership));
    }

    #[test]
    fn reducer_orders_deduplicates_and_pages() -> Result<(), ClusterError> {
        let page = reduce_page(
            Uuid::from_u128(1),
            7,
            vec![
                vec![
                    PartitionRow {
                        partition_id: 2,
                        document_id: 1,
                        value: "c",
                    },
                    PartitionRow {
                        partition_id: 2,
                        document_id: 2,
                        value: "d",
                    },
                ],
                vec![
                    PartitionRow {
                        partition_id: 0,
                        document_id: 1,
                        value: "a",
                    },
                    PartitionRow {
                        partition_id: 0,
                        document_id: 2,
                        value: "b",
                    },
                ],
            ],
            3,
            None,
            b"test-key",
        )?;
        assert_eq!(
            page.rows.iter().map(|row| row.value).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        let cursor = page.next_cursor.ok_or(ClusterError::InvalidCursor)?;
        assert_eq!(
            decode_cursor(&cursor, Uuid::from_u128(1), 7, b"test-key")?,
            CursorPosition {
                topology_epoch: 7,
                partition_id: 2,
                document_id: 1
            }
        );
        Ok(())
    }

    #[test]
    fn cursor_rejects_tampering_and_epoch_change() -> Result<(), ClusterError> {
        let cursor = encode_cursor(
            Uuid::from_u128(1),
            CursorPosition {
                topology_epoch: 7,
                partition_id: 2,
                document_id: 9,
            },
            b"test-key",
        )?;
        assert_eq!(
            decode_cursor(&format!("{cursor}x"), Uuid::from_u128(1), 7, b"test-key"),
            Err(ClusterError::InvalidCursor)
        );
        assert_eq!(
            decode_cursor(&cursor, Uuid::from_u128(1), 8, b"test-key"),
            Err(ClusterError::InvalidCursor)
        );
        Ok(())
    }

    proptest! {
        #[test]
        fn hashing_is_stable_and_bounded(value in prop::collection::vec(any::<u8>(), 0..1024), count in 1_u32..=MAX_PARTITIONS) {
            let first = partition_for_key(Key::Bytes(&value), count);
            let second = partition_for_key(Key::Bytes(&value), count);
            prop_assert_eq!(first, second);
            prop_assert!(first < count);
        }
    }
}
