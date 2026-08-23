//! Single-server document engine over mmap-native records, recovery logs, and primary deltas.

mod manifest;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD};
use chrono::{DateTime, Duration, NaiveDate, SecondsFormat, Utc};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};
use srotara_catalog::{
    Cardinality, Catalog, CatalogError, CollectionDescriptor, DocumentOverride, IndexType,
    NormalizedField, ValueType,
};
use srotara_functions::FunctionError;
use srotara_index::{
    DocumentTable, DocumentTableBuilder, DocumentTableEntry, EqualityBuilder, EqualityError,
    EqualityIndex, EqualityPostingCursor, EqualityTerm, ImmutablePrimaryBuilder,
    MutableDocumentDelta, MutableDocumentPostingCursor, MutableEqualityDelta,
    MutableEqualityPostingCursor, MutablePrimaryDelta, MutableRangeDelta,
    MutableRangePostingCursor, PrimaryEntry, PrimaryError, PrimaryIndex, PrimaryRecordRef,
    RangeBound, RangeBuilder, RangeEntry, RangeError, RangeIndex, RangePostingCursor, RangeTerm,
};
use srotara_query::{
    ComparisonOperator, Expression, MAX_QUERY_LIMIT, QueryBound, QueryModelError, QueryValue,
};
use srotara_storage::{
    MutationFrame, MutationOperation, RecordCardinality, RecordError, RecordField, RecordMetadata,
    RecordSegment, RecordSegmentBuilder, RecordSegmentError, RecordValue, RecordValueType,
    RecordView, RecoveryError, RecoveryLog, StorageError, encode_record, parse_record,
};
use thiserror::Error;
use uuid::Uuid;

use crate::manifest::{
    ManifestGeneration, StorageManifest, core_bundle_digest, secondary_bundle_digest,
};

/// Initial maximum canonical key bytes.
pub const MAX_PRIMARY_KEY_BYTES: usize = 4 * 1024;
/// Initial maximum scalar string/bytes bytes.
pub const MAX_SCALAR_BYTES: usize = 1024 * 1024;
/// Initial maximum array element count.
pub const MAX_ARRAY_ELEMENTS: usize = 4_096;
/// Initial maximum canonical document bytes.
pub const MAX_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;
/// Initial maximum batch item count.
pub const MAX_BATCH_ITEMS: usize = 1_024;
/// Initial maximum aggregate batch bytes.
pub const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Maximum unique candidates admitted by one equality query.
pub const MAX_QUERY_CANDIDATES: usize = 10_000_000;
const RECORD_CHECKSUM_PAYLOAD_OFFSET: u64 = 84;

/// Mapped mutable-generation configuration.
#[derive(Clone, Copy, Debug)]
pub struct EngineConfig {
    /// Preallocated recovery-log generation bytes.
    pub recovery_log_bytes: usize,
    /// Preallocated mutable-primary generation bytes.
    pub primary_delta_bytes: usize,
    /// Immutable generation count that requests policy compaction.
    pub compaction_generation_trigger: usize,
    /// Maximum active immutable bytes admitted by one compaction.
    pub compaction_max_input_bytes: u64,
    /// Combined heap admission budget for secondary-index compaction builders.
    pub compaction_memory_budget_bytes: usize,
    /// Approximate sequential compaction bandwidth; zero disables throttling.
    pub compaction_io_bytes_per_second: u64,
    /// Documents processed between cooperative scheduler yields.
    pub compaction_cpu_yield_documents: usize,
    /// Free bytes kept ahead of ordinary writes and maintenance.
    pub minimum_free_disk_bytes: u64,
    /// Additional emergency reserve never consumed by normal writes.
    pub emergency_reserve_bytes: u64,
    /// One out of every N read operations is attributed; zero disables sampling.
    pub performance_sample_rate: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            recovery_log_bytes: 256 * 1024 * 1024,
            primary_delta_bytes: 256 * 1024 * 1024,
            compaction_generation_trigger: 8,
            compaction_max_input_bytes: 16 * 1024 * 1024 * 1024,
            compaction_memory_budget_bytes: 256 * 1024 * 1024,
            compaction_io_bytes_per_second: 0,
            compaction_cpu_yield_documents: 4_096,
            minimum_free_disk_bytes: 1024 * 1024 * 1024,
            emergency_reserve_bytes: 256 * 1024 * 1024,
            performance_sample_rate: 1_024,
        }
    }
}

/// Typed primary key accepted by the engine boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PrimaryKey {
    /// UTF-8 key.
    String(String),
    /// Signed integer key.
    Int64(i64),
    /// Byte key.
    Bytes(Vec<u8>),
}

/// Optional document expiration override.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpirationInput {
    /// Apply collection default.
    Default,
    /// Relative seconds.
    TtlSeconds(u64),
    /// Absolute UTC microseconds.
    ExpireAtUtcMicros(i64),
}

/// Public document metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DocumentMetadata {
    /// Stable collection-local document ID.
    pub document_id: u64,
    /// Key version.
    pub document_version: u64,
    /// Collection commit sequence.
    pub commit_sequence: u64,
    /// Absolute expiration, if any.
    pub effective_expiration_utc_micros: Option<i64>,
    /// Visible sequence at response time.
    pub visible_sequence: u64,
    /// Durable sequence at response time.
    pub durable_sequence: u64,
    /// Whether this put replaced an existing key version.
    pub replaced: bool,
}

/// One logical field value at the engine/transport boundary.
#[derive(Clone, Debug, PartialEq)]
pub enum DocumentValue {
    /// Whole scalar or array is null.
    Null,
    /// UTF-8 string.
    String(String),
    /// Signed integer.
    Int64(i64),
    /// IEEE-754 binary64.
    Float64(f64),
    /// Canonical fixed-scale decimal text.
    Decimal(String),
    /// Canonical ISO-8601 date text.
    Date(String),
    /// Canonical RFC-3339 UTC timestamp text.
    Timestamp(String),
    /// Boolean.
    Boolean(bool),
    /// Opaque bytes.
    Bytes(Vec<u8>),
    /// UTF-8 string array.
    StringArray(Vec<String>),
    /// Signed integer array.
    Int64Array(Vec<i64>),
    /// IEEE-754 binary64 array.
    Float64Array(Vec<f64>),
    /// Canonical fixed-scale decimal text array.
    DecimalArray(Vec<String>),
    /// Canonical ISO-8601 date text array.
    DateArray(Vec<String>),
    /// Canonical RFC-3339 UTC timestamp text array.
    TimestampArray(Vec<String>),
    /// Boolean array.
    BooleanArray(Vec<bool>),
    /// Opaque byte array.
    BytesArray(Vec<Vec<u8>>),
}

/// One projected field in schema order.
#[derive(Clone, Debug, PartialEq)]
pub struct DocumentField {
    /// Declared schema name.
    pub name: String,
    /// Logical value preserving the declared type and cardinality.
    pub value: DocumentValue,
}

/// Public document and metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct Document {
    /// Collection name.
    pub collection: String,
    /// Projected logical values in schema order.
    pub fields: Vec<DocumentField>,
    /// Metadata.
    pub metadata: DocumentMetadata,
}

impl Document {
    /// Serializes the logical values for the backward-compatible JSON adapter.
    pub fn to_json(&self) -> Result<Vec<u8>, EngineError> {
        let object = self
            .fields
            .iter()
            .map(|field| Ok((field.name.clone(), document_json_value(&field.value)?)))
            .collect::<Result<Map<String, Value>, EngineError>>()?;
        serde_json::to_vec(&Value::Object(object)).map_err(|_| EngineError::Schema("JSON response"))
    }
}

/// Stable query execution counters.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct QueryExplain {
    /// Unique candidate identities produced by boolean posting operations.
    pub candidate_documents: u64,
    /// Candidate records checked against current primary visibility and predicate values.
    pub validated_documents: u64,
    /// Visible documents returned after the limit.
    pub returned_documents: u64,
    /// Immutable dictionary/posting probes.
    pub immutable_posting_lookups: u64,
    /// Active recovery records examined as the mutable secondary delta.
    pub mutable_records_scanned: u64,
    /// Mapped immutable equality bytes consulted by this collection.
    pub mapped_index_bytes: u64,
    /// Human-readable deterministic plan summary.
    pub plan: String,
    /// Visible, built-in-matching candidates presented to the pinned custom predicate.
    pub custom_predicate_candidates: u64,
    /// Candidates accepted by the custom predicate.
    pub custom_predicate_matches: u64,
    /// Query validation and typed-expression compilation time.
    pub planning_ns: u64,
    /// Query fingerprint and cursor validation time.
    pub cursor_ns: u64,
    /// Posting/range lookup and boolean candidate combination time.
    pub candidate_generation_ns: u64,
    /// Current-primary/document-table resolution time.
    pub document_resolution_ns: u64,
    /// Mapped record parsing and reference-validation time.
    pub record_loading_ns: u64,
    /// Residual predicate evaluation time.
    pub predicate_ns: u64,
    /// Projection and JSON response serialization time.
    pub serialization_ns: u64,
    /// Mutable plus immutable primary structures probed for candidates.
    pub primary_generation_probes: u64,
    /// Collection-state read-lock acquisition wait time.
    pub state_lock_wait_ns: u64,
    /// Collection-state read-lock hold time through response construction.
    pub state_lock_hold_ns: u64,
    /// Directory lookup and logical value decode time for returned fields.
    pub field_decode_ns: u64,
    /// Canonical record bytes read from mutable or immutable mappings.
    pub record_bytes_read: u64,
    /// Record payload bytes covered by repeated CRC32C validation.
    pub bytes_checksummed: u64,
    /// Fields decoded during record validation, predicate, and projection work.
    pub fields_decoded: u64,
}

/// Transport-independent custom predicate invoked against a validated mapped record view.
pub trait RowPredicate: Send + Sync {
    /// Stable fingerprint binding pagination to the exact function version and arguments.
    fn fingerprint(&self) -> [u8; 32];
    /// Maximum rows this predicate policy permits in one query.
    fn maximum_candidates(&self) -> usize;
    /// Evaluates only fields selected by the implementation from the validated record.
    fn evaluate(&self, record: RecordView<'_>) -> Result<bool, FunctionError>;
}

/// Process-lifetime sampled attribution counters for read hot paths.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EnginePerformanceSnapshot {
    /// Configured one-in-N sampling rate; zero means disabled.
    pub sample_rate: u64,
    /// Sampled primary-key operations, including misses and failures.
    pub sampled_key_reads: u64,
    /// Sampled query operations, including failures after validation.
    pub sampled_queries: u64,
    /// Cumulative collection catalog/cache lookup nanoseconds.
    pub collection_lookup_ns: u64,
    /// Cumulative canonical primary-key encoding nanoseconds.
    pub key_encoding_ns: u64,
    /// Cumulative mutable/immutable primary lookup nanoseconds.
    pub primary_lookup_ns: u64,
    /// Cumulative mutable plus immutable primary structures probed.
    pub primary_generation_probes: u64,
    /// Cumulative mapped record metadata/reference-validation nanoseconds.
    pub record_validation_ns: u64,
    /// Cumulative mapped record loading nanoseconds.
    pub record_loading_ns: u64,
    /// Cumulative query compilation nanoseconds.
    pub query_planning_ns: u64,
    /// Cumulative fingerprint/cursor validation nanoseconds.
    pub query_cursor_ns: u64,
    /// Cumulative candidate-generation nanoseconds.
    pub candidate_generation_ns: u64,
    /// Cumulative candidate primary/document-table resolution nanoseconds.
    pub document_resolution_ns: u64,
    /// Cumulative residual-predicate nanoseconds.
    pub predicate_ns: u64,
    /// Cumulative projection decode and logical-value materialization nanoseconds.
    pub serialization_ns: u64,
    /// Cumulative collection-state read-lock acquisition wait nanoseconds.
    pub state_lock_wait_ns: u64,
    /// Cumulative collection-state read-lock hold nanoseconds.
    pub state_lock_hold_ns: u64,
    /// Cumulative field directory lookup and value decode nanoseconds.
    pub field_decode_ns: u64,
    /// Cumulative canonical record bytes read.
    pub record_bytes_read: u64,
    /// Cumulative record payload bytes checksummed.
    pub bytes_checksummed: u64,
    /// Cumulative fields decoded.
    pub fields_decoded: u64,
}

/// Query result ordered by stable collection-local document ID.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    /// Stored documents.
    pub documents: Vec<Document>,
    /// Execution counters.
    pub explain: QueryExplain,
    /// Best-effort continuation cursor bound to collection, schema, and query.
    pub next_cursor: Option<String>,
}

/// Per-collection storage status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionStorageStatus {
    /// Visible commit sequence.
    pub visible_sequence: u64,
    /// Flushed/durable sequence.
    pub durable_sequence: u64,
    /// Current mapped mutable generation.
    pub generation: u64,
    /// Distinct primary keys including tombstones.
    pub primary_entries: u64,
    /// Live current documents.
    pub live_documents: u64,
    /// Mapped recovery and primary bytes.
    pub mapped_bytes: u64,
    /// Degraded write reason.
    pub degraded_reason: Option<String>,
    /// Expired records physically tombstoned by bounded cleanup.
    pub expired_documents_cleaned: u64,
    /// Immutable generation bundles selected by the active storage manifest.
    pub sealed_generations: u64,
    /// Successful full-generation compactions.
    pub compactions_completed: u64,
    /// Logical bytes removed from the active generation set.
    pub compaction_bytes_reclaimed: u64,
    /// Obsolete immutable files awaiting a later deletion retry.
    pub pending_reclamation_files: u64,
    /// Whether immutable secondary indexes are isolated pending rebuild.
    pub secondary_quarantined: bool,
    /// Whether writes are refused to preserve configured disk headroom.
    pub disk_pressure_read_only: bool,
}

/// Result of one administrative or policy-triggered compaction.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CompactionReport {
    /// Number of immutable input generation bundles.
    pub input_generations: u64,
    /// Number of immutable output generation bundles.
    pub output_generations: u64,
    /// Current live documents copied to the output.
    pub live_documents: u64,
    /// Mapped bytes in the input generation set.
    pub input_bytes: u64,
    /// Mapped bytes in the replacement generation set.
    pub output_bytes: u64,
    /// Logical bytes no longer referenced by the active manifest.
    pub bytes_reclaimed: u64,
    /// Newly published storage-manifest generation.
    pub manifest_generation: u64,
}

/// Document engine error.
#[derive(Debug, Error)]
pub enum EngineError {
    /// Collection is absent.
    #[error("collection not found")]
    CollectionNotFound,
    /// Key is absent, deleted, or expired.
    #[error("document not found")]
    DocumentNotFound,
    /// JSON shape or schema validation failed.
    #[error("document schema violation: {0}")]
    Schema(&'static str),
    /// Value does not match the declared field type.
    #[error("document type mismatch for field {0}")]
    TypeMismatch(String),
    /// Expiration request violates collection policy.
    #[error("invalid document expiration")]
    InvalidExpiration,
    /// Bounded mutable storage must seal or backpressure.
    #[error("mutable storage capacity exhausted")]
    ResourceExhausted,
    /// Collection background flush failed.
    #[error("collection flush failed")]
    FlushFailed,
    /// Configured free-disk headroom or emergency reserve would be violated.
    #[error("collection disk headroom exhausted")]
    DiskFull,
    /// Stable primary structure is corrupt.
    #[error(transparent)]
    Primary(#[from] PrimaryError),
    /// Exact secondary structure is corrupt or unavailable.
    #[error(transparent)]
    Equality(#[from] EqualityError),
    /// Ordered secondary structure is corrupt or unavailable.
    #[error(transparent)]
    Range(#[from] RangeError),
    /// Query expression is invalid or exceeds a resource ceiling.
    #[error(transparent)]
    Query(#[from] QueryModelError),
    /// Pagination cursor is malformed, corrupt, or belongs to another query.
    #[error("invalid query cursor")]
    CursorInvalid,
    /// Sandboxed predicate failed with a stable safe error.
    #[error(transparent)]
    Function(#[from] FunctionError),
    /// Recovery structure is corrupt or unavailable.
    #[error(transparent)]
    Recovery(#[from] RecoveryError),
    /// Canonical record is corrupt.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// Immutable record segment is corrupt or unavailable.
    #[error(transparent)]
    RecordSegment(#[from] RecordSegmentError),
    /// Catalog lookup failed.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// Filesystem operation failed.
    #[error("document storage I/O failed")]
    Io(#[from] std::io::Error),
    /// Generic V1 storage file failed validation or publication.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Runtime synchronization failed closed.
    #[error("document engine synchronization failed")]
    Poisoned,
}

/// Multi-collection document engine.
#[derive(Debug)]
pub struct DocumentEngine {
    root: PathBuf,
    catalog: Arc<Catalog>,
    config: EngineConfig,
    collections: RwLock<HashMap<Uuid, Arc<CollectionStore>>>,
    collection_names: RwLock<HashMap<String, CachedCollectionStore>>,
    maintenance_guard: Mutex<()>,
    performance: EnginePerformanceMetrics,
}

#[derive(Clone, Debug)]
struct CachedCollectionStore {
    catalog_generation: u64,
    store: Arc<CollectionStore>,
}

#[derive(Debug, Default)]
struct EnginePerformanceMetrics {
    sequence: AtomicU64,
    sampled_key_reads: AtomicU64,
    sampled_queries: AtomicU64,
    collection_lookup_ns: AtomicU64,
    key_encoding_ns: AtomicU64,
    primary_lookup_ns: AtomicU64,
    primary_generation_probes: AtomicU64,
    record_validation_ns: AtomicU64,
    record_loading_ns: AtomicU64,
    query_planning_ns: AtomicU64,
    query_cursor_ns: AtomicU64,
    candidate_generation_ns: AtomicU64,
    document_resolution_ns: AtomicU64,
    predicate_ns: AtomicU64,
    serialization_ns: AtomicU64,
    state_lock_wait_ns: AtomicU64,
    state_lock_hold_ns: AtomicU64,
    field_decode_ns: AtomicU64,
    record_bytes_read: AtomicU64,
    bytes_checksummed: AtomicU64,
    fields_decoded: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
struct ReadPerformanceTrace {
    collection_lookup_ns: u64,
    key_encoding_ns: u64,
    primary_lookup_ns: u64,
    primary_generation_probes: u64,
    record_validation_ns: u64,
    record_loading_ns: u64,
    query_planning_ns: u64,
    query_cursor_ns: u64,
    candidate_generation_ns: u64,
    document_resolution_ns: u64,
    predicate_ns: u64,
    serialization_ns: u64,
    state_lock_wait_ns: u64,
    state_lock_hold_ns: u64,
    field_decode_ns: u64,
    record_bytes_read: u64,
    bytes_checksummed: u64,
    fields_decoded: u64,
}

#[derive(Debug)]
struct CollectionStore {
    descriptor: CollectionDescriptor,
    directory: PathBuf,
    config: EngineConfig,
    mutation_guard: Mutex<()>,
    state: RwLock<CollectionState>,
    next_document_id: AtomicU64,
    visible_sequence: AtomicU64,
    durable_sequence: AtomicU64,
    live_documents: AtomicU64,
    monotonic_wall_micros: AtomicI64,
    last_expiration_cleanup_micros: AtomicI64,
    expired_documents_cleaned: AtomicU64,
    compactions_completed: AtomicU64,
    compaction_bytes_reclaimed: AtomicU64,
    pending_reclamation_files: AtomicU64,
    secondary_quarantined: AtomicBool,
    disk_pressure: AtomicBool,
    last_disk_check_micros: AtomicI64,
    degraded_reason: Mutex<Option<String>>,
}

#[derive(Debug)]
struct CollectionState {
    manifest_generation: u64,
    log: RecoveryLog,
    primary: MutablePrimaryDelta,
    current_documents: MutableDocumentDelta,
    equality: Option<MutableEqualityDelta>,
    range: Option<MutableRangeDelta>,
    sealed: Vec<SealedGeneration>,
    document_router: SealedDocumentRouter,
}

#[derive(Debug)]
enum SealedDocumentRouter {
    Disjoint { upper_bounds: Vec<u64> },
    Overlapping,
}

impl SealedDocumentRouter {
    fn new(sealed: &[SealedGeneration]) -> Self {
        Self::from_ranges(sealed.iter().map(|generation| {
            (
                generation.documents.minimum_document_id(),
                generation.documents.maximum_document_id(),
            )
        }))
    }

    fn from_ranges(ranges: impl IntoIterator<Item = (u64, u64)>) -> Self {
        let ranges = ranges.into_iter().collect::<Vec<_>>();
        if ranges.windows(2).all(|pair| pair[0].1 < pair[1].0) {
            Self::Disjoint {
                upper_bounds: ranges.into_iter().map(|(_, maximum)| maximum).collect(),
            }
        } else {
            Self::Overlapping
        }
    }

    fn disjoint_candidate(&self, document_id: u64) -> Option<Option<usize>> {
        let Self::Disjoint { upper_bounds } = self else {
            return None;
        };
        let ordinal = upper_bounds.partition_point(|maximum| *maximum < document_id);
        Some((ordinal < upper_bounds.len()).then_some(ordinal))
    }
}

#[derive(Debug)]
struct SealedGeneration {
    generation: u64,
    core_digest: [u8; 32],
    secondary_digest: [u8; 32],
    primary: PrimaryIndex,
    documents: DocumentTable,
    records: RecordSegment,
    equality: Option<EqualityIndex>,
    range: Option<RangeIndex>,
}

#[derive(Debug)]
struct PreparedDocument {
    fields: Vec<RecordField>,
    key: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
enum ResolvedEntry {
    Mutable(PrimaryEntry),
    Sealed {
        sealed_index: usize,
        document_id: u64,
        reference: DocumentTableEntry,
    },
}

#[derive(Clone, Debug)]
enum CompiledExpression {
    Equals(EqualityTerm),
    Range(RangeTerm),
    Residual {
        field_id: u16,
        value_type: RecordValueType,
        operator: ComparisonOperator,
        value: RecordValue,
    },
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
}

impl DocumentEngine {
    /// Opens a multi-collection engine. Collection data opens lazily on first use.
    pub fn open(
        root: &Path,
        catalog: Arc<Catalog>,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        if config.recovery_log_bytes < 64 * 1024
            || config.primary_delta_bytes < 64 * 1024
            || config.compaction_generation_trigger < 2
            || config.compaction_max_input_bytes < 64 * 1024
            || config.compaction_memory_budget_bytes < 64 * 1024
            || config.compaction_cpu_yield_documents == 0
            || config.emergency_reserve_bytes > config.minimum_free_disk_bytes
        {
            return Err(EngineError::ResourceExhausted);
        }
        let engine = Self {
            root: root.to_path_buf(),
            catalog: Arc::clone(&catalog),
            config,
            collections: RwLock::new(HashMap::new()),
            collection_names: RwLock::new(HashMap::new()),
            maintenance_guard: Mutex::new(()),
            performance: EnginePerformanceMetrics::default(),
        };
        let mut token = None;
        loop {
            let page = catalog.list(1_000, token.as_deref())?;
            let catalog_generation = page.generation;
            for descriptor in page.collections {
                let document_directory = root
                    .join("collections")
                    .join(descriptor.collection_id.simple().to_string())
                    .join("documents");
                if has_document_storage(&document_directory)? {
                    match CollectionStore::open(root, descriptor.clone(), config) {
                        Ok(store) => {
                            let store = Arc::new(store);
                            engine
                                .collections
                                .write()
                                .map_err(|_| EngineError::Poisoned)?
                                .insert(descriptor.collection_id, Arc::clone(&store));
                            engine
                                .collection_names
                                .write()
                                .map_err(|_| EngineError::Poisoned)?
                                .insert(
                                    descriptor.name,
                                    CachedCollectionStore {
                                        catalog_generation,
                                        store,
                                    },
                                );
                        }
                        Err(EngineError::Equality(_) | EngineError::Range(_)) => {
                            // Keep the process available while the affected collection remains
                            // fail-closed. A later request re-opens it and receives DATA_LOSS.
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            token = page.next_page_token;
            if token.is_none() {
                break;
            }
        }
        Ok(engine)
    }

    /// Validates JSON, commits an insert-or-replace, and returns its stored representation.
    pub fn put_json(
        &self,
        collection: &str,
        json: &[u8],
        expiration: ExpirationInput,
    ) -> Result<Document, EngineError> {
        if json.len() > MAX_DOCUMENT_BYTES {
            return Err(EngineError::Schema("document exceeds maximum bytes"));
        }
        let store = self.collection(collection)?;
        let prepared = prepare_json(&store.descriptor, json)?;
        store.put(prepared, expiration)
    }

    /// Validates typed logical fields without a JSON round trip and commits the document.
    pub fn put_typed(
        &self,
        collection: &str,
        fields: &[DocumentField],
        expiration: ExpirationInput,
    ) -> Result<Document, EngineError> {
        let store = self.collection(collection)?;
        let prepared = prepare_typed(&store.descriptor, fields)?;
        store.put(prepared, expiration)
    }

    /// Validates a JSON document and returns its typed primary key for partition routing.
    pub fn primary_key_from_json(
        &self,
        collection: &str,
        json: &[u8],
    ) -> Result<PrimaryKey, EngineError> {
        if json.len() > MAX_DOCUMENT_BYTES {
            return Err(EngineError::Schema("document exceeds maximum bytes"));
        }
        let store = self.collection(collection)?;
        let prepared = prepare_json(&store.descriptor, json)?;
        Self::prepared_primary_key(&store.descriptor, prepared)
    }

    /// Validates typed logical fields and returns their key for partition routing.
    pub fn primary_key_from_typed(
        &self,
        collection: &str,
        fields: &[DocumentField],
    ) -> Result<PrimaryKey, EngineError> {
        let store = self.collection(collection)?;
        let prepared = prepare_typed(&store.descriptor, fields)?;
        Self::prepared_primary_key(&store.descriptor, prepared)
    }

    /// Primary-key lookup through the mapped primary delta.
    pub fn get(
        &self,
        collection: &str,
        key: &PrimaryKey,
        projection: &[String],
    ) -> Result<Document, EngineError> {
        let mut trace = self.sample_read();
        let started = trace.is_some().then(Instant::now);
        let store = self.collection(collection);
        if let Some(trace) = trace.as_mut() {
            trace.collection_lookup_ns = elapsed_optional_ns(started);
        }
        let result = store.and_then(|store| {
            let started = trace.is_some().then(Instant::now);
            let canonical_key = canonical_primary_key(&store.descriptor, key);
            if let Some(trace) = trace.as_mut() {
                trace.key_encoding_ns = elapsed_optional_ns(started);
            }
            canonical_key.and_then(|canonical_key| {
                store.get_profiled(canonical_key.as_bytes(), projection, trace.as_mut())
            })
        });
        if let Some(trace) = trace {
            self.performance.record_key_read(trace);
        }
        result
    }

    /// Allocation-minimized lookup for one field addressed by an integer primary key.
    pub fn get_int64_field(
        &self,
        collection: &str,
        key: i64,
        field_id: u16,
    ) -> Result<DocumentValue, EngineError> {
        let mut trace = self.sample_read();
        let started = trace.is_some().then(Instant::now);
        let store = self.collection(collection);
        if let Some(trace) = trace.as_mut() {
            trace.collection_lookup_ns = elapsed_optional_ns(started);
        }
        let result = store.and_then(|store| {
            let started = trace.is_some().then(Instant::now);
            let key = key.to_le_bytes();
            let key_field = store
                .descriptor
                .schema
                .fields
                .iter()
                .find(|field| field.key)
                .ok_or(EngineError::Schema("schema primary key missing"))?;
            if key_field.value_type != ValueType::Int64 {
                return Err(EngineError::TypeMismatch("primary key".to_owned()));
            }
            if let Some(trace) = trace.as_mut() {
                trace.key_encoding_ns = elapsed_optional_ns(started);
            }
            store.get_field_profiled(&key, field_id, trace.as_mut())
        });
        if let Some(trace) = trace {
            self.performance.record_key_read(trace);
        }
        result
    }

    fn prepared_primary_key(
        descriptor: &CollectionDescriptor,
        prepared: PreparedDocument,
    ) -> Result<PrimaryKey, EngineError> {
        let key_field = descriptor
            .schema
            .fields
            .iter()
            .find(|field| field.key)
            .ok_or(EngineError::Schema("primary key missing"))?;
        match key_field.value_type {
            ValueType::String => String::from_utf8(prepared.key)
                .map(PrimaryKey::String)
                .map_err(|_| EngineError::Schema("primary key encoding")),
            ValueType::Int64 => prepared
                .key
                .as_slice()
                .try_into()
                .map(i64::from_le_bytes)
                .map(PrimaryKey::Int64)
                .map_err(|_| EngineError::Schema("primary key encoding")),
            ValueType::Bytes => Ok(PrimaryKey::Bytes(prepared.key)),
            _ => Err(EngineError::Schema("invalid primary key type")),
        }
    }

    /// Publishes a tombstone. Returns false for an already missing key.
    pub fn delete(
        &self,
        collection: &str,
        key: &PrimaryKey,
    ) -> Result<Option<DocumentMetadata>, EngineError> {
        let store = self.collection(collection)?;
        let canonical_key = encode_primary_key(&store.descriptor, key)?;
        store.delete(&canonical_key)
    }

    /// Bounded batch lookup preserving request order.
    pub fn batch_get(
        &self,
        collection: &str,
        keys: &[PrimaryKey],
        projection: &[String],
    ) -> Result<Vec<Result<Document, EngineError>>, EngineError> {
        if keys.is_empty() || keys.len() > MAX_BATCH_ITEMS {
            return Err(EngineError::Schema("batch item count is invalid"));
        }
        let store = self.collection(collection)?;
        let canonical = keys
            .iter()
            .map(|key| encode_primary_key(&store.descriptor, key))
            .collect::<Result<Vec<_>, _>>()?;
        store.batch_get(&canonical, projection)
    }

    /// Flushes every opened collection and advances durable sequences.
    pub fn flush_all(&self) -> Result<(), EngineError> {
        let stores = self
            .collections
            .read()
            .map_err(|_| EngineError::Poisoned)?
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut first_error = None;
        for store in stores {
            if let Err(error) = store.cleanup_expired(1_024)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
            if let Err(error) = store.flush() {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Flushes all collections and compacts those above the configured immutable-generation bound.
    pub fn maintain_all(&self) -> Result<(), EngineError> {
        let _maintenance = self
            .maintenance_guard
            .lock()
            .map_err(|_| EngineError::Poisoned)?;
        self.flush_all()?;
        let stores = self
            .collections
            .read()
            .map_err(|_| EngineError::Poisoned)?
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for store in stores {
            store.retry_reclamation()?;
            let due = store
                .state
                .read()
                .map_err(|_| EngineError::Poisoned)?
                .sealed
                .len()
                >= store.config.compaction_generation_trigger;
            if due {
                store.compact()?;
            }
        }
        Ok(())
    }

    /// Flushes one collection's active mapped deltas.
    pub fn flush_collection(&self, collection: &str) -> Result<(), EngineError> {
        self.collection(collection)?.flush()
    }

    /// Seals the active delta and rewrites current live records and indexes into one generation.
    pub fn compact_collection(&self, collection: &str) -> Result<CompactionReport, EngineError> {
        let _maintenance = self
            .maintenance_guard
            .lock()
            .map_err(|_| EngineError::Poisoned)?;
        self.collection(collection)?.compact()
    }

    /// Status for an opened or lazily recovered collection.
    pub fn status(&self, collection: &str) -> Result<CollectionStorageStatus, EngineError> {
        self.collection(collection)?.status()
    }

    /// Executes a bounded exact-match boolean query.
    pub fn query(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection, expression, projection, limit, None, None, None, false,
        )
    }

    /// Executes one deterministic document-ID page after an optional bound cursor.
    pub fn query_page(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection, expression, projection, limit, cursor, None, None, false,
        )
    }

    /// Executes a page and evaluates one pinned predicate after indexed/built-in reduction.
    pub fn query_page_with_predicate(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
        predicate: &dyn RowPredicate,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection,
            expression,
            projection,
            limit,
            cursor,
            None,
            Some(predicate),
            false,
        )
    }

    /// Executes a predicate query and enables detailed clock-based attribution when requested.
    #[allow(clippy::too_many_arguments)]
    pub fn query_page_with_predicate_and_timing(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
        predicate: &dyn RowPredicate,
        timing_requested: bool,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection,
            expression,
            projection,
            limit,
            cursor,
            None,
            Some(predicate),
            timing_requested,
        )
    }

    /// Executes a query page and enables detailed clock-based stage attribution when requested.
    pub fn query_page_with_timing(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
        timing_requested: bool,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection,
            expression,
            projection,
            limit,
            cursor,
            None,
            None,
            timing_requested,
        )
    }

    /// Executes one deterministic page after a trusted coordinator-provided document identity.
    pub fn query_page_after_document_id(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        after_document_id: u64,
        predicate: Option<&dyn RowPredicate>,
    ) -> Result<QueryResult, EngineError> {
        expression.validate()?;
        if limit == 0 || limit > MAX_QUERY_LIMIT {
            return Err(EngineError::Schema("query limit is invalid"));
        }
        self.query_profiled(
            collection,
            expression,
            projection,
            limit,
            None,
            Some(after_document_id),
            predicate,
            false,
        )
    }

    /// Returns bounded process-lifetime sampled counters without per-key labels.
    pub fn performance_snapshot(&self) -> EnginePerformanceSnapshot {
        self.performance
            .snapshot(self.config.performance_sample_rate)
    }

    #[allow(clippy::too_many_arguments)]
    fn query_profiled(
        &self,
        collection: &str,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
        trusted_after_document_id: Option<u64>,
        predicate: Option<&dyn RowPredicate>,
        timing_requested: bool,
    ) -> Result<QueryResult, EngineError> {
        let mut trace = self.sample_read();
        let timing_enabled = timing_requested || trace.is_some();
        let started = trace.is_some().then(Instant::now);
        let store = self.collection(collection);
        if let Some(trace) = trace.as_mut() {
            trace.collection_lookup_ns = elapsed_optional_ns(started);
        }
        let result = store.and_then(|store| {
            store.query(
                expression,
                projection,
                limit,
                cursor,
                trusted_after_document_id,
                predicate,
                timing_enabled,
            )
        });
        if let Some(mut trace) = trace {
            if let Ok(result) = &result {
                trace.query_planning_ns = result.explain.planning_ns;
                trace.query_cursor_ns = result.explain.cursor_ns;
                trace.candidate_generation_ns = result.explain.candidate_generation_ns;
                trace.document_resolution_ns = result.explain.document_resolution_ns;
                trace.record_loading_ns = result.explain.record_loading_ns;
                trace.predicate_ns = result.explain.predicate_ns;
                trace.serialization_ns = result.explain.serialization_ns;
                trace.primary_generation_probes = result.explain.primary_generation_probes;
                trace.state_lock_wait_ns = result.explain.state_lock_wait_ns;
                trace.state_lock_hold_ns = result.explain.state_lock_hold_ns;
                trace.field_decode_ns = result.explain.field_decode_ns;
                trace.record_bytes_read = result.explain.record_bytes_read;
                trace.bytes_checksummed = result.explain.bytes_checksummed;
                trace.fields_decoded = result.explain.fields_decoded;
            }
            self.performance.record_query(trace);
        }
        result
    }

    fn sample_read(&self) -> Option<ReadPerformanceTrace> {
        let rate = self.config.performance_sample_rate;
        (rate != 0
            && self
                .performance
                .sequence
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(rate))
        .then(ReadPerformanceTrace::default)
    }

    fn collection(&self, name: &str) -> Result<Arc<CollectionStore>, EngineError> {
        let cached = self
            .collection_names
            .read()
            .map_err(|_| EngineError::Poisoned)?
            .get(name)
            .cloned();
        if let Some(cached) = cached
            && self
                .catalog
                .generation_is_current(cached.catalog_generation)?
        {
            return Ok(cached.store);
        }
        let (catalog_generation, descriptor) =
            self.catalog
                .get_versioned(name)
                .map_err(|error| match error {
                    CatalogError::NotFound => EngineError::CollectionNotFound,
                    other => EngineError::Catalog(other),
                })?;
        let store = if let Some(store) = self
            .collections
            .read()
            .map_err(|_| EngineError::Poisoned)?
            .get(&descriptor.collection_id)
            .cloned()
        {
            store
        } else {
            let opened = Arc::new(CollectionStore::open(
                &self.root,
                descriptor.clone(),
                self.config,
            )?);
            let mut collections = self
                .collections
                .write()
                .map_err(|_| EngineError::Poisoned)?;
            Arc::clone(
                collections
                    .entry(descriptor.collection_id)
                    .or_insert(opened),
            )
        };
        self.collection_names
            .write()
            .map_err(|_| EngineError::Poisoned)?
            .insert(
                descriptor.name,
                CachedCollectionStore {
                    catalog_generation,
                    store: Arc::clone(&store),
                },
            );
        Ok(store)
    }
}

impl EnginePerformanceMetrics {
    fn record_common(&self, trace: ReadPerformanceTrace) {
        self.collection_lookup_ns
            .fetch_add(trace.collection_lookup_ns, Ordering::Relaxed);
        self.key_encoding_ns
            .fetch_add(trace.key_encoding_ns, Ordering::Relaxed);
        self.primary_lookup_ns
            .fetch_add(trace.primary_lookup_ns, Ordering::Relaxed);
        self.primary_generation_probes
            .fetch_add(trace.primary_generation_probes, Ordering::Relaxed);
        self.record_validation_ns
            .fetch_add(trace.record_validation_ns, Ordering::Relaxed);
        self.record_loading_ns
            .fetch_add(trace.record_loading_ns, Ordering::Relaxed);
        self.query_planning_ns
            .fetch_add(trace.query_planning_ns, Ordering::Relaxed);
        self.query_cursor_ns
            .fetch_add(trace.query_cursor_ns, Ordering::Relaxed);
        self.candidate_generation_ns
            .fetch_add(trace.candidate_generation_ns, Ordering::Relaxed);
        self.document_resolution_ns
            .fetch_add(trace.document_resolution_ns, Ordering::Relaxed);
        self.predicate_ns
            .fetch_add(trace.predicate_ns, Ordering::Relaxed);
        self.serialization_ns
            .fetch_add(trace.serialization_ns, Ordering::Relaxed);
        self.state_lock_wait_ns
            .fetch_add(trace.state_lock_wait_ns, Ordering::Relaxed);
        self.state_lock_hold_ns
            .fetch_add(trace.state_lock_hold_ns, Ordering::Relaxed);
        self.field_decode_ns
            .fetch_add(trace.field_decode_ns, Ordering::Relaxed);
        self.record_bytes_read
            .fetch_add(trace.record_bytes_read, Ordering::Relaxed);
        self.bytes_checksummed
            .fetch_add(trace.bytes_checksummed, Ordering::Relaxed);
        self.fields_decoded
            .fetch_add(trace.fields_decoded, Ordering::Relaxed);
    }

    fn record_key_read(&self, trace: ReadPerformanceTrace) {
        self.sampled_key_reads.fetch_add(1, Ordering::Relaxed);
        self.record_common(trace);
    }

    fn record_query(&self, trace: ReadPerformanceTrace) {
        self.sampled_queries.fetch_add(1, Ordering::Relaxed);
        self.record_common(trace);
    }

    fn snapshot(&self, sample_rate: u64) -> EnginePerformanceSnapshot {
        EnginePerformanceSnapshot {
            sample_rate,
            sampled_key_reads: self.sampled_key_reads.load(Ordering::Relaxed),
            sampled_queries: self.sampled_queries.load(Ordering::Relaxed),
            collection_lookup_ns: self.collection_lookup_ns.load(Ordering::Relaxed),
            key_encoding_ns: self.key_encoding_ns.load(Ordering::Relaxed),
            primary_lookup_ns: self.primary_lookup_ns.load(Ordering::Relaxed),
            primary_generation_probes: self.primary_generation_probes.load(Ordering::Relaxed),
            record_validation_ns: self.record_validation_ns.load(Ordering::Relaxed),
            record_loading_ns: self.record_loading_ns.load(Ordering::Relaxed),
            query_planning_ns: self.query_planning_ns.load(Ordering::Relaxed),
            query_cursor_ns: self.query_cursor_ns.load(Ordering::Relaxed),
            candidate_generation_ns: self.candidate_generation_ns.load(Ordering::Relaxed),
            document_resolution_ns: self.document_resolution_ns.load(Ordering::Relaxed),
            predicate_ns: self.predicate_ns.load(Ordering::Relaxed),
            serialization_ns: self.serialization_ns.load(Ordering::Relaxed),
            state_lock_wait_ns: self.state_lock_wait_ns.load(Ordering::Relaxed),
            state_lock_hold_ns: self.state_lock_hold_ns.load(Ordering::Relaxed),
            field_decode_ns: self.field_decode_ns.load(Ordering::Relaxed),
            record_bytes_read: self.record_bytes_read.load(Ordering::Relaxed),
            bytes_checksummed: self.bytes_checksummed.load(Ordering::Relaxed),
            fields_decoded: self.fields_decoded.load(Ordering::Relaxed),
        }
    }
}

impl CollectionStore {
    fn retry_reclamation(&self) -> Result<(), EngineError> {
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let active = state
            .sealed
            .iter()
            .map(|sealed| sealed.generation)
            .collect::<Vec<_>>();
        let active_recovery_generation = state.log.generation();
        let active_manifest_generation = state.manifest_generation;
        drop(state);
        let pending = reclaim_unreferenced_immutable(&self.directory, &active)?
            .saturating_add(reclaim_obsolete_auxiliary_files(
                &self.directory,
                active_recovery_generation,
                true,
            )?)
            .saturating_add(reclaim_old_storage_manifests(
                &self.directory,
                active_manifest_generation,
            )?);
        self.pending_reclamation_files
            .store(pending, Ordering::Release);
        Ok(())
    }

    fn open(
        root: &Path,
        descriptor: CollectionDescriptor,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        let directory = root
            .join("collections")
            .join(descriptor.collection_id.simple().to_string())
            .join("documents");
        fs::create_dir_all(&directory)?;
        let collection_id = *descriptor.collection_id.as_bytes();
        let has_equality_indexes = descriptor
            .schema
            .fields
            .iter()
            .any(|field| !field.key && field.index.is_some());
        let has_range_indexes = descriptor.schema.fields.iter().any(is_range_indexed);
        let manifest =
            StorageManifest::open_latest(&directory, collection_id, descriptor.schema.version)?;
        let generations = recovery_generations(&directory)?;
        if manifest.is_none()
            && generations
                .iter()
                .copied()
                .enumerate()
                .any(|(index, generation)| {
                    generation != u64::try_from(index).unwrap_or(u64::MAX).saturating_add(1)
                })
        {
            return Err(EngineError::Recovery(RecoveryError::Corrupt(
                "non-contiguous legacy recovery generations",
            )));
        }
        let generation = manifest
            .as_ref()
            .map(|value| value.active_recovery_generation)
            .or_else(|| generations.last().copied())
            .unwrap_or(1);
        let manifest_generation = manifest.as_ref().map_or(0, |value| value.generation);
        let sealed_generations = manifest.as_ref().map_or_else(
            || (1..generation).collect::<Vec<_>>(),
            |value| value.sealed.iter().map(|entry| entry.generation).collect(),
        );
        let pending_reclamation = if manifest.is_none() {
            // Legacy V1 sealing commits an output only when the following recovery generation
            // exists. Files bearing the current recovery generation are rebuildable orphans.
            let mut pending = 0_u64;
            for kind in [
                "records",
                "primary",
                "documents",
                "dictionary",
                "postings",
                "range",
            ] {
                let orphan = immutable_path(&directory, kind, generation);
                if orphan.exists() && fs::remove_file(orphan).is_err() {
                    pending = pending.saturating_add(1);
                }
            }
            pending
        } else {
            reclaim_unreferenced_immutable(&directory, &sealed_generations)?
        };
        let pending_reclamation = pending_reclamation.saturating_add(
            reclaim_obsolete_auxiliary_files(&directory, generation, false)?,
        );
        let pending_reclamation = if manifest_generation == 0 {
            pending_reclamation
        } else {
            pending_reclamation.saturating_add(reclaim_old_storage_manifests(
                &directory,
                manifest_generation,
            )?)
        };
        let mut sealed = Vec::new();
        let mut secondary_quarantined = false;
        for sealed_generation in sealed_generations {
            let record_path = immutable_path(&directory, "records", sealed_generation);
            let primary_path = immutable_path(&directory, "primary", sealed_generation);
            let document_path = immutable_path(&directory, "documents", sealed_generation);
            let dictionary_path = immutable_path(&directory, "dictionary", sealed_generation);
            let posting_path = immutable_path(&directory, "postings", sealed_generation);
            let range_path = immutable_path(&directory, "range", sealed_generation);
            let core_present = [
                record_path.exists(),
                primary_path.exists(),
                document_path.exists(),
            ];
            let secondary_present = [
                !has_equality_indexes || dictionary_path.exists(),
                !has_equality_indexes || posting_path.exists(),
                !has_range_indexes || range_path.exists(),
            ];
            if core_present.iter().any(|value| *value) && !core_present.iter().all(|value| *value) {
                return Err(EngineError::Primary(PrimaryError::Corrupt(
                    "incomplete sealed generation",
                )));
            }
            if core_present.iter().all(|value| *value) {
                let actual_core_digest =
                    core_bundle_digest(&directory, collection_id, sealed_generation)?;
                let expected = manifest.as_ref().and_then(|value| {
                    value
                        .sealed
                        .iter()
                        .find(|entry| entry.generation == sealed_generation)
                });
                if let Some(expected) = expected {
                    if expected.has_equality != has_equality_indexes
                        || expected.has_range != has_range_indexes
                        || actual_core_digest != expected.core_digest
                    {
                        return Err(EngineError::Primary(PrimaryError::Corrupt(
                            "storage manifest core generation digest mismatch",
                        )));
                    }
                }
                let actual_secondary_digest = secondary_present
                    .iter()
                    .all(|value| *value)
                    .then(|| {
                        secondary_bundle_digest(
                            &directory,
                            collection_id,
                            sealed_generation,
                            has_equality_indexes,
                            has_range_indexes,
                        )
                    })
                    .transpose()
                    .ok()
                    .flatten();
                let secondary_valid = actual_secondary_digest.is_some_and(|digest| {
                    expected.is_none_or(|entry| digest == entry.secondary_digest)
                });
                let (equality, range) = if secondary_valid {
                    let equality = if has_equality_indexes {
                        EqualityIndex::open(&dictionary_path, &posting_path)
                            .map(Some)
                            .map_err(EngineError::from)
                    } else {
                        Ok(None)
                    };
                    let range = if has_range_indexes {
                        RangeIndex::open(&range_path)
                            .map(Some)
                            .map_err(EngineError::from)
                    } else {
                        Ok(None)
                    };
                    match (equality, range) {
                        (Ok(equality), Ok(range)) => (equality, range),
                        _ => {
                            secondary_quarantined = true;
                            (None, None)
                        }
                    }
                } else {
                    secondary_quarantined = true;
                    (None, None)
                };
                sealed.push(SealedGeneration {
                    generation: sealed_generation,
                    core_digest: actual_core_digest,
                    secondary_digest: actual_secondary_digest
                        .or_else(|| expected.map(|entry| entry.secondary_digest))
                        .unwrap_or([0; 32]),
                    primary: PrimaryIndex::open(&primary_path)?,
                    documents: DocumentTable::open(&document_path)?,
                    records: RecordSegment::open(&record_path)?,
                    equality,
                    range,
                });
            }
        }
        let log_path = recovery_path(&directory, generation);
        if manifest.is_some() && !log_path.exists() {
            return Err(EngineError::Recovery(RecoveryError::Corrupt(
                "storage manifest references missing recovery generation",
            )));
        }
        let (log, summary) = if log_path.exists() {
            RecoveryLog::open(&log_path, collection_id)?
        } else {
            let log = RecoveryLog::create(
                &log_path,
                collection_id,
                descriptor.schema.version,
                generation,
                config.recovery_log_bytes,
            )?;
            let summary = log.replay(|_| Ok(()))?;
            (log, summary)
        };
        let primary_path = directory.join(format!(
            "primary-delta-g{generation:020}-r{}.srt",
            Uuid::new_v4().simple()
        ));
        let mut primary = MutablePrimaryDelta::create(
            &primary_path,
            collection_id,
            descriptor.schema.version,
            generation,
            config.primary_delta_bytes,
        )?;
        let mut equality = if has_equality_indexes {
            Some(MutableEqualityDelta::create(
                &directory.join(format!(
                    "equality-delta-g{generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                collection_id,
                descriptor.schema.version,
                generation,
                config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let mut range = if has_range_indexes {
            Some(MutableRangeDelta::create(
                &directory.join(format!(
                    "range-delta-g{generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                collection_id,
                descriptor.schema.version,
                generation,
                config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let mut current_documents = MutableDocumentDelta::create(
            &directory.join(format!(
                "document-delta-g{generation:020}-r{}.srt",
                Uuid::new_v4().simple()
            )),
            collection_id,
            descriptor.schema.version,
            generation,
            (config.primary_delta_bytes / 4).max(64 * 1024),
        )?;
        let mut live_delta = 0_i64;
        let mut active_ranges = HashMap::<u64, Vec<RangeEntry>>::new();
        log.replay(|frame| {
            let metadata = parse_record(frame.record)?.metadata();
            let existing = primary
                .lookup(frame.key)
                .map_err(|_| RecoveryError::Corrupt("primary recovery lookup"))?;
            let previously_live = if let Some(entry) = existing {
                !entry.record.tombstone
            } else {
                sealed_metadata_for_key(&sealed, frame.key)
                    .map_err(|_| RecoveryError::Corrupt("sealed recovery lookup"))?
                    .is_some_and(|value| !value.tombstone)
            };
            if previously_live {
                live_delta = live_delta.saturating_sub(1);
            }
            primary
                .can_upsert(frame.key)
                .map_err(|_| RecoveryError::Corrupt("primary recovery capacity"))?;
            primary
                .upsert(
                    frame.key,
                    frame.document_id,
                    PrimaryRecordRef {
                        file_generation: log.generation(),
                        record_offset: frame.record_offset,
                        record_length: u32::try_from(frame.record.len())
                            .map_err(|_| RecoveryError::Capacity)?,
                        schema_version: metadata.schema_version,
                        document_version: frame.document_version,
                        commit_sequence: frame.commit_sequence,
                        effective_expiration_utc_micros: metadata.effective_expiration_utc_micros,
                        tombstone: frame.operation == MutationOperation::Delete,
                    },
                )
                .map_err(|_| RecoveryError::Corrupt("primary recovery apply"))?;
            let current = primary
                .lookup(frame.key)
                .map_err(|_| RecoveryError::Corrupt("primary recovery document lookup"))?
                .ok_or(RecoveryError::Corrupt("primary recovery document missing"))?;
            current_documents
                .upsert(current)
                .map_err(|_| RecoveryError::Corrupt("document delta recovery apply"))?;
            if frame.operation == MutationOperation::Put
                && let Some(delta) = equality.as_mut()
            {
                let terms = record_equality_terms(&descriptor, parse_record(frame.record)?)
                    .map_err(|_| RecoveryError::Corrupt("equality recovery terms"))?;
                delta
                    .add_document(&terms, frame.document_id)
                    .map_err(|_| RecoveryError::Corrupt("equality recovery apply"))?;
            }
            if frame.operation == MutationOperation::Put
                && let Some(delta) = range.as_mut()
            {
                let entries = record_range_entries(
                    &descriptor,
                    parse_record(frame.record)?,
                    frame.document_id,
                )
                .map_err(|_| RecoveryError::Corrupt("range recovery entries"))?;
                if let Some(previous) = active_ranges.insert(frame.document_id, entries.clone()) {
                    delta
                        .remove_document(&previous)
                        .map_err(|_| RecoveryError::Corrupt("range recovery removal"))?;
                }
                delta
                    .add_document(&entries)
                    .map_err(|_| RecoveryError::Corrupt("range recovery apply"))?;
            }
            if frame.operation == MutationOperation::Delete
                && let Some(delta) = range.as_mut()
                && let Some(previous) = active_ranges.remove(&frame.document_id)
            {
                delta
                    .remove_document(&previous)
                    .map_err(|_| RecoveryError::Corrupt("range recovery removal"))?;
            }
            if frame.operation == MutationOperation::Put {
                live_delta = live_delta.saturating_add(1);
            }
            Ok(())
        })?;
        primary.flush()?;
        current_documents.flush()?;
        if let Some(delta) = &equality {
            delta.flush()?;
        }
        if let Some(delta) = &range {
            delta.flush()?;
        }
        let maximum_document_id = sealed
            .iter()
            .map(|value| value.documents.maximum_document_id())
            .chain(std::iter::once(
                primary.next_document_id().saturating_sub(1),
            ))
            .max()
            .unwrap_or(0);
        let sealed_live = count_latest_sealed_live(&sealed, maximum_document_id)?;
        let live = if live_delta.is_negative() {
            sealed_live.saturating_sub(live_delta.unsigned_abs())
        } else {
            sealed_live.saturating_add(live_delta.unsigned_abs())
        };
        let recovered_sequence = sealed
            .last()
            .map_or(0, |value| value.records.maximum_sequence())
            .max(summary.last_sequence);
        let document_router = SealedDocumentRouter::new(&sealed);
        Ok(Self {
            descriptor,
            directory,
            config,
            mutation_guard: Mutex::new(()),
            state: RwLock::new(CollectionState {
                manifest_generation,
                log,
                primary,
                current_documents,
                equality,
                range,
                sealed,
                document_router,
            }),
            next_document_id: AtomicU64::new(maximum_document_id.saturating_add(1).max(1)),
            visible_sequence: AtomicU64::new(recovered_sequence),
            durable_sequence: AtomicU64::new(recovered_sequence),
            live_documents: AtomicU64::new(live),
            monotonic_wall_micros: AtomicI64::new(Utc::now().timestamp_micros()),
            last_expiration_cleanup_micros: AtomicI64::new(0),
            expired_documents_cleaned: AtomicU64::new(0),
            compactions_completed: AtomicU64::new(0),
            compaction_bytes_reclaimed: AtomicU64::new(0),
            pending_reclamation_files: AtomicU64::new(pending_reclamation),
            secondary_quarantined: AtomicBool::new(secondary_quarantined),
            disk_pressure: AtomicBool::new(false),
            last_disk_check_micros: AtomicI64::new(0),
            degraded_reason: Mutex::new(None),
        })
    }

    fn put(
        &self,
        prepared: PreparedDocument,
        expiration: ExpirationInput,
    ) -> Result<Document, EngineError> {
        let commit_time = self.now_micros();
        let effective_expiration = expiration_at(&self.descriptor, expiration, commit_time)?;
        let _mutation = self
            .mutation_guard
            .lock()
            .map_err(|_| EngineError::Poisoned)?;
        let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
        self.ensure_writable()?;
        let existing = state.resolve(&prepared.key)?;
        let existing_metadata = existing.map(|entry| state.metadata(entry)).transpose()?;
        let previous_range_entries = match (existing, existing_metadata) {
            (Some(entry), Some(metadata)) if !metadata.tombstone => {
                record_range_entries(&self.descriptor, state.record(entry)?, metadata.document_id)?
            }
            _ => Vec::new(),
        };
        let document_id = existing_metadata.map_or_else(
            || self.next_document_id.fetch_add(1, Ordering::AcqRel),
            |metadata| metadata.document_id,
        );
        let document_version =
            existing_metadata.map_or(1, |metadata| metadata.document_version.saturating_add(1));
        let commit_sequence = self
            .visible_sequence
            .load(Ordering::Acquire)
            .saturating_add(1);
        let metadata = RecordMetadata {
            document_id,
            document_version,
            commit_sequence,
            schema_version: self.descriptor.schema.version,
            effective_expiration_utc_micros: effective_expiration,
            tombstone: false,
        };
        let record = encode_record(metadata, &prepared.fields)?;
        if record.len() > MAX_DOCUMENT_BYTES {
            return Err(EngineError::Schema(
                "canonical document exceeds maximum bytes",
            ));
        }
        let equality_terms = record_equality_terms(&self.descriptor, parse_record(&record)?)?;
        let range_entries =
            record_range_entries(&self.descriptor, parse_record(&record)?, document_id)?;
        self.ensure_capacity(
            &mut state,
            &prepared.key,
            record.len(),
            &equality_terms,
            (&previous_range_entries, &range_entries),
            document_id,
        )?;
        let location = state.log.append(MutationFrame {
            operation: MutationOperation::Put,
            commit_sequence,
            collection_id: *self.descriptor.collection_id.as_bytes(),
            document_id,
            document_version,
            key: &prepared.key,
            record: &record,
        })?;
        let log_generation = state.log.generation();
        let record_reference = PrimaryRecordRef {
            file_generation: log_generation,
            record_offset: location.record_offset,
            record_length: location.record_length,
            schema_version: metadata.schema_version,
            document_version,
            commit_sequence,
            effective_expiration_utc_micros: effective_expiration,
            tombstone: false,
        };
        state
            .primary
            .upsert(&prepared.key, document_id, record_reference)?;
        state.current_documents.upsert(PrimaryEntry {
            document_id,
            record: record_reference,
        })?;
        if let Some(delta) = state.equality.as_mut() {
            delta.add_document(&equality_terms, document_id)?;
        }
        if let Some(delta) = state.range.as_mut() {
            delta.remove_document(&previous_range_entries)?;
            delta.add_document(&range_entries)?;
        }
        self.visible_sequence
            .store(commit_sequence, Ordering::Release);
        let _ = state.log.flush_async();
        let replaced = existing_metadata.is_some_and(|metadata| !metadata.tombstone);
        if !replaced {
            self.live_documents.fetch_add(1, Ordering::Relaxed);
        }
        drop(state);
        self.get_internal(&prepared.key, &[], replaced)
    }

    fn batch_get(
        &self,
        keys: &[Vec<u8>],
        projection: &[String],
    ) -> Result<Vec<Result<Document, EngineError>>, EngineError> {
        let projection_plan = compile_projection(&self.descriptor, projection)?;
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let now = self.now_micros();
        let visible = self.visible_sequence.load(Ordering::Acquire);
        let durable = self.durable_sequence.load(Ordering::Acquire);
        let collection = self.descriptor.name.clone();
        Ok(keys
            .iter()
            .map(|key| {
                let entry = state.resolve(key)?.ok_or(EngineError::DocumentNotFound)?;
                let view = state.record(entry)?;
                let metadata = view.metadata();
                if !record_visible(metadata, visible, now) {
                    return Err(EngineError::DocumentNotFound);
                }
                let fields = record_fields_profiled(view, &projection_plan, None, false)?;
                Ok(Document {
                    collection: collection.clone(),
                    fields,
                    metadata: DocumentMetadata {
                        document_id: metadata.document_id,
                        document_version: metadata.document_version,
                        commit_sequence: metadata.commit_sequence,
                        effective_expiration_utc_micros: metadata.effective_expiration_utc_micros,
                        visible_sequence: visible,
                        durable_sequence: durable,
                        replaced: false,
                    },
                })
            })
            .collect())
    }

    fn get_profiled(
        &self,
        key: &[u8],
        projection: &[String],
        trace: Option<&mut ReadPerformanceTrace>,
    ) -> Result<Document, EngineError> {
        self.get_internal_profiled(key, projection, false, trace)
    }

    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        expression: &Expression,
        projection: &[String],
        limit: usize,
        cursor: Option<&str>,
        trusted_after_document_id: Option<u64>,
        predicate: Option<&dyn RowPredicate>,
        timing_enabled: bool,
    ) -> Result<QueryResult, EngineError> {
        if self.secondary_quarantined.load(Ordering::Acquire) {
            return Err(EngineError::Equality(EqualityError::Corrupt(
                "secondary indexes are quarantined",
            )));
        }
        let planning_started = timing_enabled.then(Instant::now);
        let compiled = compile_expression(&self.descriptor, expression)?;
        let projection_plan = compile_projection(&self.descriptor, projection)?;
        if !expression_has_index_anchor(&compiled) || expression_has_negated_residual(&compiled) {
            return Err(EngineError::Schema(
                "query requires a positive indexed equality or range anchor",
            ));
        }
        let planning_ns = elapsed_optional_ns(planning_started);
        let cursor_started = timing_enabled.then(Instant::now);
        let predicate_fingerprint = predicate.map(RowPredicate::fingerprint);
        let fingerprint = query_fingerprint(
            &self.descriptor,
            expression,
            projection,
            predicate_fingerprint,
        );
        let after_document_id = match (cursor, trusted_after_document_id) {
            (Some(_), Some(_)) => return Err(EngineError::CursorInvalid),
            (Some(value), None) => decode_cursor(&self.descriptor, fingerprint, value)?,
            (None, Some(value)) => value,
            (None, None) => 0,
        };
        let cursor_ns = elapsed_optional_ns(cursor_started);
        let lock_wait_started = timing_enabled.then(Instant::now);
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let state_lock_wait_ns = elapsed_optional_ns(lock_wait_started);
        let lock_hold_started = timing_enabled.then(Instant::now);
        let now = self.now_micros();
        let visible = self.visible_sequence.load(Ordering::Acquire);
        let durable = self.durable_sequence.load(Ordering::Acquire);
        let mut explain = QueryExplain {
            mapped_index_bytes: state
                .sealed
                .iter()
                .filter_map(|sealed| sealed.equality.as_ref())
                .map(EqualityIndex::mapped_bytes)
                .fold(0_u64, |total, bytes| {
                    total.saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX))
                })
                .saturating_add(
                    state
                        .equality
                        .as_ref()
                        .map_or(0, MutableEqualityDelta::mapped_bytes)
                        .try_into()
                        .unwrap_or(u64::MAX),
            ),
            plan: if predicate.is_some() {
                "lazy-posting-cursors/range-block-cursors -> cardinality-ordered-boolean-cursors -> residual/current-primary-validation -> wasm-predicate -> projection"
            } else {
                "lazy-posting-cursors/range-block-cursors -> cardinality-ordered-boolean-cursors -> residual/current-primary-validation -> projection"
            }
            .to_owned(),
            planning_ns,
            cursor_ns,
            state_lock_wait_ns,
            ..QueryExplain::default()
        };
        let mut read_trace = ReadPerformanceTrace::default();
        let candidate_started = timing_enabled.then(Instant::now);
        let mut generation_plans = Vec::with_capacity(state.sealed.len().saturating_add(1));
        for sealed in &state.sealed {
            let Some(index) = sealed.equality.as_ref() else {
                continue;
            };
            generation_plans.push(build_immutable_candidate_plan(
                &compiled,
                index,
                sealed.range.as_ref(),
                sealed,
                &mut explain,
                limit,
                true,
            )?);
        }

        if let Some(delta) = state.equality.as_ref() {
            generation_plans.push(build_mutable_candidate_plan(
                &compiled,
                delta,
                state.range.as_ref(),
                &state.current_documents,
                visible,
                now,
                &mut explain,
                limit,
                true,
            )?);
        }
        let mut candidates = union_plan(generation_plans).cursor;
        explain.candidate_generation_ns = elapsed_optional_ns(candidate_started);

        let mut documents = Vec::with_capacity(limit);
        let mut candidate_target = after_document_id.checked_add(1);
        let mut candidate_work = CandidateWorkBudget::default();
        while documents.len() < limit {
            let Some(target) = candidate_target else {
                break;
            };
            let candidate_step_started = timing_enabled.then(Instant::now);
            let candidate = candidates.next_at_or_after(target, &mut candidate_work)?;
            explain.candidate_generation_ns = explain
                .candidate_generation_ns
                .saturating_add(elapsed_optional_ns(candidate_step_started));
            let Some(document_id) = candidate else {
                break;
            };
            explain.candidate_documents = explain.candidate_documents.saturating_add(1);
            if explain.candidate_documents > u64::try_from(MAX_QUERY_CANDIDATES).unwrap_or(u64::MAX)
            {
                return Err(EngineError::ResourceExhausted);
            }
            candidate_target = document_id.checked_add(1);
            let resolution_started = timing_enabled.then(Instant::now);
            let entry = if let Some(entry) = state.current_documents.lookup(document_id)? {
                explain.primary_generation_probes =
                    explain.primary_generation_probes.saturating_add(1);
                Some(ResolvedEntry::Mutable(entry))
            } else {
                let (entry, probes) = state.resolve_document_id_counted(document_id)?;
                explain.primary_generation_probes =
                    explain.primary_generation_probes.saturating_add(probes);
                entry
            };
            explain.document_resolution_ns = explain
                .document_resolution_ns
                .saturating_add(elapsed_optional_ns(resolution_started));
            let Some(entry) = entry else {
                continue;
            };
            explain.validated_documents = explain.validated_documents.saturating_add(1);
            let loading_started = timing_enabled.then(Instant::now);
            let view = state.record_profiled(entry, &mut read_trace)?;
            let metadata = view.metadata();
            explain.record_loading_ns = explain
                .record_loading_ns
                .saturating_add(elapsed_optional_ns(loading_started));
            if !record_visible(metadata, visible, now) {
                continue;
            }
            let predicate_started = timing_enabled.then(Instant::now);
            let matches =
                evaluate_record_expression(&compiled, view, &mut read_trace, timing_enabled)?;
            if !matches {
                explain.predicate_ns = explain
                    .predicate_ns
                    .saturating_add(elapsed_optional_ns(predicate_started));
                continue;
            }
            if let Some(predicate) = predicate {
                let candidate_count = usize::try_from(explain.custom_predicate_candidates)
                    .unwrap_or(usize::MAX)
                    .saturating_add(1);
                if candidate_count > predicate.maximum_candidates() {
                    return Err(EngineError::Function(FunctionError::ResourceLimit));
                }
                explain.custom_predicate_candidates =
                    explain.custom_predicate_candidates.saturating_add(1);
                if !predicate.evaluate(view)? {
                    explain.predicate_ns = explain
                        .predicate_ns
                        .saturating_add(elapsed_optional_ns(predicate_started));
                    continue;
                }
                explain.custom_predicate_matches =
                    explain.custom_predicate_matches.saturating_add(1);
            }
            explain.predicate_ns = explain
                .predicate_ns
                .saturating_add(elapsed_optional_ns(predicate_started));
            let serialization_started = timing_enabled.then(Instant::now);
            let fields = record_fields_profiled(
                view,
                &projection_plan,
                Some(&mut read_trace),
                timing_enabled,
            )?;
            explain.serialization_ns = explain
                .serialization_ns
                .saturating_add(elapsed_optional_ns(serialization_started));
            documents.push(Document {
                collection: self.descriptor.name.clone(),
                fields,
                metadata: DocumentMetadata {
                    document_id,
                    document_version: metadata.document_version,
                    commit_sequence: metadata.commit_sequence,
                    effective_expiration_utc_micros: metadata.effective_expiration_utc_micros,
                    visible_sequence: visible,
                    durable_sequence: durable,
                    replaced: false,
                },
            });
        }
        explain.returned_documents = u64::try_from(documents.len()).unwrap_or(u64::MAX);
        let next_cursor = (documents.len() == limit)
            .then(|| documents.last().map(|value| value.metadata.document_id))
            .flatten()
            .map(|document_id| encode_cursor(&self.descriptor, fingerprint, document_id));
        explain.state_lock_hold_ns = elapsed_optional_ns(lock_hold_started);
        explain.field_decode_ns = read_trace.field_decode_ns;
        explain.record_bytes_read = read_trace.record_bytes_read;
        explain.bytes_checksummed = read_trace.bytes_checksummed;
        explain.fields_decoded = read_trace.fields_decoded;
        Ok(QueryResult {
            documents,
            explain,
            next_cursor,
        })
    }

    fn get_internal(
        &self,
        key: &[u8],
        projection: &[String],
        replaced: bool,
    ) -> Result<Document, EngineError> {
        self.get_internal_profiled(key, projection, replaced, None)
    }

    fn get_internal_profiled(
        &self,
        key: &[u8],
        projection: &[String],
        replaced: bool,
        mut trace: Option<&mut ReadPerformanceTrace>,
    ) -> Result<Document, EngineError> {
        let timing_enabled = trace.is_some();
        let projection_plan = compile_projection(&self.descriptor, projection)?;
        let lock_wait_started = timing_enabled.then(Instant::now);
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let lock_hold_started = timing_enabled.then(Instant::now);
        if let Some(trace) = trace.as_deref_mut() {
            trace.state_lock_wait_ns = elapsed_optional_ns(lock_wait_started);
        }
        let lookup_started = timing_enabled.then(Instant::now);
        let (entry, probes) = state.resolve_counted(key)?;
        if let Some(trace) = trace.as_deref_mut() {
            trace.primary_lookup_ns = elapsed_optional_ns(lookup_started);
            trace.primary_generation_probes = probes;
        }
        let Some(entry) = entry else {
            if let Some(trace) = trace.as_deref_mut() {
                trace.state_lock_hold_ns = elapsed_optional_ns(lock_hold_started);
            }
            return Err(EngineError::DocumentNotFound);
        };
        let validation_started = timing_enabled.then(Instant::now);
        let view = if let Some(trace) = trace.as_deref_mut() {
            state.record_profiled(entry, trace)?
        } else {
            state.record(entry)?
        };
        let metadata = view.metadata();
        if let Some(trace) = trace.as_deref_mut() {
            trace.record_validation_ns = elapsed_optional_ns(validation_started);
        }
        let visible = self.visible_sequence.load(Ordering::Acquire);
        if metadata.tombstone
            || metadata.commit_sequence > visible
            || metadata
                .effective_expiration_utc_micros
                .is_some_and(|expiration| self.now_micros() >= expiration)
        {
            if let Some(trace) = trace.as_deref_mut() {
                trace.state_lock_hold_ns = elapsed_optional_ns(lock_hold_started);
            }
            return Err(EngineError::DocumentNotFound);
        }
        if let Some(trace) = trace.as_deref_mut() {
            trace.record_loading_ns = trace.record_validation_ns;
        }
        let document_id = metadata.document_id;
        let serialization_started = timing_enabled.then(Instant::now);
        let fields =
            record_fields_profiled(view, &projection_plan, trace.as_deref_mut(), timing_enabled)?;
        if let Some(trace) = trace {
            trace.serialization_ns = elapsed_optional_ns(serialization_started);
            trace.state_lock_hold_ns = elapsed_optional_ns(lock_hold_started);
        }
        Ok(Document {
            collection: self.descriptor.name.clone(),
            fields,
            metadata: DocumentMetadata {
                document_id,
                document_version: metadata.document_version,
                commit_sequence: metadata.commit_sequence,
                effective_expiration_utc_micros: metadata.effective_expiration_utc_micros,
                visible_sequence: visible,
                durable_sequence: self.durable_sequence.load(Ordering::Acquire),
                replaced,
            },
        })
    }

    fn get_field_profiled(
        &self,
        key: &[u8],
        field_id: u16,
        mut trace: Option<&mut ReadPerformanceTrace>,
    ) -> Result<DocumentValue, EngineError> {
        let timing_enabled = trace.is_some();
        let field = self
            .descriptor
            .schema
            .fields
            .iter()
            .find(|field| field.field_id == field_id)
            .ok_or(EngineError::Schema("invalid projection"))?;
        let lock_wait_started = timing_enabled.then(Instant::now);
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let lock_hold_started = timing_enabled.then(Instant::now);
        if let Some(trace) = trace.as_deref_mut() {
            trace.state_lock_wait_ns = elapsed_optional_ns(lock_wait_started);
        }
        let lookup_started = timing_enabled.then(Instant::now);
        let (entry, probes) = state.resolve_counted(key)?;
        if let Some(trace) = trace.as_deref_mut() {
            trace.primary_lookup_ns = elapsed_optional_ns(lookup_started);
            trace.primary_generation_probes = probes;
        }
        let entry = entry.ok_or(EngineError::DocumentNotFound)?;
        let validation_started = timing_enabled.then(Instant::now);
        let view = if let Some(trace) = trace.as_deref_mut() {
            state.record_profiled(entry, trace)?
        } else {
            state.record(entry)?
        };
        let metadata = view.metadata();
        if let Some(trace) = trace.as_deref_mut() {
            trace.record_validation_ns = elapsed_optional_ns(validation_started);
            trace.record_loading_ns = trace.record_validation_ns;
        }
        let visible = self.visible_sequence.load(Ordering::Acquire);
        if metadata.tombstone
            || metadata.commit_sequence > visible
            || metadata
                .effective_expiration_utc_micros
                .is_some_and(|expiration| self.now_micros() >= expiration)
        {
            return Err(EngineError::DocumentNotFound);
        }
        let decode_started = timing_enabled.then(Instant::now);
        let value = view
            .field(field.field_id)?
            .ok_or(EngineError::Schema("stored field missing"))?
            .decode()?;
        let value = document_value(field, value)?;
        if let Some(trace) = trace {
            let decode_ns = elapsed_optional_ns(decode_started);
            trace.field_decode_ns = trace.field_decode_ns.saturating_add(decode_ns);
            trace.fields_decoded = trace.fields_decoded.saturating_add(1);
            trace.serialization_ns = decode_ns;
            trace.state_lock_hold_ns = elapsed_optional_ns(lock_hold_started);
        }
        Ok(value)
    }

    fn delete(&self, key: &[u8]) -> Result<Option<DocumentMetadata>, EngineError> {
        self.delete_internal(key, false)
    }

    fn delete_internal(
        &self,
        key: &[u8],
        allow_expired: bool,
    ) -> Result<Option<DocumentMetadata>, EngineError> {
        let _mutation = self
            .mutation_guard
            .lock()
            .map_err(|_| EngineError::Poisoned)?;
        let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
        self.ensure_writable()?;
        let Some(existing) = state.resolve(key)? else {
            return Ok(None);
        };
        let existing_metadata = state.metadata(existing)?;
        if existing_metadata.tombstone
            || (!allow_expired
                && existing_metadata
                    .effective_expiration_utc_micros
                    .is_some_and(|expiration| self.now_micros() >= expiration))
        {
            return Ok(None);
        }
        let previous_range_entries = record_range_entries(
            &self.descriptor,
            state.record(existing)?,
            existing_metadata.document_id,
        )?;
        let commit_sequence = self
            .visible_sequence
            .load(Ordering::Acquire)
            .saturating_add(1);
        let document_version = existing_metadata.document_version.saturating_add(1);
        let metadata = RecordMetadata {
            document_id: existing_metadata.document_id,
            document_version,
            commit_sequence,
            schema_version: self.descriptor.schema.version,
            effective_expiration_utc_micros: None,
            tombstone: true,
        };
        let record = encode_record(metadata, &[])?;
        self.ensure_capacity(
            &mut state,
            key,
            record.len(),
            &[],
            (&previous_range_entries, &[]),
            existing_metadata.document_id,
        )?;
        let location = state.log.append(MutationFrame {
            operation: MutationOperation::Delete,
            commit_sequence,
            collection_id: *self.descriptor.collection_id.as_bytes(),
            document_id: existing_metadata.document_id,
            document_version,
            key,
            record: &record,
        })?;
        let log_generation = state.log.generation();
        let record_reference = PrimaryRecordRef {
            file_generation: log_generation,
            record_offset: location.record_offset,
            record_length: location.record_length,
            schema_version: metadata.schema_version,
            document_version,
            commit_sequence,
            effective_expiration_utc_micros: None,
            tombstone: true,
        };
        state
            .primary
            .upsert(key, existing_metadata.document_id, record_reference)?;
        state.current_documents.upsert(PrimaryEntry {
            document_id: existing_metadata.document_id,
            record: record_reference,
        })?;
        if let Some(delta) = state.range.as_mut() {
            delta.remove_document(&previous_range_entries)?;
        }
        self.visible_sequence
            .store(commit_sequence, Ordering::Release);
        let _ = state.log.flush_async();
        self.live_documents.fetch_sub(1, Ordering::Relaxed);
        Ok(Some(DocumentMetadata {
            document_id: existing_metadata.document_id,
            document_version,
            commit_sequence,
            effective_expiration_utc_micros: None,
            visible_sequence: commit_sequence,
            durable_sequence: self.durable_sequence.load(Ordering::Acquire),
            replaced: true,
        }))
    }

    fn cleanup_expired(&self, limit: usize) -> Result<(), EngineError> {
        if limit == 0
            || (self.descriptor.expiration.default_ttl_seconds.is_none()
                && self.descriptor.expiration.document_override == DocumentOverride::Deny)
        {
            return Ok(());
        }
        let now = self.now_micros();
        let prior = self.last_expiration_cleanup_micros.load(Ordering::Acquire);
        if now.saturating_sub(prior) < 1_000_000
            || self
                .last_expiration_cleanup_micros
                .compare_exchange(prior, now, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return Ok(());
        }
        let mut keys = Vec::with_capacity(limit);
        {
            let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
            let mut seen = HashSet::new();
            state.primary.for_each(|key, _| {
                if keys.len() < limit
                    && seen.insert(key.to_vec())
                    && current_key_expired(&state, key, now)?
                {
                    keys.push(key.to_vec());
                }
                Ok(())
            })?;
            for generation in state.sealed.iter().rev() {
                if keys.len() == limit {
                    break;
                }
                generation.primary.for_each(|key, _, _| {
                    if keys.len() < limit
                        && seen.insert(key.to_vec())
                        && current_key_expired(&state, key, now)?
                    {
                        keys.push(key.to_vec());
                    }
                    Ok(())
                })?;
            }
        }
        let mut cleaned = 0_u64;
        for key in keys {
            if self.delete_internal(&key, true)?.is_some() {
                cleaned = cleaned.saturating_add(1);
            }
        }
        self.expired_documents_cleaned
            .fetch_add(cleaned, Ordering::Relaxed);
        Ok(())
    }

    fn flush(&self) -> Result<(), EngineError> {
        let visible = self.visible_sequence.load(Ordering::Acquire);
        if self.durable_sequence.load(Ordering::Acquire) >= visible {
            return Ok(());
        }
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        if let Err(error) = state.log.flush().and_then(|_| {
            state.primary.flush().map_err(|error| {
                RecoveryError::Corrupt(match error {
                    PrimaryError::Capacity => "primary flush capacity",
                    PrimaryError::Storage(_) => "primary flush storage",
                    PrimaryError::Corrupt(_) => "primary flush corruption",
                })
            })?;
            state
                .current_documents
                .flush()
                .map_err(|_| RecoveryError::Corrupt("document delta flush"))?;
            state
                .equality
                .as_ref()
                .map_or(Ok(()), MutableEqualityDelta::flush)
                .map_err(|_| RecoveryError::Corrupt("equality flush"))?;
            state
                .range
                .as_ref()
                .map_or(Ok(()), MutableRangeDelta::flush)
                .map_err(|_| RecoveryError::Corrupt("range flush"))
        }) {
            *self
                .degraded_reason
                .lock()
                .map_err(|_| EngineError::Poisoned)? = Some("background flush failed".to_owned());
            return Err(match error {
                RecoveryError::Storage(_) => EngineError::FlushFailed,
                other => EngineError::Recovery(other),
            });
        }
        self.durable_sequence.store(visible, Ordering::Release);
        Ok(())
    }

    fn ensure_capacity(
        &self,
        state: &mut CollectionState,
        key: &[u8],
        record_length: usize,
        equality_terms: &[EqualityTerm],
        range_changes: (&[RangeEntry], &[RangeEntry]),
        document_id: u64,
    ) -> Result<(), EngineError> {
        if state.log.can_append(key.len(), record_length)
            && state.primary.can_upsert(key).is_ok()
            && state.current_documents.can_upsert(document_id).is_ok()
            && state
                .equality
                .as_ref()
                .is_none_or(|delta| delta.can_add(equality_terms, document_id).is_ok())
            && state
                .range
                .as_ref()
                .is_none_or(|delta| delta.can_change(range_changes.0, range_changes.1).is_ok())
        {
            return Ok(());
        }
        self.seal(state)?;
        if state.log.can_append(key.len(), record_length)
            && state.primary.can_upsert(key).is_ok()
            && state.current_documents.can_upsert(document_id).is_ok()
            && state
                .equality
                .as_ref()
                .is_none_or(|delta| delta.can_add(equality_terms, document_id).is_ok())
            && state
                .range
                .as_ref()
                .is_none_or(|delta| delta.can_change(range_changes.0, range_changes.1).is_ok())
        {
            Ok(())
        } else {
            Err(EngineError::ResourceExhausted)
        }
    }

    fn seal(&self, state: &mut CollectionState) -> Result<(), EngineError> {
        const MAX_UNCOMPACTED_GENERATIONS: usize = 64;
        if state.primary.entry_count() == 0 {
            return Err(EngineError::ResourceExhausted);
        }
        if state.sealed.len() >= MAX_UNCOMPACTED_GENERATIONS {
            return Err(EngineError::ResourceExhausted);
        }
        state.log.flush()?;
        state.primary.flush()?;
        state.current_documents.flush()?;
        if let Some(delta) = &state.equality {
            delta.flush()?;
        }
        if let Some(delta) = &state.range {
            delta.flush()?;
        }
        let generation = state.log.generation();
        let summary = state.log.replay(|_| Ok(()))?;
        if summary.frame_count == 0 {
            return Err(EngineError::ResourceExhausted);
        }
        let mut aligned_record_bytes = 0_usize;
        let mut minimum_document_id = u64::MAX;
        let mut maximum_document_id = 0_u64;
        let mut minimum_sequence = u64::MAX;
        let mut maximum_sequence = 0_u64;
        state.log.replay(|frame| {
            aligned_record_bytes = aligned_record_bytes
                .checked_add(align8(frame.record.len()).ok_or(RecoveryError::Capacity)?)
                .ok_or(RecoveryError::Capacity)?;
            minimum_document_id = minimum_document_id.min(frame.document_id);
            maximum_document_id = maximum_document_id.max(frame.document_id);
            minimum_sequence = minimum_sequence.min(frame.commit_sequence);
            maximum_sequence = maximum_sequence.max(frame.commit_sequence);
            Ok(())
        })?;

        let record_path = immutable_path(&self.directory, "records", generation);
        let primary_path = immutable_path(&self.directory, "primary", generation);
        let document_path = immutable_path(&self.directory, "documents", generation);
        let dictionary_path = immutable_path(&self.directory, "dictionary", generation);
        let posting_path = immutable_path(&self.directory, "postings", generation);
        let range_path = immutable_path(&self.directory, "range", generation);
        let has_equality_indexes = self
            .descriptor
            .schema
            .fields
            .iter()
            .any(|field| !field.key && field.index.is_some());
        let has_range_indexes = self.descriptor.schema.fields.iter().any(is_range_indexed);
        for path in [
            &record_path,
            &primary_path,
            &document_path,
            &dictionary_path,
            &posting_path,
            &range_path,
        ] {
            if path.exists() {
                fs::remove_file(path)?;
            }
        }
        let mut records = RecordSegmentBuilder::create(
            &record_path,
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            generation,
            usize::try_from(summary.frame_count).map_err(|_| EngineError::ResourceExhausted)?,
            aligned_record_bytes,
            minimum_document_id,
            maximum_document_id,
            minimum_sequence,
            maximum_sequence,
        )?;
        let mut documents = DocumentTableBuilder::create(
            &document_path,
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            generation,
            minimum_document_id,
            maximum_document_id,
        )?;
        let mut build_failed = false;
        let mut equality = has_equality_indexes.then(EqualityBuilder::default);
        let mut range = has_range_indexes.then(RangeBuilder::default);
        state.log.replay(|frame| {
            let location = match records.append(frame.record) {
                Ok(value) => value,
                Err(_) => {
                    build_failed = true;
                    return Err(RecoveryError::Corrupt("record seal build"));
                }
            };
            let current = state
                .primary
                .lookup(frame.key)
                .map_err(|_| RecoveryError::Corrupt("primary seal lookup"))?;
            if current.is_some_and(|entry| entry.record.commit_sequence == frame.commit_sequence) {
                let metadata = parse_record(frame.record)?.metadata();
                documents
                    .insert(DocumentTableEntry {
                        document_id: frame.document_id,
                        record_file_ordinal: 0,
                        flags: 1 | if metadata.tombstone { 2 } else { 0 },
                        record_offset: location.record_offset,
                        record_length: location.record_length,
                        schema_version: metadata.schema_version,
                        document_version: metadata.document_version,
                    })
                    .map_err(|_| RecoveryError::Corrupt("document table seal build"))?;
                if !metadata.tombstone {
                    let view = parse_record(frame.record)?;
                    if let Some(builder) = equality.as_mut() {
                        add_record_equality_terms(
                            &self.descriptor,
                            view,
                            frame.document_id,
                            builder,
                        )
                        .map_err(|_| RecoveryError::Corrupt("equality seal build"))?;
                    }
                    if let Some(builder) = range.as_mut() {
                        for entry in record_range_entries(&self.descriptor, view, frame.document_id)
                            .map_err(|_| RecoveryError::Corrupt("range seal entries"))?
                        {
                            builder
                                .add(entry)
                                .map_err(|_| RecoveryError::Corrupt("range seal build"))?;
                        }
                    }
                }
            }
            Ok(())
        })?;
        if build_failed {
            return Err(EngineError::ResourceExhausted);
        }
        records.publish()?;
        documents.publish()?;
        let mut key_bytes = 0_usize;
        state.primary.for_each(|key, _| {
            key_bytes = key_bytes
                .checked_add(key.len())
                .ok_or(PrimaryError::Capacity)?;
            Ok(())
        })?;
        let mut primary = ImmutablePrimaryBuilder::create(
            &primary_path,
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            generation,
            state.primary.entry_count(),
            key_bytes,
        )?;
        state.primary.for_each(|key, entry| {
            primary.insert(key, entry.document_id, entry.record.tombstone)
        })?;
        let (_, primary) = primary.publish()?;
        let equality = equality
            .map(|builder| {
                builder
                    .publish(
                        &dictionary_path,
                        &posting_path,
                        *self.descriptor.collection_id.as_bytes(),
                        self.descriptor.schema.version,
                        generation,
                    )
                    .map(|(_, index)| index)
            })
            .transpose()?;
        let range = range
            .map(|builder| {
                builder
                    .publish(
                        &range_path,
                        *self.descriptor.collection_id.as_bytes(),
                        self.descriptor.schema.version,
                        generation,
                    )
                    .map(|(_, index)| index)
            })
            .transpose()?;
        let documents = DocumentTable::open(&document_path)?;
        let records = RecordSegment::open(&record_path)?;
        let core_digest = core_bundle_digest(
            &self.directory,
            *self.descriptor.collection_id.as_bytes(),
            generation,
        )?;
        let secondary_digest = secondary_bundle_digest(
            &self.directory,
            *self.descriptor.collection_id.as_bytes(),
            generation,
            has_equality_indexes,
            has_range_indexes,
        )?;

        let next_generation = generation
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted)?;
        let next_log = RecoveryLog::create(
            &recovery_path(&self.directory, next_generation),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            self.config.recovery_log_bytes,
        )?;
        let next_delta = MutablePrimaryDelta::create(
            &self.directory.join(format!(
                "primary-delta-g{next_generation:020}-r{}.srt",
                Uuid::new_v4().simple()
            )),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            self.config.primary_delta_bytes,
        )?;
        let next_documents = MutableDocumentDelta::create(
            &self.directory.join(format!(
                "document-delta-g{next_generation:020}-r{}.srt",
                Uuid::new_v4().simple()
            )),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            (self.config.primary_delta_bytes / 4).max(64 * 1024),
        )?;
        let next_equality = if has_equality_indexes {
            Some(MutableEqualityDelta::create(
                &self.directory.join(format!(
                    "equality-delta-g{next_generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                next_generation,
                self.config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let next_range = if has_range_indexes {
            Some(MutableRangeDelta::create(
                &self.directory.join(format!(
                    "range-delta-g{next_generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                next_generation,
                self.config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let next_manifest_generation = state
            .manifest_generation
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted)?;
        let mut manifest_entries = state
            .sealed
            .iter()
            .map(|sealed| ManifestGeneration {
                generation: sealed.generation,
                has_equality: has_equality_indexes,
                has_range: has_range_indexes,
                core_digest: sealed.core_digest,
                secondary_digest: sealed.secondary_digest,
            })
            .collect::<Vec<_>>();
        manifest_entries.push(ManifestGeneration {
            generation,
            has_equality: has_equality_indexes,
            has_range: has_range_indexes,
            core_digest,
            secondary_digest,
        });
        StorageManifest::publish(
            &self.directory,
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_manifest_generation,
            next_generation,
            &manifest_entries,
        )?;
        state.sealed.push(SealedGeneration {
            generation,
            core_digest,
            secondary_digest,
            primary,
            documents,
            records,
            equality,
            range,
        });
        state.document_router = SealedDocumentRouter::new(&state.sealed);
        state.log = next_log;
        state.primary = next_delta;
        state.current_documents = next_documents;
        state.equality = next_equality;
        state.range = next_range;
        state.manifest_generation = next_manifest_generation;
        let pending = reclaim_obsolete_auxiliary_files(&self.directory, next_generation, true)?
            .saturating_add(reclaim_old_storage_manifests(
                &self.directory,
                next_manifest_generation,
            )?);
        self.pending_reclamation_files
            .store(pending, Ordering::Release);
        self.durable_sequence
            .store(maximum_sequence, Ordering::Release);
        Ok(())
    }

    fn compact(&self) -> Result<CompactionReport, EngineError> {
        let _mutations = self
            .mutation_guard
            .lock()
            .map_err(|_| EngineError::Poisoned)?;
        {
            let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
            if state.primary.entry_count() != 0 {
                self.seal(&mut state)?;
            }
        }
        // The maintenance mutation gate keeps this generation stable while a shared state
        // guard allows point and secondary readers to continue during the long rewrite.
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let input_generations =
            u64::try_from(state.sealed.len()).map_err(|_| EngineError::ResourceExhausted)?;
        if state.sealed.is_empty() {
            return Ok(CompactionReport {
                input_generations,
                output_generations: input_generations,
                live_documents: self.live_documents.load(Ordering::Relaxed),
                input_bytes: state
                    .sealed
                    .iter()
                    .map(sealed_generation_bytes)
                    .fold(0_u64, u64::saturating_add),
                output_bytes: state
                    .sealed
                    .iter()
                    .map(sealed_generation_bytes)
                    .fold(0_u64, u64::saturating_add),
                manifest_generation: state.manifest_generation,
                ..CompactionReport::default()
            });
        }

        let input_bytes = state
            .sealed
            .iter()
            .map(sealed_generation_bytes)
            .fold(0_u64, u64::saturating_add);
        if input_bytes > self.config.compaction_max_input_bytes {
            return Err(EngineError::ResourceExhausted);
        }
        let compaction_required = self
            .config
            .minimum_free_disk_bytes
            .saturating_add(self.config.emergency_reserve_bytes)
            .saturating_add(input_bytes);
        if fs2::available_space(&self.directory)? < compaction_required {
            self.disk_pressure.store(true, Ordering::Release);
            return Err(EngineError::DiskFull);
        }
        let now = self.now_micros();
        let maximum_document_id = self
            .next_document_id
            .load(Ordering::Acquire)
            .saturating_sub(1);
        let mut record_count = 0_usize;
        let mut aligned_record_bytes = 0_usize;
        let mut key_bytes = 0_usize;
        let mut minimum_document_id = u64::MAX;
        let mut maximum_live_document_id = 0_u64;
        let mut minimum_sequence = u64::MAX;
        let mut maximum_sequence = 0_u64;
        for document_id in 1..=maximum_document_id {
            let Some((key, record)) =
                current_live_record(&state, &self.descriptor, document_id, now)?
            else {
                continue;
            };
            record_count = record_count
                .checked_add(1)
                .ok_or(EngineError::ResourceExhausted)?;
            aligned_record_bytes = aligned_record_bytes
                .checked_add(align8(record.bytes().len()).ok_or(EngineError::ResourceExhausted)?)
                .ok_or(EngineError::ResourceExhausted)?;
            key_bytes = key_bytes
                .checked_add(key.len())
                .ok_or(EngineError::ResourceExhausted)?;
            let metadata = record.metadata();
            minimum_document_id = minimum_document_id.min(document_id);
            maximum_live_document_id = maximum_live_document_id.max(document_id);
            minimum_sequence = minimum_sequence.min(metadata.commit_sequence);
            maximum_sequence = maximum_sequence.max(metadata.commit_sequence);
        }

        let generation = state.log.generation();
        let has_equality_indexes = self
            .descriptor
            .schema
            .fields
            .iter()
            .any(|field| !field.key && field.index.is_some());
        let has_range_indexes = self.descriptor.schema.fields.iter().any(is_range_indexed);
        let output_paths = [
            immutable_path(&self.directory, "records", generation),
            immutable_path(&self.directory, "primary", generation),
            immutable_path(&self.directory, "documents", generation),
            immutable_path(&self.directory, "dictionary", generation),
            immutable_path(&self.directory, "postings", generation),
            immutable_path(&self.directory, "range", generation),
        ];
        for path in &output_paths {
            if path.exists() {
                fs::remove_file(path)?;
            }
        }

        let compacted = if record_count == 0 {
            None
        } else {
            let record_path = &output_paths[0];
            let primary_path = &output_paths[1];
            let document_path = &output_paths[2];
            let dictionary_path = &output_paths[3];
            let posting_path = &output_paths[4];
            let range_path = &output_paths[5];
            let mut records = RecordSegmentBuilder::create(
                record_path,
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                generation,
                record_count,
                aligned_record_bytes,
                minimum_document_id,
                maximum_live_document_id,
                minimum_sequence,
                maximum_sequence,
            )?;
            let mut documents = DocumentTableBuilder::create(
                document_path,
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                generation,
                minimum_document_id,
                maximum_live_document_id,
            )?;
            let mut primary = ImmutablePrimaryBuilder::create(
                primary_path,
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                generation,
                u64::try_from(record_count).map_err(|_| EngineError::ResourceExhausted)?,
                key_bytes,
            )?;
            let secondary_budget = self.config.compaction_memory_budget_bytes / 2;
            let mut equality = has_equality_indexes.then(|| EqualityBuilder::new(secondary_budget));
            let mut range = has_range_indexes.then(|| RangeBuilder::new(secondary_budget));
            let mut budget = MaintenanceBudget::new(
                self.config.compaction_io_bytes_per_second,
                self.config.compaction_cpu_yield_documents,
            );
            for document_id in 1..=maximum_document_id {
                let Some((key, record)) =
                    current_live_record(&state, &self.descriptor, document_id, now)?
                else {
                    budget.processed_document(0);
                    continue;
                };
                budget.processed_document(record.bytes().len());
                let location = records.append(record.bytes())?;
                let metadata = record.metadata();
                documents.insert(DocumentTableEntry {
                    document_id,
                    record_file_ordinal: 0,
                    flags: 1,
                    record_offset: location.record_offset,
                    record_length: location.record_length,
                    schema_version: metadata.schema_version,
                    document_version: metadata.document_version,
                })?;
                primary.insert(&key, document_id, false)?;
                if let Some(builder) = equality.as_mut() {
                    add_record_equality_terms(&self.descriptor, record, document_id, builder)?;
                }
                if let Some(builder) = range.as_mut() {
                    for entry in record_range_entries(&self.descriptor, record, document_id)? {
                        builder.add(entry)?;
                    }
                }
            }
            records.publish()?;
            documents.publish()?;
            let (_, primary) = primary.publish()?;
            let equality = equality
                .map(|builder| {
                    builder
                        .publish(
                            dictionary_path,
                            posting_path,
                            *self.descriptor.collection_id.as_bytes(),
                            self.descriptor.schema.version,
                            generation,
                        )
                        .map(|(_, index)| index)
                })
                .transpose()?;
            let range = range
                .map(|builder| {
                    builder
                        .publish(
                            range_path,
                            *self.descriptor.collection_id.as_bytes(),
                            self.descriptor.schema.version,
                            generation,
                        )
                        .map(|(_, index)| index)
                })
                .transpose()?;
            let core_digest = core_bundle_digest(
                &self.directory,
                *self.descriptor.collection_id.as_bytes(),
                generation,
            )?;
            let secondary_digest = secondary_bundle_digest(
                &self.directory,
                *self.descriptor.collection_id.as_bytes(),
                generation,
                has_equality_indexes,
                has_range_indexes,
            )?;
            Some(SealedGeneration {
                generation,
                core_digest,
                secondary_digest,
                primary,
                documents: DocumentTable::open(document_path)?,
                records: RecordSegment::open(record_path)?,
                equality,
                range,
            })
        };

        let next_generation = generation
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted)?;
        let next_log = RecoveryLog::create(
            &recovery_path(&self.directory, next_generation),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            self.config.recovery_log_bytes,
        )?;
        let next_primary = MutablePrimaryDelta::create(
            &self.directory.join(format!(
                "primary-delta-g{next_generation:020}-r{}.srt",
                Uuid::new_v4().simple()
            )),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            self.config.primary_delta_bytes,
        )?;
        let next_documents = MutableDocumentDelta::create(
            &self.directory.join(format!(
                "document-delta-g{next_generation:020}-r{}.srt",
                Uuid::new_v4().simple()
            )),
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_generation,
            (self.config.primary_delta_bytes / 4).max(64 * 1024),
        )?;
        let next_equality = if has_equality_indexes {
            Some(MutableEqualityDelta::create(
                &self.directory.join(format!(
                    "equality-delta-g{next_generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                next_generation,
                self.config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let next_range = if has_range_indexes {
            Some(MutableRangeDelta::create(
                &self.directory.join(format!(
                    "range-delta-g{next_generation:020}-r{}.srt",
                    Uuid::new_v4().simple()
                )),
                *self.descriptor.collection_id.as_bytes(),
                self.descriptor.schema.version,
                next_generation,
                self.config.primary_delta_bytes,
            )?)
        } else {
            None
        };
        let next_manifest_generation = state
            .manifest_generation
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted)?;
        let manifest_entries = compacted
            .as_ref()
            .map(|sealed| ManifestGeneration {
                generation,
                has_equality: sealed.equality.is_some(),
                has_range: sealed.range.is_some(),
                core_digest: sealed.core_digest,
                secondary_digest: sealed.secondary_digest,
            })
            .into_iter()
            .collect::<Vec<_>>();
        StorageManifest::publish(
            &self.directory,
            *self.descriptor.collection_id.as_bytes(),
            self.descriptor.schema.version,
            next_manifest_generation,
            next_generation,
            &manifest_entries,
        )?;

        let retired_generations = state
            .sealed
            .iter()
            .map(|sealed| sealed.generation)
            .collect::<Vec<_>>();
        let output_bytes = compacted.as_ref().map_or(0, sealed_generation_bytes);
        let bytes_reclaimed = input_bytes.saturating_sub(output_bytes);
        drop(state);

        let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
        state.sealed = compacted.into_iter().collect();
        state.document_router = SealedDocumentRouter::new(&state.sealed);
        state.log = next_log;
        state.primary = next_primary;
        state.current_documents = next_documents;
        state.equality = next_equality;
        state.range = next_range;
        state.manifest_generation = next_manifest_generation;
        self.secondary_quarantined.store(false, Ordering::Release);
        drop(state);

        let mut pending_reclamation = 0_u64;
        for retired in retired_generations {
            for kind in [
                "records",
                "primary",
                "documents",
                "dictionary",
                "postings",
                "range",
            ] {
                let path = immutable_path(&self.directory, kind, retired);
                if let Err(error) = remove_reclaimable_file(&path)
                    && error.kind() != std::io::ErrorKind::NotFound
                {
                    pending_reclamation = pending_reclamation.saturating_add(1);
                }
            }
        }
        self.pending_reclamation_files.store(
            pending_reclamation
                .saturating_add(reclaim_obsolete_auxiliary_files(
                    &self.directory,
                    next_generation,
                    true,
                )?)
                .saturating_add(reclaim_old_storage_manifests(
                    &self.directory,
                    next_manifest_generation,
                )?),
            Ordering::Release,
        );
        self.compactions_completed.fetch_add(1, Ordering::Relaxed);
        self.compaction_bytes_reclaimed
            .fetch_add(bytes_reclaimed, Ordering::Relaxed);
        Ok(CompactionReport {
            input_generations,
            output_generations: u64::from(record_count != 0),
            live_documents: u64::try_from(record_count).unwrap_or(u64::MAX),
            input_bytes,
            output_bytes,
            bytes_reclaimed,
            manifest_generation: next_manifest_generation,
        })
    }

    fn status(&self) -> Result<CollectionStorageStatus, EngineError> {
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        Ok(CollectionStorageStatus {
            visible_sequence: self.visible_sequence.load(Ordering::Acquire),
            durable_sequence: self.durable_sequence.load(Ordering::Acquire),
            generation: state.log.generation(),
            primary_entries: state.primary.entry_count().saturating_add(
                state
                    .sealed
                    .iter()
                    .map(|value| value.primary.entry_count())
                    .sum::<u64>(),
            ),
            live_documents: self.live_documents.load(Ordering::Relaxed),
            mapped_bytes: mapped_bytes(&state),
            expired_documents_cleaned: self.expired_documents_cleaned.load(Ordering::Relaxed),
            sealed_generations: u64::try_from(state.sealed.len()).unwrap_or(u64::MAX),
            compactions_completed: self.compactions_completed.load(Ordering::Relaxed),
            compaction_bytes_reclaimed: self.compaction_bytes_reclaimed.load(Ordering::Relaxed),
            pending_reclamation_files: self.pending_reclamation_files.load(Ordering::Acquire),
            secondary_quarantined: self.secondary_quarantined.load(Ordering::Acquire),
            disk_pressure_read_only: self.disk_pressure.load(Ordering::Acquire),
            degraded_reason: self
                .degraded_reason
                .lock()
                .map_err(|_| EngineError::Poisoned)?
                .clone(),
        })
    }

    fn ensure_writable(&self) -> Result<(), EngineError> {
        self.refresh_disk_pressure()?;
        if self.disk_pressure.load(Ordering::Acquire) {
            return Err(EngineError::DiskFull);
        }
        if self
            .degraded_reason
            .lock()
            .map_err(|_| EngineError::Poisoned)?
            .is_some()
        {
            Err(EngineError::FlushFailed)
        } else {
            Ok(())
        }
    }

    fn refresh_disk_pressure(&self) -> Result<(), EngineError> {
        const CHECK_INTERVAL_MICROS: i64 = 1_000_000;
        let now = self.now_micros();
        let previous = self.last_disk_check_micros.load(Ordering::Acquire);
        if now.saturating_sub(previous) < CHECK_INTERVAL_MICROS {
            return Ok(());
        }
        if self
            .last_disk_check_micros
            .compare_exchange(previous, now, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let available = fs2::available_space(&self.directory)?;
        let required = self
            .config
            .minimum_free_disk_bytes
            .saturating_add(self.config.emergency_reserve_bytes);
        self.disk_pressure
            .store(available < required, Ordering::Release);
        Ok(())
    }

    fn now_micros(&self) -> i64 {
        let wall = Utc::now().timestamp_micros();
        self.monotonic_wall_micros
            .fetch_max(wall, Ordering::AcqRel)
            .max(wall)
    }
}

impl CollectionState {
    fn resolve(&self, key: &[u8]) -> Result<Option<ResolvedEntry>, EngineError> {
        self.resolve_counted(key).map(|(entry, _)| entry)
    }

    fn resolve_counted(&self, key: &[u8]) -> Result<(Option<ResolvedEntry>, u64), EngineError> {
        let mut probes = 1_u64;
        if let Some(entry) = self.primary.lookup(key)? {
            return Ok((Some(ResolvedEntry::Mutable(entry)), probes));
        }
        for (sealed_index, sealed) in self.sealed.iter().enumerate().rev() {
            probes = probes.saturating_add(1);
            if let Some((document_id, tombstone)) = sealed.primary.lookup(key)? {
                let reference = sealed
                    .documents
                    .get(document_id)?
                    .ok_or(EngineError::Primary(PrimaryError::Corrupt(
                        "sealed primary missing document reference",
                    )))?;
                if tombstone != (reference.flags & 2 != 0) {
                    return Err(EngineError::Primary(PrimaryError::Corrupt(
                        "sealed tombstone mismatch",
                    )));
                }
                return Ok((
                    Some(ResolvedEntry::Sealed {
                        sealed_index,
                        document_id,
                        reference,
                    }),
                    probes,
                ));
            }
        }
        Ok((None, probes))
    }

    fn metadata(&self, entry: ResolvedEntry) -> Result<RecordMetadata, EngineError> {
        Ok(self.record(entry)?.metadata())
    }

    fn resolve_document_id(&self, document_id: u64) -> Result<Option<ResolvedEntry>, EngineError> {
        self.resolve_document_id_counted(document_id)
            .map(|(entry, _)| entry)
    }

    fn resolve_document_id_counted(
        &self,
        document_id: u64,
    ) -> Result<(Option<ResolvedEntry>, u64), EngineError> {
        let mut probes = 0_u64;
        if let Some(candidate) = self.document_router.disjoint_candidate(document_id) {
            let Some(sealed_index) = candidate else {
                return Ok((None, probes));
            };
            let sealed = &self.sealed[sealed_index];
            if document_id < sealed.documents.minimum_document_id() {
                return Ok((None, probes));
            }
            probes = probes.saturating_add(1);
            let reference = sealed.documents.get(document_id)?;
            return Ok((
                reference.map(|reference| ResolvedEntry::Sealed {
                    sealed_index,
                    document_id,
                    reference,
                }),
                probes,
            ));
        }
        for (sealed_index, sealed) in self.sealed.iter().enumerate().rev() {
            if document_id < sealed.documents.minimum_document_id()
                || document_id > sealed.documents.maximum_document_id()
            {
                continue;
            }
            probes = probes.saturating_add(1);
            if let Some(reference) = sealed.documents.get(document_id)? {
                return Ok((
                    Some(ResolvedEntry::Sealed {
                        sealed_index,
                        document_id,
                        reference,
                    }),
                    probes,
                ));
            }
        }
        Ok((None, probes))
    }

    fn record(&self, entry: ResolvedEntry) -> Result<RecordView<'_>, EngineError> {
        match entry {
            ResolvedEntry::Mutable(entry) => {
                let bytes = self
                    .log
                    .record_at(entry.record.record_offset, entry.record.record_length)?;
                let view = parse_record(bytes)?;
                let metadata = view.metadata();
                if metadata.document_id != entry.document_id
                    || metadata.document_version != entry.record.document_version
                    || metadata.commit_sequence != entry.record.commit_sequence
                    || metadata.schema_version != entry.record.schema_version
                    || metadata.tombstone != entry.record.tombstone
                {
                    return Err(EngineError::Primary(PrimaryError::Corrupt(
                        "mutable record reference validation",
                    )));
                }
                Ok(view)
            }
            ResolvedEntry::Sealed {
                sealed_index,
                document_id,
                reference,
            } => {
                let view = self.sealed[sealed_index]
                    .records
                    .record_at(reference.record_offset, reference.record_length)?;
                let metadata = view.metadata();
                if metadata.document_id != document_id
                    || metadata.document_version != reference.document_version
                    || metadata.schema_version != reference.schema_version
                    || metadata.tombstone != (reference.flags & 2 != 0)
                {
                    return Err(EngineError::Primary(PrimaryError::Corrupt(
                        "sealed record reference validation",
                    )));
                }
                Ok(view)
            }
        }
    }

    fn record_profiled(
        &self,
        entry: ResolvedEntry,
        trace: &mut ReadPerformanceTrace,
    ) -> Result<RecordView<'_>, EngineError> {
        let view = self.record(entry)?;
        let bytes = u64::try_from(view.bytes().len()).unwrap_or(u64::MAX);
        trace.record_bytes_read = trace.record_bytes_read.saturating_add(bytes);
        trace.bytes_checksummed = trace
            .bytes_checksummed
            .saturating_add(bytes.saturating_sub(RECORD_CHECKSUM_PAYLOAD_OFFSET));
        trace.fields_decoded = trace
            .fields_decoded
            .saturating_add(u64::try_from(view.field_count()).unwrap_or(u64::MAX));
        Ok(view)
    }
}

fn current_live_record<'a>(
    state: &'a CollectionState,
    descriptor: &CollectionDescriptor,
    document_id: u64,
    now: i64,
) -> Result<Option<(Vec<u8>, RecordView<'a>)>, EngineError> {
    let Some(entry) = state.resolve_document_id(document_id)? else {
        return Ok(None);
    };
    let record = state.record(entry)?;
    let metadata = record.metadata();
    if metadata.tombstone
        || metadata
            .effective_expiration_utc_micros
            .is_some_and(|expiration| now >= expiration)
    {
        return Ok(None);
    }
    let key_field = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .ok_or(EngineError::Schema("schema primary key missing"))?;
    let key = canonical_key_value(
        &record
            .field(key_field.field_id)?
            .ok_or(EngineError::Schema("stored primary key missing"))?
            .decode()?,
    )?;
    let Some(current) = state.resolve(&key)? else {
        return Ok(None);
    };
    if resolved_document_id(current) != document_id {
        return Ok(None);
    }
    let current_metadata = state.metadata(current)?;
    if current_metadata.commit_sequence != metadata.commit_sequence
        || current_metadata.document_version != metadata.document_version
    {
        return Ok(None);
    }
    Ok(Some((key, record)))
}

fn resolved_document_id(entry: ResolvedEntry) -> u64 {
    match entry {
        ResolvedEntry::Mutable(entry) => entry.document_id,
        ResolvedEntry::Sealed { document_id, .. } => document_id,
    }
}

fn sealed_generation_bytes(sealed: &SealedGeneration) -> u64 {
    [
        sealed.primary.mapped_bytes(),
        sealed.documents.mapped_bytes(),
        sealed.records.mapped_bytes(),
        sealed
            .equality
            .as_ref()
            .map_or(0, EqualityIndex::mapped_bytes),
        sealed.range.as_ref().map_or(0, RangeIndex::mapped_bytes),
    ]
    .into_iter()
    .map(|bytes| u64::try_from(bytes).unwrap_or(u64::MAX))
    .fold(0_u64, u64::saturating_add)
}

fn recovery_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("recovery-g{generation:020}.srt"))
}

fn immutable_path(directory: &Path, kind: &str, generation: u64) -> PathBuf {
    directory.join(format!("{kind}-g{generation:020}.srt"))
}

fn query_fingerprint(
    descriptor: &CollectionDescriptor,
    expression: &Expression,
    projection: &[String],
    predicate: Option<[u8; 32]>,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"srotara-query-v1");
    digest.update(descriptor.collection_id.as_bytes());
    digest.update(descriptor.schema.version.to_le_bytes());
    digest.update(format!("{expression:?}").as_bytes());
    for field in projection {
        digest.update(u64::try_from(field.len()).unwrap_or(u64::MAX).to_le_bytes());
        digest.update(field.as_bytes());
    }
    if let Some(predicate) = predicate {
        digest.update(predicate);
    }
    digest.finalize().into()
}

fn encode_cursor(
    descriptor: &CollectionDescriptor,
    fingerprint: [u8; 32],
    document_id: u64,
) -> String {
    let mut bytes = [0_u8; 100];
    bytes[0..8].copy_from_slice(b"SRTRCUR1");
    bytes[8..24].copy_from_slice(descriptor.collection_id.as_bytes());
    bytes[24..28].copy_from_slice(&descriptor.schema.version.to_le_bytes());
    bytes[28..60].copy_from_slice(&fingerprint);
    bytes[60..68].copy_from_slice(&document_id.to_le_bytes());
    let checksum = Sha256::digest(&bytes[0..68]);
    bytes[68..100].copy_from_slice(&checksum);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn decode_cursor(
    descriptor: &CollectionDescriptor,
    fingerprint: [u8; 32],
    cursor: &str,
) -> Result<u64, EngineError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| EngineError::CursorInvalid)?;
    if bytes.len() != 100
        || &bytes[0..8] != b"SRTRCUR1"
        || &bytes[8..24] != descriptor.collection_id.as_bytes()
        || bytes[24..28] != descriptor.schema.version.to_le_bytes()
        || bytes[28..60] != fingerprint
        || &bytes[68..100] != Sha256::digest(&bytes[0..68]).as_slice()
    {
        return Err(EngineError::CursorInvalid);
    }
    let mut document_id = [0_u8; 8];
    document_id.copy_from_slice(&bytes[60..68]);
    let document_id = u64::from_le_bytes(document_id);
    if document_id == 0 {
        return Err(EngineError::CursorInvalid);
    }
    Ok(document_id)
}

fn recovery_generations(directory: &Path) -> Result<Vec<u64>, EngineError> {
    let mut generations = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(number) = name
            .strip_prefix("recovery-g")
            .and_then(|value| value.strip_suffix(".srt"))
        else {
            continue;
        };
        let generation = number
            .parse::<u64>()
            .map_err(|_| EngineError::Recovery(RecoveryError::Corrupt("recovery file name")))?;
        if generation == 0 {
            return Err(EngineError::Recovery(RecoveryError::Corrupt(
                "zero recovery generation",
            )));
        }
        generations.push(generation);
    }
    generations.sort_unstable();
    generations.dedup();
    Ok(generations)
}

fn has_document_storage(directory: &Path) -> Result<bool, EngineError> {
    if !directory.exists() {
        return Ok(false);
    }
    for entry in fs::read_dir(directory)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if (name.starts_with("recovery-g") || name.starts_with("storage-manifest-g"))
            && name.ends_with(".srt")
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn reclaim_unreferenced_immutable(
    directory: &Path,
    active_generations: &[u64],
) -> Result<u64, EngineError> {
    let active = active_generations.iter().copied().collect::<HashSet<_>>();
    let mut pending = 0_u64;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_immutable = [
            "records-g",
            "primary-g",
            "documents-g",
            "dictionary-g",
            "postings-g",
            "range-g",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix));
        if !is_immutable {
            continue;
        }
        let Some(generation) = name
            .rsplit_once("-g")
            .and_then(|(_, value)| value.strip_suffix(".srt"))
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        if !active.contains(&generation)
            && let Err(error) = remove_reclaimable_file(&entry.path())
            && error.kind() != std::io::ErrorKind::NotFound
        {
            pending = pending.saturating_add(1);
        }
    }
    Ok(pending)
}

fn reclaim_obsolete_auxiliary_files(
    directory: &Path,
    active_recovery_generation: u64,
    preserve_active_deltas: bool,
) -> Result<u64, EngineError> {
    let active_generation_marker = format!("-g{active_recovery_generation:020}");
    let mut pending = 0_u64;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let recovery = name.starts_with("recovery-g") && name.ends_with(".srt");
        let interrupted_temporary = name.starts_with('.') && name.contains(".tmp-");
        let delta = [
            "primary-delta-g",
            "document-delta-g",
            "equality-delta-g",
            "range-delta-g",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix));
        let obsolete = interrupted_temporary
            || (recovery && !name.contains(&active_generation_marker))
            || (delta && (!preserve_active_deltas || !name.contains(&active_generation_marker)));
        if obsolete
            && let Err(error) = remove_reclaimable_file(&entry.path())
            && error.kind() != std::io::ErrorKind::NotFound
        {
            pending = pending.saturating_add(1);
        }
    }
    Ok(pending)
}

fn reclaim_old_storage_manifests(
    directory: &Path,
    active_manifest_generation: u64,
) -> Result<u64, EngineError> {
    let active_name = format!("storage-manifest-g{active_manifest_generation:020}.srt");
    let mut pending = 0_u64;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with("storage-manifest-g")
            && name.ends_with(".srt")
            && name != active_name
            && let Err(error) = remove_reclaimable_file(&entry.path())
            && error.kind() != std::io::ErrorKind::NotFound
        {
            pending = pending.saturating_add(1);
        }
    }
    Ok(pending)
}

fn remove_reclaimable_file(path: &Path) -> std::io::Result<()> {
    if std::env::var("SROTARA_RECLAIM_FAIL").as_deref() == Ok("1") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "injected reclamation failure",
        ));
    }
    fs::remove_file(path)
}

#[derive(Debug)]
struct MaintenanceBudget {
    io_bytes_per_second: u64,
    yield_documents: usize,
    documents: usize,
    bytes: u64,
    started: Instant,
}

impl MaintenanceBudget {
    fn new(io_bytes_per_second: u64, yield_documents: usize) -> Self {
        Self {
            io_bytes_per_second,
            yield_documents,
            documents: 0,
            bytes: 0,
            started: Instant::now(),
        }
    }

    fn processed_document(&mut self, bytes: usize) {
        self.documents = self.documents.saturating_add(1);
        self.bytes = self
            .bytes
            .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX));
        if self.documents % self.yield_documents == 0 {
            thread::yield_now();
        }
        if self.io_bytes_per_second == 0 || self.bytes < 1024 * 1024 {
            return;
        }
        let expected =
            StdDuration::from_secs_f64(self.bytes as f64 / self.io_bytes_per_second as f64);
        let elapsed = self.started.elapsed();
        if expected > elapsed {
            thread::sleep((expected - elapsed).min(StdDuration::from_millis(250)));
        }
    }
}

fn sealed_metadata_for_key(
    sealed: &[SealedGeneration],
    key: &[u8],
) -> Result<Option<RecordMetadata>, EngineError> {
    for generation in sealed.iter().rev() {
        if let Some((document_id, tombstone)) = generation.primary.lookup(key)? {
            let reference = generation
                .documents
                .get(document_id)?
                .ok_or(EngineError::Primary(PrimaryError::Corrupt(
                    "sealed primary missing document reference",
                )))?;
            let metadata = generation
                .records
                .record_at(reference.record_offset, reference.record_length)?
                .metadata();
            if metadata.document_id != document_id
                || metadata.tombstone != tombstone
                || metadata.document_version != reference.document_version
            {
                return Err(EngineError::Primary(PrimaryError::Corrupt(
                    "sealed metadata mismatch",
                )));
            }
            return Ok(Some(metadata));
        }
    }
    Ok(None)
}

fn count_latest_sealed_live(
    sealed: &[SealedGeneration],
    maximum_document_id: u64,
) -> Result<u64, EngineError> {
    let mut live = 0_u64;
    for document_id in 1..=maximum_document_id {
        for generation in sealed.iter().rev() {
            if let Some(entry) = generation.documents.get(document_id)? {
                if entry.flags & 2 == 0 {
                    live = live.saturating_add(1);
                }
                break;
            }
        }
    }
    Ok(live)
}

fn mapped_bytes(state: &CollectionState) -> u64 {
    let mutable = state
        .log
        .mapped_bytes()
        .saturating_add(state.primary.mapped_bytes())
        .saturating_add(state.current_documents.mapped_bytes())
        .saturating_add(
            state
                .equality
                .as_ref()
                .map_or(0, MutableEqualityDelta::mapped_bytes),
        )
        .saturating_add(
            state
                .range
                .as_ref()
                .map_or(0, MutableRangeDelta::mapped_bytes),
        );
    let sealed = state.sealed.iter().fold(0_usize, |total, value| {
        total
            .saturating_add(value.primary.mapped_bytes())
            .saturating_add(value.documents.mapped_bytes())
            .saturating_add(value.records.mapped_bytes())
            .saturating_add(
                value
                    .equality
                    .as_ref()
                    .map_or(0, EqualityIndex::mapped_bytes),
            )
            .saturating_add(value.range.as_ref().map_or(0, RangeIndex::mapped_bytes))
    });
    u64::try_from(mutable.saturating_add(sealed)).unwrap_or(u64::MAX)
}

fn current_key_expired(
    state: &CollectionState,
    key: &[u8],
    now: i64,
) -> Result<bool, PrimaryError> {
    let Some(entry) = state
        .resolve(key)
        .map_err(|_| PrimaryError::Corrupt("expiration resolve"))?
    else {
        return Ok(false);
    };
    let metadata = state
        .metadata(entry)
        .map_err(|_| PrimaryError::Corrupt("expiration metadata"))?;
    Ok(!metadata.tombstone
        && metadata
            .effective_expiration_utc_micros
            .is_some_and(|expiration| now >= expiration))
}

fn add_record_equality_terms(
    descriptor: &CollectionDescriptor,
    record: RecordView<'_>,
    document_id: u64,
    builder: &mut EqualityBuilder,
) -> Result<(), EngineError> {
    for term in record_equality_terms(descriptor, record)? {
        builder.add(term, document_id)?;
    }
    Ok(())
}

fn record_equality_terms(
    descriptor: &CollectionDescriptor,
    record: RecordView<'_>,
) -> Result<Vec<EqualityTerm>, EngineError> {
    let mut terms = Vec::new();
    for field in descriptor
        .schema
        .fields
        .iter()
        .filter(|field| !field.key && field.index.is_some())
    {
        let value = record
            .field(field.field_id)?
            .ok_or(EngineError::Schema("stored indexed field missing"))?
            .decode()?;
        terms.extend(equality_terms(
            field.field_id,
            record_type(field.value_type),
            value,
        ));
    }
    terms.sort();
    terms.dedup();
    Ok(terms)
}

fn equality_terms(
    field_id: u16,
    value_type: RecordValueType,
    value: RecordValue,
) -> Vec<EqualityTerm> {
    let scalar = |bytes: Vec<u8>| EqualityTerm {
        field_id,
        value_type: value_type as u8,
        is_null: false,
        value: bytes,
    };
    let terms = match value {
        RecordValue::Null => vec![EqualityTerm {
            field_id,
            value_type: value_type as u8,
            is_null: true,
            value: Vec::new(),
        }],
        RecordValue::String(value) => vec![scalar(value.into_bytes())],
        RecordValue::Int64(value) | RecordValue::Timestamp(value) => {
            vec![scalar(value.to_le_bytes().to_vec())]
        }
        RecordValue::Float64(value) => {
            vec![scalar(canonical_float_bits(value).to_le_bytes().to_vec())]
        }
        RecordValue::Decimal(value) => vec![scalar(value.to_le_bytes().to_vec())],
        RecordValue::Date(value) => vec![scalar(value.to_le_bytes().to_vec())],
        RecordValue::Boolean(value) => vec![scalar(vec![u8::from(value)])],
        RecordValue::Bytes(value) => vec![scalar(value)],
        RecordValue::StringArray(values) => values
            .into_iter()
            .map(|value| scalar(value.into_bytes()))
            .collect(),
        RecordValue::Int64Array(values) | RecordValue::TimestampArray(values) => values
            .into_iter()
            .map(|value| scalar(value.to_le_bytes().to_vec()))
            .collect(),
        RecordValue::Float64Array(values) => values
            .into_iter()
            .map(|value| scalar(canonical_float_bits(value).to_le_bytes().to_vec()))
            .collect(),
        RecordValue::DecimalArray(values) => values
            .into_iter()
            .map(|value| scalar(value.to_le_bytes().to_vec()))
            .collect(),
        RecordValue::DateArray(values) => values
            .into_iter()
            .map(|value| scalar(value.to_le_bytes().to_vec()))
            .collect(),
        RecordValue::BooleanArray(values) => values
            .into_iter()
            .map(|value| scalar(vec![u8::from(value)]))
            .collect(),
        RecordValue::BytesArray(values) => values.into_iter().map(scalar).collect(),
    };
    terms
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn canonical_float_bits(value: f64) -> u64 {
    if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        value.to_bits()
    }
}

fn is_range_indexed(field: &NormalizedField) -> bool {
    matches!(
        field.index,
        Some(IndexType::Numeric | IndexType::Date | IndexType::Timestamp)
    )
}

fn record_range_entries(
    descriptor: &CollectionDescriptor,
    record: RecordView<'_>,
    document_id: u64,
) -> Result<Vec<RangeEntry>, EngineError> {
    let mut entries = Vec::new();
    for field in descriptor
        .schema
        .fields
        .iter()
        .filter(|field| is_range_indexed(field))
    {
        let decoded = record
            .field(field.field_id)?
            .ok_or(EngineError::Schema("stored range field missing"))?
            .decode()?;
        for key in sortable_record_values(decoded)? {
            entries.push(RangeEntry {
                field_id: field.field_id,
                value_type: record_type(field.value_type) as u8,
                key,
                document_id,
            });
        }
    }
    entries.sort();
    entries.dedup();
    Ok(entries)
}

fn sortable_record_values(value: RecordValue) -> Result<Vec<Vec<u8>>, EngineError> {
    let signed64 = |value: i64| (value as u64 ^ (1_u64 << 63)).to_be_bytes().to_vec();
    let signed32 = |value: i32| (value as u32 ^ (1_u32 << 31)).to_be_bytes().to_vec();
    let signed128 = |value: i128| (value as u128 ^ (1_u128 << 127)).to_be_bytes().to_vec();
    let float = |value: f64| -> Result<Vec<u8>, EngineError> {
        if value.is_nan() {
            return Err(EngineError::Schema("NaN cannot be range indexed"));
        }
        let value = if value == 0.0 { 0.0 } else { value };
        let bits = value.to_bits();
        let ordered = if bits & (1_u64 << 63) == 0 {
            bits ^ (1_u64 << 63)
        } else {
            !bits
        };
        Ok(ordered.to_be_bytes().to_vec())
    };
    Ok(match value {
        RecordValue::Null => Vec::new(),
        RecordValue::Int64(value) | RecordValue::Timestamp(value) => vec![signed64(value)],
        RecordValue::Float64(value) => vec![float(value)?],
        RecordValue::Decimal(value) => vec![signed128(value)],
        RecordValue::Date(value) => vec![signed32(value)],
        RecordValue::Int64Array(values) | RecordValue::TimestampArray(values) => {
            values.into_iter().map(signed64).collect()
        }
        RecordValue::Float64Array(values) => values
            .into_iter()
            .map(float)
            .collect::<Result<Vec<_>, _>>()?,
        RecordValue::DecimalArray(values) => values.into_iter().map(signed128).collect(),
        RecordValue::DateArray(values) => values.into_iter().map(signed32).collect(),
        _ => return Err(EngineError::Schema("field type is not range indexable")),
    })
}

fn sortable_query_value(
    field: &NormalizedField,
    value: &QueryValue,
) -> Result<Vec<u8>, EngineError> {
    let record = query_record_value(field, value)?;
    sortable_record_values(record)?
        .into_iter()
        .next()
        .ok_or(EngineError::Schema("null is not a valid range boundary"))
}

fn align8(value: usize) -> Option<usize> {
    value.checked_add(7).map(|candidate| candidate & !7)
}

fn compile_expression(
    descriptor: &CollectionDescriptor,
    expression: &Expression,
) -> Result<CompiledExpression, EngineError> {
    Ok(match expression {
        Expression::Equals { field, value } => {
            let schema_field = descriptor
                .schema
                .fields
                .iter()
                .find(|candidate| candidate.name == *field)
                .ok_or(EngineError::Schema("query field not found"))?;
            if schema_field.key {
                CompiledExpression::Residual {
                    field_id: schema_field.field_id,
                    value_type: record_type(schema_field.value_type),
                    operator: ComparisonOperator::Eq,
                    value: query_record_value(schema_field, value)?,
                }
            } else if schema_field.index.is_none() {
                return Err(EngineError::Schema("query field is not equality indexed"));
            } else {
                let record_value = query_record_value(schema_field, value)?;
                let mut terms = equality_terms(
                    schema_field.field_id,
                    record_type(schema_field.value_type),
                    record_value,
                );
                let term = terms
                    .pop()
                    .ok_or(EngineError::Schema("query equality value missing"))?;
                CompiledExpression::Equals(term)
            }
        }
        Expression::Range {
            field,
            lower,
            upper,
        } => {
            let schema_field = descriptor
                .schema
                .fields
                .iter()
                .find(|candidate| candidate.name == *field)
                .ok_or(EngineError::Schema("query field not found"))?;
            if !is_range_indexed(schema_field) {
                return Err(EngineError::Schema("query field is not range indexed"));
            }
            let convert = |bound: &QueryBound| {
                sortable_query_value(schema_field, &bound.value).map(|key| RangeBound {
                    key,
                    inclusive: bound.inclusive,
                })
            };
            let term = RangeTerm {
                field_id: schema_field.field_id,
                value_type: record_type(schema_field.value_type) as u8,
                lower: lower.as_ref().map(convert).transpose()?,
                upper: upper.as_ref().map(convert).transpose()?,
            };
            if matches!(
                (&term.lower, &term.upper),
                (Some(lower), Some(upper)) if lower.key > upper.key
            ) {
                return Err(EngineError::Schema("range lower bound exceeds upper bound"));
            }
            CompiledExpression::Range(term)
        }
        Expression::Residual {
            field,
            operator,
            value,
        } => {
            let schema_field = descriptor
                .schema
                .fields
                .iter()
                .find(|candidate| candidate.name == *field)
                .ok_or(EngineError::Schema("query field not found"))?;
            if schema_field.key {
                return Err(EngineError::Schema(
                    "key residual predicates are unsupported",
                ));
            }
            CompiledExpression::Residual {
                field_id: schema_field.field_id,
                value_type: record_type(schema_field.value_type),
                operator: *operator,
                value: query_record_value(schema_field, value)?,
            }
        }
        Expression::And(children) => CompiledExpression::And(
            children
                .iter()
                .map(|child| compile_expression(descriptor, child))
                .collect::<Result<_, _>>()?,
        ),
        Expression::Or(children) => CompiledExpression::Or(
            children
                .iter()
                .map(|child| compile_expression(descriptor, child))
                .collect::<Result<_, _>>()?,
        ),
        Expression::Not(child) => {
            CompiledExpression::Not(Box::new(compile_expression(descriptor, child)?))
        }
    })
}

fn query_record_value(
    field: &NormalizedField,
    value: &QueryValue,
) -> Result<RecordValue, EngineError> {
    if matches!(value, QueryValue::Null) {
        return Ok(RecordValue::Null);
    }
    let mismatch = || EngineError::TypeMismatch(field.name.clone());
    Ok(match (field.value_type, value) {
        (ValueType::String, QueryValue::String(value)) => {
            ensure_scalar_length(value.len())?;
            RecordValue::String(value.clone())
        }
        (ValueType::Int64, QueryValue::Int64(value)) => RecordValue::Int64(*value),
        (ValueType::Float64, QueryValue::Float64(value)) => RecordValue::Float64(*value),
        (ValueType::Decimal, QueryValue::Decimal(value)) => RecordValue::Decimal(parse_decimal(
            value,
            field.precision.ok_or_else(mismatch)?,
            field.scale.ok_or_else(mismatch)?,
        )?),
        (ValueType::Date, QueryValue::Date(value)) => RecordValue::Date(parse_date(value)?),
        (ValueType::Timestamp, QueryValue::Timestamp(value)) => {
            RecordValue::Timestamp(parse_timestamp(value)?)
        }
        (ValueType::Boolean, QueryValue::Boolean(value)) => RecordValue::Boolean(*value),
        (ValueType::Bytes, QueryValue::Bytes(value)) => {
            ensure_scalar_length(value.len())?;
            RecordValue::Bytes(value.clone())
        }
        _ => return Err(mismatch()),
    })
}

fn expression_has_index_anchor(expression: &CompiledExpression) -> bool {
    match expression {
        CompiledExpression::Equals(_) | CompiledExpression::Range(_) => true,
        CompiledExpression::Residual { .. } => false,
        CompiledExpression::And(children) => children.iter().any(expression_has_index_anchor),
        CompiledExpression::Or(children) => children.iter().all(expression_has_index_anchor),
        CompiledExpression::Not(child) => !expression_contains_residual(child),
    }
}

fn expression_contains_residual(expression: &CompiledExpression) -> bool {
    match expression {
        CompiledExpression::Residual { .. } => true,
        CompiledExpression::Equals(_) | CompiledExpression::Range(_) => false,
        CompiledExpression::And(children) | CompiledExpression::Or(children) => {
            children.iter().any(expression_contains_residual)
        }
        CompiledExpression::Not(child) => expression_contains_residual(child),
    }
}

fn expression_has_negated_residual(expression: &CompiledExpression) -> bool {
    match expression {
        CompiledExpression::Not(child) => expression_contains_residual(child),
        CompiledExpression::And(children) | CompiledExpression::Or(children) => {
            children.iter().any(expression_has_negated_residual)
        }
        CompiledExpression::Equals(_)
        | CompiledExpression::Range(_)
        | CompiledExpression::Residual { .. } => false,
    }
}

const LIMIT_AWARE_DRIVING_MULTIPLIER: u64 = 8;
const RANGE_EAGER_FULL_RESULT_MINIMUM: u64 = 4_096;

fn should_eagerly_collect_range(estimate: u64, result_limit: usize) -> bool {
    estimate >= RANGE_EAGER_FULL_RESULT_MINIMUM
        && u64::try_from(result_limit)
            .unwrap_or(u64::MAX)
            .saturating_mul(2)
            >= estimate
}

trait CandidateCursor {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError>;
}

#[derive(Default)]
struct CandidateWorkBudget {
    steps: usize,
}

impl CandidateWorkBudget {
    fn charge(&mut self) -> Result<(), EngineError> {
        self.charge_many(1)
    }

    fn charge_many(&mut self, count: usize) -> Result<(), EngineError> {
        self.steps = self.steps.saturating_add(count);
        if self.steps > MAX_QUERY_CANDIDATES {
            Err(EngineError::ResourceExhausted)
        } else {
            Ok(())
        }
    }
}

struct CandidatePlan<'a> {
    cursor: Box<dyn CandidateCursor + 'a>,
    estimate: u64,
}

struct ImmutableEqualityCandidateCursor<'a> {
    inner: EqualityPostingCursor<'a>,
}

impl CandidateCursor for ImmutableEqualityCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let candidate = self.inner.next_at_or_after(target)?;
        if candidate.is_some() {
            work.charge()?;
        }
        Ok(candidate)
    }
}

struct MutableEqualityCandidateCursor<'a> {
    inner: MutableEqualityPostingCursor<'a>,
}

impl CandidateCursor for MutableEqualityCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let candidate = self.inner.next_at_or_after(target)?;
        if candidate.is_some() {
            work.charge()?;
        }
        Ok(candidate)
    }
}

struct ImmutableRangeCandidateCursor<'a> {
    inner: RangePostingCursor<'a>,
}

impl CandidateCursor for ImmutableRangeCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let candidate = self.inner.next_at_or_after(target)?;
        let seek_work = self.inner.take_last_work();
        work.charge_many(seek_work.saturating_add(usize::from(candidate.is_some())))?;
        Ok(candidate)
    }
}

struct MutableRangeCandidateCursor<'a> {
    inner: MutableRangePostingCursor<'a>,
}

impl CandidateCursor for MutableRangeCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let candidate = self.inner.next_at_or_after(target)?;
        let seek_work = self.inner.take_last_work();
        work.charge_many(seek_work.saturating_add(usize::from(candidate.is_some())))?;
        Ok(candidate)
    }
}

struct MutableDocumentCandidateCursor<'a> {
    inner: MutableDocumentPostingCursor<'a>,
}

impl CandidateCursor for MutableDocumentCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let candidate = self.inner.next_at_or_after(target)?;
        let seek_work = self.inner.take_last_work();
        work.charge_many(seek_work.saturating_add(usize::from(candidate.is_some())))?;
        Ok(candidate)
    }
}

struct OwnedCandidateCursor {
    ids: Vec<u64>,
    position: usize,
}

impl OwnedCandidateCursor {
    fn new(mut ids: Vec<u64>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self { ids, position: 0 }
    }

    fn from_sorted_unique(ids: Vec<u64>) -> Self {
        debug_assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        Self { ids, position: 0 }
    }
}

impl CandidateCursor for OwnedCandidateCursor {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let remaining = &self.ids[self.position..];
        self.position = self
            .position
            .saturating_add(remaining.partition_point(|id| *id < target));
        let candidate = self.ids.get(self.position).copied();
        if candidate.is_some() {
            work.charge()?;
        }
        Ok(candidate)
    }
}

struct SealedUniverseCursor<'a> {
    documents: &'a DocumentTable,
    current: Option<u64>,
}

impl CandidateCursor for SealedUniverseCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        if self.current.is_some_and(|current| current >= target) {
            work.charge()?;
            return Ok(self.current);
        }
        let mut document_id = target.max(self.documents.minimum_document_id());
        while document_id <= self.documents.maximum_document_id() {
            work.charge()?;
            if self
                .documents
                .get(document_id)?
                .is_some_and(|entry| entry.flags & 2 == 0)
            {
                self.current = Some(document_id);
                return Ok(self.current);
            }
            let Some(next) = document_id.checked_add(1) else {
                break;
            };
            document_id = next;
        }
        self.current = None;
        Ok(None)
    }
}

struct UnionCandidateCursor<'a> {
    children: Vec<Box<dyn CandidateCursor + 'a>>,
}

impl CandidateCursor for UnionCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        let mut next = None;
        for child in &mut self.children {
            if let Some(candidate) = child.next_at_or_after(target, work)? {
                next = Some(next.map_or(candidate, |current: u64| current.min(candidate)));
            }
        }
        Ok(next)
    }
}

struct IntersectionCandidateCursor<'a> {
    positive: Vec<Box<dyn CandidateCursor + 'a>>,
    excluded: Vec<Box<dyn CandidateCursor + 'a>>,
}

impl CandidateCursor for IntersectionCandidateCursor<'_> {
    fn next_at_or_after(
        &mut self,
        target: u64,
        work: &mut CandidateWorkBudget,
    ) -> Result<Option<u64>, EngineError> {
        if self.positive.is_empty() {
            return Ok(None);
        }
        let mut candidate = target;
        loop {
            let mut aligned = true;
            for child in &mut self.positive {
                let Some(child_candidate) = child.next_at_or_after(candidate, work)? else {
                    return Ok(None);
                };
                if child_candidate > candidate {
                    candidate = child_candidate;
                    aligned = false;
                }
            }
            if !aligned {
                continue;
            }
            let mut rejected = false;
            for child in &mut self.excluded {
                if child.next_at_or_after(candidate, work)? == Some(candidate) {
                    rejected = true;
                    break;
                }
            }
            if !rejected {
                return Ok(Some(candidate));
            }
            let Some(next) = candidate.checked_add(1) else {
                return Ok(None);
            };
            candidate = next;
        }
    }
}

fn immutable_universe_plan(sealed: &SealedGeneration) -> CandidatePlan<'_> {
    let minimum = sealed.documents.minimum_document_id();
    let maximum = sealed.documents.maximum_document_id();
    CandidatePlan {
        cursor: Box::new(SealedUniverseCursor {
            documents: &sealed.documents,
            current: None,
        }),
        estimate: maximum.saturating_sub(minimum).saturating_add(1),
    }
}

fn mutable_universe_plan<'a>(
    documents: &'a MutableDocumentDelta,
    _visible: u64,
    _now: i64,
    _explain: &mut QueryExplain,
) -> Result<CandidatePlan<'a>, EngineError> {
    let estimate = documents.cardinality();
    let cursor = documents.posting_cursor()?.map_or_else(
        || Box::new(OwnedCandidateCursor::new(Vec::new())) as Box<dyn CandidateCursor>,
        |inner| Box::new(MutableDocumentCandidateCursor { inner }) as Box<dyn CandidateCursor>,
    );
    Ok(CandidatePlan { cursor, estimate })
}

fn union_plan<'a>(mut plans: Vec<CandidatePlan<'a>>) -> CandidatePlan<'a> {
    if plans.len() == 1 {
        return plans.pop().unwrap_or_else(|| CandidatePlan {
            cursor: Box::new(OwnedCandidateCursor::new(Vec::new())),
            estimate: 0,
        });
    }
    let estimate = plans
        .iter()
        .fold(0_u64, |total, plan| total.saturating_add(plan.estimate));
    CandidatePlan {
        cursor: Box::new(UnionCandidateCursor {
            children: plans.into_iter().map(|plan| plan.cursor).collect(),
        }),
        estimate,
    }
}

fn intersection_plan<'a>(
    mut positive: Vec<CandidatePlan<'a>>,
    excluded: Vec<CandidatePlan<'a>>,
) -> CandidatePlan<'a> {
    if positive.len() == 1 && excluded.is_empty() {
        return positive.pop().unwrap_or_else(|| CandidatePlan {
            cursor: Box::new(OwnedCandidateCursor::new(Vec::new())),
            estimate: 0,
        });
    }
    let estimate = positive.iter().map(|plan| plan.estimate).min().unwrap_or(0);
    CandidatePlan {
        cursor: Box::new(IntersectionCandidateCursor {
            positive: positive.into_iter().map(|plan| plan.cursor).collect(),
            excluded: excluded.into_iter().map(|plan| plan.cursor).collect(),
        }),
        estimate,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_immutable_candidate_plan<'a>(
    expression: &CompiledExpression,
    index: &'a EqualityIndex,
    range: Option<&'a RangeIndex>,
    sealed: &'a SealedGeneration,
    explain: &mut QueryExplain,
    result_limit: usize,
    allow_driving_conjunct: bool,
) -> Result<CandidatePlan<'a>, EngineError> {
    let universe_estimate = sealed
        .documents
        .maximum_document_id()
        .saturating_sub(sealed.documents.minimum_document_id())
        .saturating_add(1);
    Ok(match expression {
        CompiledExpression::Equals(term) => {
            explain.immutable_posting_lookups = explain.immutable_posting_lookups.saturating_add(1);
            let estimate = index.cardinality(term)?;
            let cursor = index.posting_cursor(term)?.map_or_else(
                || Box::new(OwnedCandidateCursor::new(Vec::new())) as Box<dyn CandidateCursor>,
                |inner| {
                    Box::new(ImmutableEqualityCandidateCursor { inner }) as Box<dyn CandidateCursor>
                },
            );
            CandidatePlan { cursor, estimate }
        }
        CompiledExpression::Range(term) => {
            let range = range.ok_or(EngineError::Schema("range index is unavailable"))?;
            let eager_possible = u64::try_from(result_limit)
                .unwrap_or(u64::MAX)
                .saturating_mul(2)
                >= RANGE_EAGER_FULL_RESULT_MINIMUM;
            let eager_estimate = eager_possible
                .then(|| range.estimated_cardinality(term))
                .transpose()?;
            let (cursor, estimate) = if eager_estimate
                .is_some_and(|estimate| should_eagerly_collect_range(estimate, result_limit))
            {
                let ids = range.lookup(term)?;
                let estimate = u64::try_from(ids.len()).unwrap_or(u64::MAX);
                (
                    Box::new(OwnedCandidateCursor::from_sorted_unique(ids))
                        as Box<dyn CandidateCursor>,
                    estimate,
                )
            } else if let Some(inner) = range.posting_cursor(term)? {
                let estimate = inner.estimated_cardinality();
                (
                    Box::new(ImmutableRangeCandidateCursor { inner }) as Box<dyn CandidateCursor>,
                    estimate,
                )
            } else {
                let ids = range.lookup(term)?;
                let estimate = u64::try_from(ids.len()).unwrap_or(u64::MAX);
                (
                    Box::new(OwnedCandidateCursor::from_sorted_unique(ids))
                        as Box<dyn CandidateCursor>,
                    estimate,
                )
            };
            CandidatePlan { cursor, estimate }
        }
        CompiledExpression::Residual { .. } => immutable_universe_plan(sealed),
        CompiledExpression::And(children) => {
            let mut ordered = children
                .iter()
                .map(|child| {
                    immutable_cardinality_estimate(
                        child,
                        index,
                        range,
                        usize::try_from(universe_estimate).unwrap_or(usize::MAX),
                    )
                    .map(|estimate| (estimate, child))
                })
                .collect::<Result<Vec<_>, _>>()?;
            ordered.sort_unstable_by_key(|(estimate, _)| *estimate);
            if let Some((estimate, child)) = ordered.first()
                && allow_driving_conjunct
                && should_use_driving_conjunct(*estimate, result_limit)
            {
                return build_immutable_candidate_plan(
                    child,
                    index,
                    range,
                    sealed,
                    explain,
                    result_limit,
                    allow_driving_conjunct,
                );
            }
            let mut positive = Vec::new();
            let mut excluded = Vec::new();
            for (_, child) in ordered {
                match child {
                    CompiledExpression::Residual { .. } => {}
                    CompiledExpression::Not(exclusion) => {
                        excluded.push(build_immutable_candidate_plan(
                            exclusion,
                            index,
                            range,
                            sealed,
                            explain,
                            result_limit,
                            false,
                        )?)
                    }
                    other => positive.push(build_immutable_candidate_plan(
                        other,
                        index,
                        range,
                        sealed,
                        explain,
                        result_limit,
                        allow_driving_conjunct,
                    )?),
                }
            }
            if positive.is_empty() {
                positive.push(immutable_universe_plan(sealed));
            }
            positive.sort_unstable_by_key(|plan| plan.estimate);
            intersection_plan(positive, excluded)
        }
        CompiledExpression::Or(children) => union_plan(
            children
                .iter()
                .map(|child| {
                    build_immutable_candidate_plan(
                        child,
                        index,
                        range,
                        sealed,
                        explain,
                        result_limit,
                        allow_driving_conjunct,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        CompiledExpression::Not(child) => intersection_plan(
            vec![immutable_universe_plan(sealed)],
            vec![build_immutable_candidate_plan(
                child,
                index,
                range,
                sealed,
                explain,
                result_limit,
                false,
            )?],
        ),
    })
}

#[allow(clippy::too_many_arguments)]
fn build_mutable_candidate_plan<'a>(
    expression: &CompiledExpression,
    index: &'a MutableEqualityDelta,
    range: Option<&'a MutableRangeDelta>,
    documents: &'a MutableDocumentDelta,
    visible: u64,
    now: i64,
    explain: &mut QueryExplain,
    result_limit: usize,
    allow_driving_conjunct: bool,
) -> Result<CandidatePlan<'a>, EngineError> {
    Ok(match expression {
        CompiledExpression::Equals(term) => {
            let estimate = index.cardinality(term)?;
            let cursor = index.posting_cursor(term)?.map_or_else(
                || Box::new(OwnedCandidateCursor::new(Vec::new())) as Box<dyn CandidateCursor>,
                |inner| {
                    Box::new(MutableEqualityCandidateCursor { inner }) as Box<dyn CandidateCursor>
                },
            );
            CandidatePlan { cursor, estimate }
        }
        CompiledExpression::Range(term) => {
            let range = range.ok_or(EngineError::Schema("range index is unavailable"))?;
            let estimate = range.estimated_cardinality(term)?;
            if should_eagerly_collect_range(estimate, result_limit) {
                let ids = range.lookup(term)?;
                CandidatePlan {
                    estimate: u64::try_from(ids.len()).unwrap_or(u64::MAX),
                    cursor: Box::new(OwnedCandidateCursor::from_sorted_unique(ids)),
                }
            } else {
                let requested_batch = result_limit.saturating_mul(8).max(64);
                CandidatePlan {
                    cursor: Box::new(MutableRangeCandidateCursor {
                        inner: range.posting_cursor(term, requested_batch)?,
                    }),
                    estimate,
                }
            }
        }
        CompiledExpression::Residual { .. } => {
            mutable_universe_plan(documents, visible, now, explain)?
        }
        CompiledExpression::And(children) => {
            let mut ordered = children
                .iter()
                .map(|child| {
                    mutable_cardinality_estimate(child, index, range, MAX_QUERY_CANDIDATES)
                        .map(|estimate| (estimate, child))
                })
                .collect::<Result<Vec<_>, _>>()?;
            ordered.sort_unstable_by_key(|(estimate, _)| *estimate);
            if let Some((estimate, child)) = ordered.first()
                && allow_driving_conjunct
                && should_use_driving_conjunct(*estimate, result_limit)
            {
                return build_mutable_candidate_plan(
                    child,
                    index,
                    range,
                    documents,
                    visible,
                    now,
                    explain,
                    result_limit,
                    allow_driving_conjunct,
                );
            }
            let mut positive = Vec::new();
            let mut excluded = Vec::new();
            for (_, child) in ordered {
                match child {
                    CompiledExpression::Residual { .. } => {}
                    CompiledExpression::Not(exclusion) => {
                        excluded.push(build_mutable_candidate_plan(
                            exclusion,
                            index,
                            range,
                            documents,
                            visible,
                            now,
                            explain,
                            result_limit,
                            false,
                        )?)
                    }
                    other => positive.push(build_mutable_candidate_plan(
                        other,
                        index,
                        range,
                        documents,
                        visible,
                        now,
                        explain,
                        result_limit,
                        allow_driving_conjunct,
                    )?),
                }
            }
            if positive.is_empty() {
                positive.push(mutable_universe_plan(documents, visible, now, explain)?);
            }
            positive.sort_unstable_by_key(|plan| plan.estimate);
            intersection_plan(positive, excluded)
        }
        CompiledExpression::Or(children) => union_plan(
            children
                .iter()
                .map(|child| {
                    build_mutable_candidate_plan(
                        child,
                        index,
                        range,
                        documents,
                        visible,
                        now,
                        explain,
                        result_limit,
                        allow_driving_conjunct,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        CompiledExpression::Not(child) => intersection_plan(
            vec![mutable_universe_plan(documents, visible, now, explain)?],
            vec![build_mutable_candidate_plan(
                child,
                index,
                range,
                documents,
                visible,
                now,
                explain,
                result_limit,
                false,
            )?],
        ),
    })
}

fn immutable_cardinality_estimate(
    expression: &CompiledExpression,
    index: &EqualityIndex,
    range: Option<&RangeIndex>,
    universe: usize,
) -> Result<u64, EngineError> {
    Ok(match expression {
        CompiledExpression::Equals(term) => index.cardinality(term)?,
        CompiledExpression::Range(term) => range
            .ok_or(EngineError::Schema("range index is unavailable"))?
            .estimated_cardinality(term)?,
        CompiledExpression::Residual { .. } => u64::try_from(universe).unwrap_or(u64::MAX),
        CompiledExpression::And(children) => {
            let mut estimate = u64::MAX;
            for child in children {
                estimate = estimate.min(immutable_cardinality_estimate(
                    child, index, range, universe,
                )?);
            }
            estimate
        }
        CompiledExpression::Or(children) => {
            let mut estimate = 0_u64;
            for child in children {
                estimate = estimate.saturating_add(immutable_cardinality_estimate(
                    child, index, range, universe,
                )?);
            }
            if universe == 0 {
                estimate
            } else {
                estimate.min(u64::try_from(universe).unwrap_or(u64::MAX))
            }
        }
        CompiledExpression::Not(child) => {
            u64::try_from(universe).unwrap_or(u64::MAX).saturating_sub(
                immutable_cardinality_estimate(child, index, range, universe)?
                    .min(u64::try_from(universe).unwrap_or(u64::MAX)),
            )
        }
    })
}

fn mutable_cardinality_estimate(
    expression: &CompiledExpression,
    index: &MutableEqualityDelta,
    range: Option<&MutableRangeDelta>,
    universe: usize,
) -> Result<u64, EngineError> {
    Ok(match expression {
        CompiledExpression::Equals(term) => index.cardinality(term)?,
        CompiledExpression::Range(term) => range
            .ok_or(EngineError::Schema("range index is unavailable"))?
            .estimated_cardinality(term)?,
        CompiledExpression::Residual { .. } => u64::try_from(universe).unwrap_or(u64::MAX),
        CompiledExpression::And(children) => {
            let mut estimate = u64::MAX;
            for child in children {
                estimate =
                    estimate.min(mutable_cardinality_estimate(child, index, range, universe)?);
            }
            estimate
        }
        CompiledExpression::Or(children) => {
            let mut estimate = 0_u64;
            for child in children {
                estimate = estimate
                    .saturating_add(mutable_cardinality_estimate(child, index, range, universe)?);
            }
            if universe == 0 {
                estimate
            } else {
                estimate.min(u64::try_from(universe).unwrap_or(u64::MAX))
            }
        }
        CompiledExpression::Not(child) => {
            u64::try_from(universe).unwrap_or(u64::MAX).saturating_sub(
                mutable_cardinality_estimate(child, index, range, universe)?
                    .min(u64::try_from(universe).unwrap_or(u64::MAX)),
            )
        }
    })
}

fn should_use_driving_conjunct(estimate: u64, result_limit: usize) -> bool {
    estimate > 0
        && u64::try_from(result_limit)
            .unwrap_or(u64::MAX)
            .saturating_mul(LIMIT_AWARE_DRIVING_MULTIPLIER)
            <= estimate
}

fn evaluate_record_expression(
    expression: &CompiledExpression,
    record: RecordView<'_>,
    trace: &mut ReadPerformanceTrace,
    timing_enabled: bool,
) -> Result<bool, EngineError> {
    Ok(match expression {
        CompiledExpression::Equals(term) => {
            let decode_started = timing_enabled.then(Instant::now);
            let Some(field) = record.field(term.field_id)? else {
                return Ok(false);
            };
            let value = field.decode()?;
            trace.field_decode_ns = trace
                .field_decode_ns
                .saturating_add(elapsed_optional_ns(decode_started));
            trace.fields_decoded = trace.fields_decoded.saturating_add(1);
            equality_terms(term.field_id, field.value_type, value)
                .iter()
                .any(|candidate| candidate == term)
        }
        CompiledExpression::Range(term) => {
            let decode_started = timing_enabled.then(Instant::now);
            let Some(field) = record.field(term.field_id)? else {
                return Ok(false);
            };
            let value = field.decode()?;
            trace.field_decode_ns = trace
                .field_decode_ns
                .saturating_add(elapsed_optional_ns(decode_started));
            trace.fields_decoded = trace.fields_decoded.saturating_add(1);
            sortable_record_values(value)?
                .iter()
                .any(|key| range_key_matches(key, term))
        }
        CompiledExpression::Residual {
            field_id,
            value_type,
            operator,
            value,
        } => {
            let decode_started = timing_enabled.then(Instant::now);
            let Some(field) = record.field(*field_id)? else {
                return Ok(false);
            };
            let actual = field.decode()?;
            trace.field_decode_ns = trace
                .field_decode_ns
                .saturating_add(elapsed_optional_ns(decode_started));
            trace.fields_decoded = trace.fields_decoded.saturating_add(1);
            evaluate_residual(*field_id, *value_type, actual, *operator, value.clone())?
        }
        CompiledExpression::And(children) => {
            let mut matches = true;
            for child in children {
                if !evaluate_record_expression(child, record, trace, timing_enabled)? {
                    matches = false;
                    break;
                }
            }
            matches
        }
        CompiledExpression::Or(children) => {
            let mut matches = false;
            for child in children {
                if evaluate_record_expression(child, record, trace, timing_enabled)? {
                    matches = true;
                    break;
                }
            }
            matches
        }
        CompiledExpression::Not(child) => {
            !evaluate_record_expression(child, record, trace, timing_enabled)?
        }
    })
}

fn range_key_matches(key: &[u8], term: &RangeTerm) -> bool {
    let lower = term
        .lower
        .as_ref()
        .is_none_or(|bound| key > bound.key.as_slice() || (bound.inclusive && key == bound.key));
    let upper = term
        .upper
        .as_ref()
        .is_none_or(|bound| key < bound.key.as_slice() || (bound.inclusive && key == bound.key));
    lower && upper
}

fn evaluate_residual(
    field_id: u16,
    value_type: RecordValueType,
    actual: RecordValue,
    operator: ComparisonOperator,
    expected: RecordValue,
) -> Result<bool, EngineError> {
    if matches!(operator, ComparisonOperator::Eq | ComparisonOperator::Ne) {
        let expected_terms = equality_terms(field_id, value_type, expected);
        let matches = equality_terms(field_id, value_type, actual)
            .iter()
            .any(|term| expected_terms.contains(term));
        return Ok(if operator == ComparisonOperator::Eq {
            matches
        } else {
            !matches
        });
    }
    let expected =
        sortable_record_values(expected)?
            .into_iter()
            .next()
            .ok_or(EngineError::Schema(
                "null supports only equality residual comparisons",
            ))?;
    Ok(sortable_record_values(actual)?
        .iter()
        .any(|actual| match operator {
            ComparisonOperator::Lt => actual < &expected,
            ComparisonOperator::Le => actual <= &expected,
            ComparisonOperator::Gt => actual > &expected,
            ComparisonOperator::Ge => actual >= &expected,
            ComparisonOperator::Eq | ComparisonOperator::Ne => unreachable!(),
        }))
}

fn record_visible(metadata: RecordMetadata, visible: u64, now: i64) -> bool {
    !metadata.tombstone
        && metadata.commit_sequence <= visible
        && metadata
            .effective_expiration_utc_micros
            .is_none_or(|expiration| now < expiration)
}

fn prepare_json(
    descriptor: &CollectionDescriptor,
    bytes: &[u8],
) -> Result<PreparedDocument, EngineError> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|_| EngineError::Schema("invalid JSON"))?;
    let object = value
        .as_object()
        .ok_or(EngineError::Schema("document must be a flat JSON object"))?;
    if object.len() > descriptor.schema.fields.len() {
        return Err(EngineError::Schema("unknown document fields"));
    }
    let known = descriptor
        .schema
        .fields
        .iter()
        .map(|field| field.name.as_str())
        .collect::<HashSet<_>>();
    if object.keys().any(|name| !known.contains(name.as_str())) {
        return Err(EngineError::Schema("unknown document field"));
    }
    let mut fields = Vec::with_capacity(descriptor.schema.fields.len());
    let mut key = None;
    for field in &descriptor.schema.fields {
        let value = match object.get(&field.name) {
            Some(value) => json_field(field, value)?,
            None if field.nullable => RecordValue::Null,
            None => return Err(EngineError::Schema("missing non-nullable field")),
        };
        if value == RecordValue::Null && !field.nullable {
            return Err(EngineError::Schema("null non-nullable field"));
        }
        if field.key {
            key = Some(canonical_key_value(&value)?);
        }
        fields.push(RecordField {
            field_id: field.field_id,
            value_type: record_type(field.value_type),
            cardinality: record_cardinality(field.cardinality),
            value,
        });
    }
    let key = key.ok_or(EngineError::Schema("primary key missing"))?;
    if key.is_empty() || key.len() > MAX_PRIMARY_KEY_BYTES {
        return Err(EngineError::Schema("primary key size"));
    }
    Ok(PreparedDocument { fields, key })
}

fn prepare_typed(
    descriptor: &CollectionDescriptor,
    input_fields: &[DocumentField],
) -> Result<PreparedDocument, EngineError> {
    if input_fields.len() > descriptor.schema.fields.len() {
        return Err(EngineError::Schema("unknown document fields"));
    }
    let mut input = HashMap::with_capacity(input_fields.len());
    for field in input_fields {
        if field.name.is_empty() || input.insert(field.name.as_str(), &field.value).is_some() {
            return Err(EngineError::Schema(
                "typed field name is empty or duplicated",
            ));
        }
    }
    if input.keys().any(|name| {
        !descriptor
            .schema
            .fields
            .iter()
            .any(|field| field.name == **name)
    }) {
        return Err(EngineError::Schema("unknown document field"));
    }

    let mut fields = Vec::with_capacity(descriptor.schema.fields.len());
    let mut key = None;
    for field in &descriptor.schema.fields {
        let value = match input.get(field.name.as_str()) {
            Some(value) => typed_field(field, value)?,
            None if field.nullable => RecordValue::Null,
            None => return Err(EngineError::Schema("missing non-nullable field")),
        };
        if value == RecordValue::Null && !field.nullable {
            return Err(EngineError::Schema("null non-nullable field"));
        }
        if field.key {
            key = Some(canonical_key_value(&value)?);
        }
        fields.push(RecordField {
            field_id: field.field_id,
            value_type: record_type(field.value_type),
            cardinality: record_cardinality(field.cardinality),
            value,
        });
    }
    let key = key.ok_or(EngineError::Schema("primary key missing"))?;
    if key.is_empty() || key.len() > MAX_PRIMARY_KEY_BYTES {
        return Err(EngineError::Schema("primary key size"));
    }
    Ok(PreparedDocument { fields, key })
}

fn typed_field(field: &NormalizedField, value: &DocumentValue) -> Result<RecordValue, EngineError> {
    if matches!(value, DocumentValue::Null) {
        return Ok(RecordValue::Null);
    }
    let mismatch = || EngineError::TypeMismatch(field.name.clone());
    let value = match (field.cardinality, field.value_type, value) {
        (Cardinality::Scalar, ValueType::String, DocumentValue::String(value)) => {
            ensure_scalar_length(value.len())?;
            RecordValue::String(value.clone())
        }
        (Cardinality::Scalar, ValueType::Int64, DocumentValue::Int64(value)) => {
            RecordValue::Int64(*value)
        }
        (Cardinality::Scalar, ValueType::Float64, DocumentValue::Float64(value)) => {
            RecordValue::Float64(*value)
        }
        (Cardinality::Scalar, ValueType::Decimal, DocumentValue::Decimal(value)) => {
            RecordValue::Decimal(parse_decimal(
                value,
                field.precision.ok_or_else(mismatch)?,
                field.scale.ok_or_else(mismatch)?,
            )?)
        }
        (Cardinality::Scalar, ValueType::Date, DocumentValue::Date(value)) => {
            RecordValue::Date(parse_date(value)?)
        }
        (Cardinality::Scalar, ValueType::Timestamp, DocumentValue::Timestamp(value)) => {
            RecordValue::Timestamp(parse_timestamp(value)?)
        }
        (Cardinality::Scalar, ValueType::Boolean, DocumentValue::Boolean(value)) => {
            RecordValue::Boolean(*value)
        }
        (Cardinality::Scalar, ValueType::Bytes, DocumentValue::Bytes(value)) => {
            ensure_scalar_length(value.len())?;
            RecordValue::Bytes(value.clone())
        }
        (Cardinality::Array, ValueType::String, DocumentValue::StringArray(values)) => {
            ensure_array_length(values.len())?;
            for value in values {
                ensure_scalar_length(value.len())?;
            }
            RecordValue::StringArray(values.clone())
        }
        (Cardinality::Array, ValueType::Int64, DocumentValue::Int64Array(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::Int64Array(values.clone())
        }
        (Cardinality::Array, ValueType::Float64, DocumentValue::Float64Array(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::Float64Array(values.clone())
        }
        (Cardinality::Array, ValueType::Decimal, DocumentValue::DecimalArray(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::DecimalArray(
                values
                    .iter()
                    .map(|value| {
                        parse_decimal(
                            value,
                            field.precision.ok_or_else(mismatch)?,
                            field.scale.ok_or_else(mismatch)?,
                        )
                    })
                    .collect::<Result<_, _>>()?,
            )
        }
        (Cardinality::Array, ValueType::Date, DocumentValue::DateArray(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::DateArray(
                values
                    .iter()
                    .map(|value| parse_date(value))
                    .collect::<Result<_, _>>()?,
            )
        }
        (Cardinality::Array, ValueType::Timestamp, DocumentValue::TimestampArray(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::TimestampArray(
                values
                    .iter()
                    .map(|value| parse_timestamp(value))
                    .collect::<Result<_, _>>()?,
            )
        }
        (Cardinality::Array, ValueType::Boolean, DocumentValue::BooleanArray(values)) => {
            ensure_array_length(values.len())?;
            RecordValue::BooleanArray(values.clone())
        }
        (Cardinality::Array, ValueType::Bytes, DocumentValue::BytesArray(values)) => {
            ensure_array_length(values.len())?;
            for value in values {
                ensure_scalar_length(value.len())?;
            }
            RecordValue::BytesArray(values.clone())
        }
        _ => return Err(mismatch()),
    };
    Ok(value)
}

fn ensure_array_length(length: usize) -> Result<(), EngineError> {
    if length > MAX_ARRAY_ELEMENTS {
        Err(EngineError::Schema("array element count exceeds maximum"))
    } else {
        Ok(())
    }
}

fn json_field(field: &NormalizedField, value: &Value) -> Result<RecordValue, EngineError> {
    if value.is_null() {
        return Ok(RecordValue::Null);
    }
    if field.cardinality == Cardinality::Array {
        let values = value
            .as_array()
            .ok_or_else(|| EngineError::TypeMismatch(field.name.clone()))?;
        if values.len() > MAX_ARRAY_ELEMENTS || values.iter().any(Value::is_null) {
            return Err(EngineError::TypeMismatch(field.name.clone()));
        }
        return json_array(field, values);
    }
    json_scalar(field, value)
}

fn json_scalar(field: &NormalizedField, value: &Value) -> Result<RecordValue, EngineError> {
    let mismatch = || EngineError::TypeMismatch(field.name.clone());
    Ok(match field.value_type {
        ValueType::String => {
            let value = value.as_str().ok_or_else(mismatch)?;
            ensure_scalar_length(value.len())?;
            RecordValue::String(value.to_owned())
        }
        ValueType::Int64 => RecordValue::Int64(value.as_i64().ok_or_else(mismatch)?),
        ValueType::Float64 => RecordValue::Float64(json_float(value).ok_or_else(mismatch)?),
        ValueType::Decimal => RecordValue::Decimal(parse_decimal(
            value.as_str().ok_or_else(mismatch)?,
            field.precision.ok_or_else(mismatch)?,
            field.scale.ok_or_else(mismatch)?,
        )?),
        ValueType::Date => RecordValue::Date(parse_date(value.as_str().ok_or_else(mismatch)?)?),
        ValueType::Timestamp => {
            RecordValue::Timestamp(parse_timestamp(value.as_str().ok_or_else(mismatch)?)?)
        }
        ValueType::Boolean => RecordValue::Boolean(value.as_bool().ok_or_else(mismatch)?),
        ValueType::Bytes => {
            let decoded = BASE64
                .decode(value.as_str().ok_or_else(mismatch)?)
                .map_err(|_| mismatch())?;
            ensure_scalar_length(decoded.len())?;
            RecordValue::Bytes(decoded)
        }
    })
}

fn json_array(field: &NormalizedField, values: &[Value]) -> Result<RecordValue, EngineError> {
    let mismatch = || EngineError::TypeMismatch(field.name.clone());
    Ok(match field.value_type {
        ValueType::String => RecordValue::StringArray(
            values
                .iter()
                .map(|value| {
                    let value = value.as_str().ok_or_else(mismatch)?;
                    ensure_scalar_length(value.len())?;
                    Ok(value.to_owned())
                })
                .collect::<Result<_, EngineError>>()?,
        ),
        ValueType::Int64 => RecordValue::Int64Array(
            values
                .iter()
                .map(|value| value.as_i64().ok_or_else(mismatch))
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Float64 => RecordValue::Float64Array(
            values
                .iter()
                .map(|value| json_float(value).ok_or_else(mismatch))
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Decimal => RecordValue::DecimalArray(
            values
                .iter()
                .map(|value| {
                    parse_decimal(
                        value.as_str().ok_or_else(mismatch)?,
                        field.precision.ok_or_else(mismatch)?,
                        field.scale.ok_or_else(mismatch)?,
                    )
                })
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Date => RecordValue::DateArray(
            values
                .iter()
                .map(|value| parse_date(value.as_str().ok_or_else(mismatch)?))
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Timestamp => RecordValue::TimestampArray(
            values
                .iter()
                .map(|value| parse_timestamp(value.as_str().ok_or_else(mismatch)?))
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Boolean => RecordValue::BooleanArray(
            values
                .iter()
                .map(|value| value.as_bool().ok_or_else(mismatch))
                .collect::<Result<_, _>>()?,
        ),
        ValueType::Bytes => RecordValue::BytesArray(
            values
                .iter()
                .map(|value| {
                    let decoded = BASE64
                        .decode(value.as_str().ok_or_else(mismatch)?)
                        .map_err(|_| mismatch())?;
                    ensure_scalar_length(decoded.len())?;
                    Ok(decoded)
                })
                .collect::<Result<_, EngineError>>()?,
        ),
    })
}

/// Encodes a typed primary key using the collection's deterministic canonical key format.
pub fn encode_primary_key(
    descriptor: &CollectionDescriptor,
    key: &PrimaryKey,
) -> Result<Vec<u8>, EngineError> {
    Ok(canonical_primary_key(descriptor, key)?.as_bytes().to_vec())
}

enum CanonicalPrimaryKey<'a> {
    Borrowed(&'a [u8]),
    Int64([u8; size_of::<i64>()]),
}

impl CanonicalPrimaryKey<'_> {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Int64(bytes) => bytes,
        }
    }
}

fn canonical_primary_key<'a>(
    descriptor: &CollectionDescriptor,
    key: &'a PrimaryKey,
) -> Result<CanonicalPrimaryKey<'a>, EngineError> {
    let field = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .ok_or(EngineError::Schema("schema primary key missing"))?;
    let canonical = match (field.value_type, key) {
        (ValueType::String, PrimaryKey::String(value)) => {
            CanonicalPrimaryKey::Borrowed(value.as_bytes())
        }
        (ValueType::Int64, PrimaryKey::Int64(value)) => {
            CanonicalPrimaryKey::Int64(value.to_le_bytes())
        }
        (ValueType::Bytes, PrimaryKey::Bytes(value)) => CanonicalPrimaryKey::Borrowed(value),
        _ => return Err(EngineError::TypeMismatch(field.name.clone())),
    };
    let bytes = canonical.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_PRIMARY_KEY_BYTES {
        return Err(EngineError::Schema("primary key size"));
    }
    Ok(canonical)
}

fn canonical_key_value(value: &RecordValue) -> Result<Vec<u8>, EngineError> {
    match value {
        RecordValue::String(value) => Ok(value.as_bytes().to_vec()),
        RecordValue::Int64(value) => Ok(value.to_le_bytes().to_vec()),
        RecordValue::Bytes(value) => Ok(value.clone()),
        _ => Err(EngineError::Schema("invalid primary key value")),
    }
}

fn expiration_at(
    descriptor: &CollectionDescriptor,
    input: ExpirationInput,
    now: i64,
) -> Result<Option<i64>, EngineError> {
    let policy = descriptor.expiration;
    let explicit = !matches!(input, ExpirationInput::Default);
    if explicit && policy.document_override == DocumentOverride::Deny {
        return Err(EngineError::InvalidExpiration);
    }
    let requested = match input {
        ExpirationInput::Default => policy
            .default_ttl_seconds
            .map(|seconds| expiration_from_ttl(now, seconds))
            .transpose()?,
        ExpirationInput::TtlSeconds(seconds) => Some(expiration_from_ttl(now, seconds)?),
        ExpirationInput::ExpireAtUtcMicros(value) if value > now => Some(value),
        ExpirationInput::ExpireAtUtcMicros(_) => return Err(EngineError::InvalidExpiration),
    };
    if let (Some(expiration), Some(maximum)) = (requested, policy.max_ttl_seconds) {
        if expiration > expiration_from_ttl(now, maximum)? {
            return Err(EngineError::InvalidExpiration);
        }
    }
    if explicit && policy.document_override == DocumentOverride::ShortenOnly {
        if let Some(default) = policy.default_ttl_seconds {
            if requested.is_some_and(|expiration| {
                expiration_from_ttl(now, default).is_ok_and(|limit| expiration > limit)
            }) {
                return Err(EngineError::InvalidExpiration);
            }
        }
    }
    Ok(requested)
}

fn expiration_from_ttl(now: i64, seconds: u64) -> Result<i64, EngineError> {
    if seconds == 0 {
        return Err(EngineError::InvalidExpiration);
    }
    let micros = seconds
        .checked_mul(1_000_000)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or(EngineError::InvalidExpiration)?;
    now.checked_add(micros)
        .ok_or(EngineError::InvalidExpiration)
}

fn compile_projection<'a>(
    descriptor: &'a CollectionDescriptor,
    projection: &[String],
) -> Result<Vec<&'a NormalizedField>, EngineError> {
    if projection.is_empty() {
        return Ok(descriptor.schema.fields.iter().collect());
    }
    let selected = projection
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    if selected.len() != projection.len()
        || selected.iter().any(|name| {
            !descriptor
                .schema
                .fields
                .iter()
                .any(|field| field.name == **name)
        })
    {
        return Err(EngineError::Schema("invalid projection"));
    }
    let key_name = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .map(|field| field.name.as_str())
        .ok_or(EngineError::Schema("schema primary key missing"))?;
    Ok(descriptor
        .schema
        .fields
        .iter()
        .filter(|field| selected.contains(field.name.as_str()) || field.name == key_name)
        .collect())
}

fn record_fields_profiled(
    record: srotara_storage::RecordView<'_>,
    projection: &[&NormalizedField],
    mut trace: Option<&mut ReadPerformanceTrace>,
    timing_enabled: bool,
) -> Result<Vec<DocumentField>, EngineError> {
    let mut fields = Vec::with_capacity(projection.len());
    for field in projection {
        let decode_started = timing_enabled.then(Instant::now);
        let value = record
            .field(field.field_id)?
            .ok_or(EngineError::Schema("stored field missing"))?
            .decode()?;
        if let Some(trace) = trace.as_deref_mut() {
            trace.field_decode_ns = trace
                .field_decode_ns
                .saturating_add(elapsed_optional_ns(decode_started));
            trace.fields_decoded = trace.fields_decoded.saturating_add(1);
        }
        fields.push(DocumentField {
            name: field.name.clone(),
            value: document_value(field, value)?,
        });
    }
    Ok(fields)
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn elapsed_optional_ns(started: Option<Instant>) -> u64 {
    started.map_or(0, elapsed_ns)
}

fn document_value(
    field: &NormalizedField,
    value: RecordValue,
) -> Result<DocumentValue, EngineError> {
    if value == RecordValue::Null {
        return Ok(DocumentValue::Null);
    }
    if field.cardinality == Cardinality::Array {
        return Ok(match value {
            RecordValue::StringArray(values) => DocumentValue::StringArray(values),
            RecordValue::Int64Array(values) => DocumentValue::Int64Array(values),
            RecordValue::Float64Array(values) => DocumentValue::Float64Array(values),
            RecordValue::DecimalArray(values) => DocumentValue::DecimalArray(
                values
                    .into_iter()
                    .map(|value| format_decimal(value, field.scale.unwrap_or(0)))
                    .collect(),
            ),
            RecordValue::DateArray(values) => values
                .into_iter()
                .map(format_date)
                .collect::<Result<Vec<_>, _>>()
                .map(DocumentValue::DateArray)?,
            RecordValue::TimestampArray(values) => values
                .into_iter()
                .map(format_timestamp)
                .collect::<Result<Vec<_>, _>>()
                .map(DocumentValue::TimestampArray)?,
            RecordValue::BooleanArray(values) => DocumentValue::BooleanArray(values),
            RecordValue::BytesArray(values) => DocumentValue::BytesArray(values),
            _ => return Err(EngineError::Schema("stored array type mismatch")),
        });
    }
    Ok(match value {
        RecordValue::String(value) => DocumentValue::String(value),
        RecordValue::Int64(value) => DocumentValue::Int64(value),
        RecordValue::Float64(value) => DocumentValue::Float64(value),
        RecordValue::Decimal(value) => {
            DocumentValue::Decimal(format_decimal(value, field.scale.unwrap_or(0)))
        }
        RecordValue::Date(value) => DocumentValue::Date(format_date(value)?),
        RecordValue::Timestamp(value) => DocumentValue::Timestamp(format_timestamp(value)?),
        RecordValue::Boolean(value) => DocumentValue::Boolean(value),
        RecordValue::Bytes(value) => DocumentValue::Bytes(value),
        _ => return Err(EngineError::Schema("stored scalar type mismatch")),
    })
}

fn document_json_value(value: &DocumentValue) -> Result<Value, EngineError> {
    Ok(match value {
        DocumentValue::Null => Value::Null,
        DocumentValue::String(value)
        | DocumentValue::Decimal(value)
        | DocumentValue::Date(value)
        | DocumentValue::Timestamp(value) => Value::String(value.clone()),
        DocumentValue::Int64(value) => Value::Number(Number::from(*value)),
        DocumentValue::Float64(value) => float_json(*value),
        DocumentValue::Boolean(value) => Value::Bool(*value),
        DocumentValue::Bytes(value) => Value::String(BASE64.encode(value)),
        DocumentValue::StringArray(values)
        | DocumentValue::DecimalArray(values)
        | DocumentValue::DateArray(values)
        | DocumentValue::TimestampArray(values) => {
            Value::Array(values.iter().cloned().map(Value::String).collect())
        }
        DocumentValue::Int64Array(values) => Value::Array(
            values
                .iter()
                .copied()
                .map(Number::from)
                .map(Value::Number)
                .collect(),
        ),
        DocumentValue::Float64Array(values) => {
            Value::Array(values.iter().copied().map(float_json).collect())
        }
        DocumentValue::BooleanArray(values) => {
            Value::Array(values.iter().copied().map(Value::Bool).collect())
        }
        DocumentValue::BytesArray(values) => Value::Array(
            values
                .iter()
                .map(|value| Value::String(BASE64.encode(value)))
                .collect(),
        ),
    })
}

fn record_type(value: ValueType) -> RecordValueType {
    match value {
        ValueType::String => RecordValueType::String,
        ValueType::Int64 => RecordValueType::Int64,
        ValueType::Float64 => RecordValueType::Float64,
        ValueType::Decimal => RecordValueType::Decimal,
        ValueType::Date => RecordValueType::Date,
        ValueType::Timestamp => RecordValueType::Timestamp,
        ValueType::Boolean => RecordValueType::Boolean,
        ValueType::Bytes => RecordValueType::Bytes,
    }
}

fn record_cardinality(value: Cardinality) -> RecordCardinality {
    match value {
        Cardinality::Scalar => RecordCardinality::Scalar,
        Cardinality::Array => RecordCardinality::Array,
    }
}

fn parse_decimal(value: &str, precision: u16, scale: u16) -> Result<i128, EngineError> {
    let (negative, unsigned) = value
        .strip_prefix('-')
        .map_or((false, value), |rest| (true, rest));
    let mut parts = unsigned.split('.');
    let whole = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > usize::from(scale)
        || whole.trim_start_matches('0').len() + usize::from(scale) > usize::from(precision)
    {
        return Err(EngineError::Schema("invalid decimal"));
    }
    let mut digits = String::with_capacity(whole.len() + usize::from(scale));
    digits.push_str(whole);
    digits.push_str(fraction);
    digits.extend(std::iter::repeat_n(
        '0',
        usize::from(scale) - fraction.len(),
    ));
    let unscaled = digits
        .parse::<i128>()
        .map_err(|_| EngineError::Schema("decimal overflow"))?;
    Ok(if negative { -unscaled } else { unscaled })
}

fn format_decimal(value: i128, scale: u16) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let negative = value.is_negative();
    let mut digits = value.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if digits.len() <= scale {
        digits.insert_str(0, &"0".repeat(scale + 1 - digits.len()));
    }
    digits.insert(digits.len() - scale, '.');
    if negative {
        digits.insert(0, '-');
    }
    digits
}

fn parse_date(value: &str) -> Result<i32, EngineError> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| EngineError::Schema("invalid date"))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).ok_or(EngineError::Schema("date epoch"))?;
    i32::try_from((date - epoch).num_days()).map_err(|_| EngineError::Schema("date range"))
}

fn format_date(days: i32) -> Result<String, EngineError> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).ok_or(EngineError::Schema("date epoch"))?;
    epoch
        .checked_add_signed(Duration::days(i64::from(days)))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .ok_or(EngineError::Schema("date range"))
}

fn parse_timestamp(value: &str) -> Result<i64, EngineError> {
    DateTime::parse_from_rfc3339(value)
        .map(|timestamp| timestamp.timestamp_micros())
        .map_err(|_| EngineError::Schema("invalid timestamp"))
}

fn format_timestamp(micros: i64) -> Result<String, EngineError> {
    DateTime::<Utc>::from_timestamp_micros(micros)
        .map(|timestamp| timestamp.to_rfc3339_opts(SecondsFormat::Micros, true))
        .ok_or(EngineError::Schema("timestamp range"))
}

fn json_float(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| match value.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    })
}

fn float_json(value: f64) -> Value {
    Number::from_f64(value).map_or_else(
        || {
            Value::String(if value.is_nan() {
                "NaN".to_owned()
            } else if value.is_sign_positive() {
                "Infinity".to_owned()
            } else {
                "-Infinity".to_owned()
            })
        },
        Value::Number,
    )
}

fn ensure_scalar_length(length: usize) -> Result<(), EngineError> {
    if length > MAX_SCALAR_BYTES {
        Err(EngineError::Schema("scalar exceeds maximum bytes"))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use srotara_catalog::{
        CollectionDefinition, ExpirationPolicy, FieldDefinition, IndexDefinition, IndexType,
    };
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn sealed_document_router_binary_routes_disjoint_ranges_and_rejects_overlap() {
        let router = SealedDocumentRouter::from_ranges([(1, 10), (20, 29), (40, 49)]);
        assert_eq!(router.disjoint_candidate(1), Some(Some(0)));
        assert_eq!(router.disjoint_candidate(25), Some(Some(1)));
        assert_eq!(router.disjoint_candidate(35), Some(Some(2)));
        assert_eq!(router.disjoint_candidate(50), Some(None));

        let overlapping = SealedDocumentRouter::from_ranges([(1, 20), (10, 29)]);
        assert_eq!(overlapping.disjoint_candidate(15), None);
    }

    #[test]
    fn lazy_boolean_cursors_merge_intersect_exclude_and_deduplicate() {
        let owned = |ids: Vec<u64>| CandidatePlan {
            estimate: u64::try_from(ids.len()).unwrap_or(u64::MAX),
            cursor: Box::new(OwnedCandidateCursor::new(ids)),
        };
        let mut intersection = intersection_plan(
            vec![owned(vec![1, 3, 5, 7]), owned(vec![3, 4, 5, 8])],
            vec![owned(vec![5])],
        )
        .cursor;
        let mut work = CandidateWorkBudget::default();
        assert_eq!(
            intersection
                .next_at_or_after(1, &mut work)
                .expect("intersection"),
            Some(3)
        );
        assert_eq!(
            intersection
                .next_at_or_after(4, &mut work)
                .expect("excluded intersection"),
            None
        );

        let mut union = union_plan(vec![owned(vec![1, 3, 5]), owned(vec![1, 2, 5])]).cursor;
        let mut actual = Vec::new();
        let mut target = 1_u64;
        while let Some(candidate) = union.next_at_or_after(target, &mut work).expect("union") {
            actual.push(candidate);
            target = candidate.saturating_add(1);
        }
        assert_eq!(actual, vec![1, 2, 3, 5]);
    }

    #[test]
    fn point_read_canonical_keys_borrow_variable_bytes_and_stack_int64() {
        let root = tempdir().expect("root");
        let catalog = Catalog::open(root.path()).expect("catalog");
        catalog
            .create(&definition(), "create-string-keys")
            .expect("create string collection");
        let string_descriptor = catalog.get("Documents").expect("string descriptor");
        let string_key = PrimaryKey::String("borrowed-key".to_owned());
        let canonical = canonical_primary_key(&string_descriptor, &string_key).expect("string key");
        assert!(matches!(canonical, CanonicalPrimaryKey::Borrowed(_)));
        assert_eq!(canonical.as_bytes(), b"borrowed-key");
        let PrimaryKey::String(string_value) = &string_key else {
            unreachable!();
        };
        assert_eq!(
            canonical.as_bytes().as_ptr(),
            string_value.as_bytes().as_ptr()
        );

        let mut bytes_definition = definition();
        bytes_definition.name = "ByteDocuments".to_owned();
        bytes_definition.fields[0].value_type = ValueType::Bytes;
        catalog
            .create(&bytes_definition, "create-byte-keys")
            .expect("create byte collection");
        let bytes_descriptor = catalog.get("ByteDocuments").expect("byte descriptor");
        let bytes_key = PrimaryKey::Bytes(vec![0, 1, 2, 255]);
        let canonical = canonical_primary_key(&bytes_descriptor, &bytes_key).expect("byte key");
        assert!(matches!(canonical, CanonicalPrimaryKey::Borrowed(_)));
        assert_eq!(canonical.as_bytes(), [0, 1, 2, 255]);
        let PrimaryKey::Bytes(bytes_value) = &bytes_key else {
            unreachable!();
        };
        assert_eq!(canonical.as_bytes().as_ptr(), bytes_value.as_ptr());

        let mut integer_definition = definition();
        integer_definition.name = "IntegerDocuments".to_owned();
        integer_definition.fields[0].value_type = ValueType::Int64;
        catalog
            .create(&integer_definition, "create-integer-keys")
            .expect("create integer collection");
        let integer_descriptor = catalog.get("IntegerDocuments").expect("integer descriptor");
        let integer_key = PrimaryKey::Int64(-42);
        let canonical =
            canonical_primary_key(&integer_descriptor, &integer_key).expect("integer key");
        assert!(matches!(canonical, CanonicalPrimaryKey::Int64(_)));
        assert_eq!(canonical.as_bytes(), &(-42_i64).to_le_bytes());
    }

    fn definition() -> CollectionDefinition {
        CollectionDefinition {
            name: "Documents".to_owned(),
            schema_version: 1,
            expiration: ExpirationPolicy::default(),
            fields: vec![
                FieldDefinition {
                    name: "id".to_owned(),
                    value_type: ValueType::String,
                    cardinality: Cardinality::Scalar,
                    key: true,
                    index: None,
                    nullable: Some(false),
                    precision: None,
                    scale: None,
                },
                FieldDefinition {
                    name: "tags".to_owned(),
                    value_type: ValueType::String,
                    cardinality: Cardinality::Array,
                    key: false,
                    index: Some(IndexDefinition {
                        index_type: IndexType::String,
                    }),
                    nullable: Some(true),
                    precision: None,
                    scale: None,
                },
                FieldDefinition {
                    name: "amount".to_owned(),
                    value_type: ValueType::Decimal,
                    cardinality: Cardinality::Scalar,
                    key: false,
                    index: None,
                    nullable: Some(false),
                    precision: Some(18),
                    scale: Some(2),
                },
            ],
        }
    }

    #[test]
    fn put_replace_get_delete_and_restart() {
        let root = tempdir().expect("root");
        let catalog = Arc::new(Catalog::open(root.path()).expect("catalog"));
        catalog
            .create(&definition(), "create-documents")
            .expect("create");
        let config = EngineConfig {
            recovery_log_bytes: 1024 * 1024,
            primary_delta_bytes: 1024 * 1024,
            ..EngineConfig::default()
        };
        {
            let engine =
                DocumentEngine::open(root.path(), Arc::clone(&catalog), config).expect("engine");
            let inserted = engine
                .put_json(
                    "Documents",
                    br#"{"id":"a","tags":["x","x"],"amount":"12.30"}"#,
                    ExpirationInput::Default,
                )
                .expect("put");
            assert_eq!(inserted.metadata.document_id, 1);
            let replaced = engine
                .put_json(
                    "Documents",
                    br#"{"id":"a","tags":[],"amount":"13.00"}"#,
                    ExpirationInput::Default,
                )
                .expect("replace");
            assert!(replaced.metadata.replaced);
            assert_eq!(replaced.metadata.document_version, 2);
            engine.flush_all().expect("flush");
        }
        let engine = DocumentEngine::open(root.path(), catalog, config).expect("restart engine");
        let document = engine
            .get("Documents", &PrimaryKey::String("a".to_owned()), &[])
            .expect("get");
        assert_eq!(document.metadata.document_version, 2);
        assert!(
            engine
                .delete("Documents", &PrimaryKey::String("a".to_owned()))
                .expect("delete")
                .is_some()
        );
        assert!(matches!(
            engine.get("Documents", &PrimaryKey::String("a".to_owned()), &[]),
            Err(EngineError::DocumentNotFound)
        ));
    }

    #[test]
    fn flat_json_types_nullability_and_expiration_are_validated() {
        let root = tempdir().expect("root");
        let catalog = Arc::new(Catalog::open(root.path()).expect("catalog"));
        catalog
            .create(&definition(), "create-documents")
            .expect("create");
        let engine = DocumentEngine::open(
            root.path(),
            catalog,
            EngineConfig {
                recovery_log_bytes: 1024 * 1024,
                primary_delta_bytes: 1024 * 1024,
                ..EngineConfig::default()
            },
        )
        .expect("engine");
        assert!(matches!(
            engine.put_json(
                "Documents",
                br#"{"id":"a","amount":"1.00","nested":{"x":1}}"#,
                ExpirationInput::Default
            ),
            Err(EngineError::Schema(_))
        ));
        assert!(matches!(
            engine.put_json(
                "Documents",
                br#"{"id":"a","amount":1}"#,
                ExpirationInput::Default
            ),
            Err(EngineError::TypeMismatch(_))
        ));
        assert!(matches!(
            engine.put_json(
                "Documents",
                br#"{"id":"a","amount":"1.00"}"#,
                ExpirationInput::TtlSeconds(1)
            ),
            Err(EngineError::InvalidExpiration)
        ));
    }

    #[test]
    fn capacity_seals_to_immutable_mmaps_and_restart_reads_all_generations() {
        let root = tempdir().expect("root");
        let catalog = Arc::new(Catalog::open(root.path()).expect("catalog"));
        catalog
            .create(&definition(), "create-documents")
            .expect("create");
        let config = EngineConfig {
            recovery_log_bytes: 64 * 1024,
            primary_delta_bytes: 64 * 1024,
            ..EngineConfig::default()
        };
        {
            let engine =
                DocumentEngine::open(root.path(), Arc::clone(&catalog), config).expect("engine");
            for index in 0..180 {
                let json = format!(
                    r#"{{"id":"record-{index:04}","tags":["{}"],"amount":"1.00"}}"#,
                    "x".repeat(256)
                );
                engine
                    .put_json("Documents", json.as_bytes(), ExpirationInput::Default)
                    .expect("put across seal");
            }
            let status = engine.status("Documents").expect("status");
            assert!(status.generation > 1, "small generation must have sealed");
            let replaced = engine
                .put_json(
                    "Documents",
                    br#"{"id":"record-0000","tags":["updated"],"amount":"2.00"}"#,
                    ExpirationInput::Default,
                )
                .expect("replace sealed key");
            assert_eq!(replaced.metadata.document_id, 1);
            assert_eq!(replaced.metadata.document_version, 2);
            engine.flush_all().expect("flush");
        }
        let engine =
            DocumentEngine::open(root.path(), Arc::clone(&catalog), config).expect("restart");
        let before = engine.status("Documents").expect("before compaction");
        assert!(before.sealed_generations > 1);
        let compacted = engine
            .compact_collection("Documents")
            .expect("compact generations");
        assert!(compacted.input_generations > 1);
        assert_eq!(compacted.output_generations, 1);
        assert_eq!(compacted.live_documents, 180);
        assert!(compacted.bytes_reclaimed > 0);
        let after = engine.status("Documents").expect("after compaction");
        assert_eq!(after.sealed_generations, 1);
        assert_eq!(after.compactions_completed, 1);
        for index in [0, 1, 89, 179] {
            let document = engine
                .get(
                    "Documents",
                    &PrimaryKey::String(format!("record-{index:04}")),
                    &[],
                )
                .expect("read sealed generation");
            assert_eq!(
                document.metadata.document_version,
                if index == 0 { 2 } else { 1 }
            );
        }
        let original_tag = "x".repeat(256);
        let original = engine
            .query(
                "Documents",
                &Expression::Equals {
                    field: "tags".to_owned(),
                    value: QueryValue::String(original_tag),
                },
                &[],
                1_000,
            )
            .expect("query sealed posting with stale validation");
        assert_eq!(original.documents.len(), 179);
        assert!(original.explain.immutable_posting_lookups > 0);
        let updated = engine
            .query(
                "Documents",
                &Expression::And(vec![
                    Expression::Equals {
                        field: "tags".to_owned(),
                        value: QueryValue::String("updated".to_owned()),
                    },
                    Expression::Not(Box::new(Expression::Equals {
                        field: "tags".to_owned(),
                        value: QueryValue::String("missing".to_owned()),
                    })),
                ]),
                &[],
                100,
            )
            .expect("query mutable delta and boolean");
        assert_eq!(updated.documents.len(), 1);
        assert_eq!(
            serde_json::from_slice::<Value>(
                &updated.documents[0]
                    .to_json()
                    .expect("updated document JSON"),
            )
            .expect("json")
            .get("id"),
            Some(&Value::String("record-0000".to_owned()))
        );
        let inserted = engine
            .put_json(
                "Documents",
                br#"{"id":"after-restart","tags":[],"amount":"3.00"}"#,
                ExpirationInput::Default,
            )
            .expect("insert after restart");
        assert_eq!(inserted.metadata.document_id, 181);
        drop(engine);
        let reopened =
            DocumentEngine::open(root.path(), catalog, config).expect("compacted restart");
        assert_eq!(
            reopened
                .get(
                    "Documents",
                    &PrimaryKey::String("record-0000".to_owned()),
                    &[],
                )
                .expect("compacted get")
                .metadata
                .document_version,
            2
        );
    }

    #[test]
    fn sortable_encodings_preserve_numeric_order_and_normalize_zero() {
        let integers = [i64::MIN, -1, 0, 1, i64::MAX]
            .into_iter()
            .map(|value| {
                sortable_record_values(RecordValue::Int64(value)).expect("integer")[0].clone()
            })
            .collect::<Vec<_>>();
        assert!(integers.windows(2).all(|window| window[0] < window[1]));

        let decimals = [i128::MIN, -1, 0, 1, i128::MAX]
            .into_iter()
            .map(|value| {
                sortable_record_values(RecordValue::Decimal(value)).expect("decimal")[0].clone()
            })
            .collect::<Vec<_>>();
        assert!(decimals.windows(2).all(|window| window[0] < window[1]));

        let floats = [f64::NEG_INFINITY, -100.0, -0.0, 0.0, 100.0, f64::INFINITY]
            .into_iter()
            .map(|value| {
                sortable_record_values(RecordValue::Float64(value)).expect("float")[0].clone()
            })
            .collect::<Vec<_>>();
        assert!(floats.windows(2).all(|window| window[0] <= window[1]));
        assert_eq!(floats[2], floats[3]);
        assert!(matches!(
            sortable_record_values(RecordValue::Float64(f64::NAN)),
            Err(EngineError::Schema(_))
        ));
    }
}
