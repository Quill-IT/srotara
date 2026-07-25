//! Single-server document engine over mmap-native records, recovery logs, and primary deltas.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, Duration, NaiveDate, SecondsFormat, Utc};
use serde_json::{Map, Number, Value};
use srotara_catalog::{
    Cardinality, Catalog, CatalogError, CollectionDescriptor, DocumentOverride, NormalizedField,
    ValueType,
};
use srotara_index::{
    DocumentTable, DocumentTableBuilder, DocumentTableEntry, ImmutablePrimaryBuilder,
    MutablePrimaryDelta, PrimaryEntry, PrimaryError, PrimaryIndex, PrimaryRecordRef,
};
use srotara_storage::{
    MutationFrame, MutationOperation, RecordCardinality, RecordError, RecordField, RecordMetadata,
    RecordSegment, RecordSegmentBuilder, RecordSegmentError, RecordValue, RecordValueType,
    RecordView, RecoveryError, RecoveryLog, encode_record, parse_record,
};
use thiserror::Error;
use uuid::Uuid;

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

/// Mapped mutable-generation configuration.
#[derive(Clone, Copy, Debug)]
pub struct EngineConfig {
    /// Preallocated recovery-log generation bytes.
    pub recovery_log_bytes: usize,
    /// Preallocated mutable-primary generation bytes.
    pub primary_delta_bytes: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            recovery_log_bytes: 256 * 1024 * 1024,
            primary_delta_bytes: 256 * 1024 * 1024,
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

/// Public document and metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Document {
    /// Collection name.
    pub collection: String,
    /// Canonical JSON response.
    pub json: Vec<u8>,
    /// Metadata.
    pub metadata: DocumentMetadata,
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
    /// Stable primary structure is corrupt.
    #[error(transparent)]
    Primary(#[from] PrimaryError),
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
}

#[derive(Debug)]
struct CollectionStore {
    descriptor: CollectionDescriptor,
    directory: PathBuf,
    config: EngineConfig,
    state: RwLock<CollectionState>,
    next_document_id: AtomicU64,
    visible_sequence: AtomicU64,
    durable_sequence: AtomicU64,
    live_documents: AtomicU64,
    monotonic_wall_micros: AtomicI64,
    degraded_reason: Mutex<Option<String>>,
}

#[derive(Debug)]
struct CollectionState {
    log: RecoveryLog,
    primary: MutablePrimaryDelta,
    sealed: Vec<SealedGeneration>,
}

#[derive(Debug)]
struct SealedGeneration {
    primary: PrimaryIndex,
    documents: DocumentTable,
    records: RecordSegment,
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

impl DocumentEngine {
    /// Opens a multi-collection engine. Collection data opens lazily on first use.
    pub fn open(
        root: &Path,
        catalog: Arc<Catalog>,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        if config.recovery_log_bytes < 64 * 1024 || config.primary_delta_bytes < 64 * 1024 {
            return Err(EngineError::ResourceExhausted);
        }
        let engine = Self {
            root: root.to_path_buf(),
            catalog: Arc::clone(&catalog),
            config,
            collections: RwLock::new(HashMap::new()),
        };
        let mut token = None;
        loop {
            let page = catalog.list(1_000, token.as_deref())?;
            for descriptor in page.collections {
                let document_directory = root
                    .join("collections")
                    .join(descriptor.collection_id.simple().to_string())
                    .join("documents");
                if document_directory
                    .join("recovery-g00000000000000000001.srt")
                    .exists()
                {
                    let store = Arc::new(CollectionStore::open(root, descriptor.clone(), config)?);
                    engine
                        .collections
                        .write()
                        .map_err(|_| EngineError::Poisoned)?
                        .insert(descriptor.collection_id, store);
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

    /// Primary-key lookup through the mapped primary delta.
    pub fn get(
        &self,
        collection: &str,
        key: &PrimaryKey,
        projection: &[String],
    ) -> Result<Document, EngineError> {
        let store = self.collection(collection)?;
        let canonical_key = encode_primary_key(&store.descriptor, key)?;
        store.get(&canonical_key, projection)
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
        Ok(canonical
            .iter()
            .map(|key| store.get(key, projection))
            .collect())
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
            if let Err(error) = store.flush() {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Status for an opened or lazily recovered collection.
    pub fn status(&self, collection: &str) -> Result<CollectionStorageStatus, EngineError> {
        self.collection(collection)?.status()
    }

    fn collection(&self, name: &str) -> Result<Arc<CollectionStore>, EngineError> {
        let descriptor = self.catalog.get(name).map_err(|error| match error {
            CatalogError::NotFound => EngineError::CollectionNotFound,
            other => EngineError::Catalog(other),
        })?;
        if let Some(store) = self
            .collections
            .read()
            .map_err(|_| EngineError::Poisoned)?
            .get(&descriptor.collection_id)
            .cloned()
        {
            return Ok(store);
        }
        let opened = Arc::new(CollectionStore::open(
            &self.root,
            descriptor.clone(),
            self.config,
        )?);
        let mut collections = self
            .collections
            .write()
            .map_err(|_| EngineError::Poisoned)?;
        Ok(Arc::clone(
            collections
                .entry(descriptor.collection_id)
                .or_insert(opened),
        ))
    }
}

impl CollectionStore {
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
        let generations = recovery_generations(&directory)?;
        let generation = generations.last().copied().unwrap_or(1);
        // A sealed output is committed only when the following recovery generation exists.
        // Therefore files bearing the current recovery generation are safely rebuildable orphans.
        for kind in ["records", "primary", "documents"] {
            let orphan = immutable_path(&directory, kind, generation);
            if orphan.exists() {
                fs::remove_file(orphan)?;
            }
        }
        let mut sealed = Vec::new();
        for sealed_generation in 1..generation {
            let record_path = immutable_path(&directory, "records", sealed_generation);
            let primary_path = immutable_path(&directory, "primary", sealed_generation);
            let document_path = immutable_path(&directory, "documents", sealed_generation);
            let present = [
                record_path.exists(),
                primary_path.exists(),
                document_path.exists(),
            ];
            if present.iter().any(|value| *value) && !present.iter().all(|value| *value) {
                return Err(EngineError::Primary(PrimaryError::Corrupt(
                    "incomplete sealed generation",
                )));
            }
            if present.iter().all(|value| *value) {
                sealed.push(SealedGeneration {
                    primary: PrimaryIndex::open(&primary_path)?,
                    documents: DocumentTable::open(&document_path)?,
                    records: RecordSegment::open(&record_path)?,
                });
            }
        }
        let log_path = recovery_path(&directory, generation);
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
        let mut live_delta = 0_i64;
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
            if frame.operation == MutationOperation::Put {
                live_delta = live_delta.saturating_add(1);
            }
            Ok(())
        })?;
        primary.flush()?;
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
        Ok(Self {
            descriptor,
            directory,
            config,
            state: RwLock::new(CollectionState {
                log,
                primary,
                sealed,
            }),
            next_document_id: AtomicU64::new(maximum_document_id.saturating_add(1).max(1)),
            visible_sequence: AtomicU64::new(recovered_sequence),
            durable_sequence: AtomicU64::new(recovered_sequence),
            live_documents: AtomicU64::new(live),
            monotonic_wall_micros: AtomicI64::new(Utc::now().timestamp_micros()),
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
        let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
        self.ensure_writable()?;
        let existing = state.resolve(&prepared.key)?;
        let existing_metadata = existing.map(|entry| state.metadata(entry)).transpose()?;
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
        self.ensure_capacity(&mut state, &prepared.key, record.len())?;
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
        state.primary.upsert(
            &prepared.key,
            document_id,
            PrimaryRecordRef {
                file_generation: log_generation,
                record_offset: location.record_offset,
                record_length: location.record_length,
                schema_version: metadata.schema_version,
                document_version,
                commit_sequence,
                effective_expiration_utc_micros: effective_expiration,
                tombstone: false,
            },
        )?;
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

    fn get(&self, key: &[u8], projection: &[String]) -> Result<Document, EngineError> {
        self.get_internal(key, projection, false)
    }

    fn get_internal(
        &self,
        key: &[u8],
        projection: &[String],
        replaced: bool,
    ) -> Result<Document, EngineError> {
        let state = self.state.read().map_err(|_| EngineError::Poisoned)?;
        let entry = state.resolve(key)?.ok_or(EngineError::DocumentNotFound)?;
        let metadata = state.metadata(entry)?;
        let visible = self.visible_sequence.load(Ordering::Acquire);
        if metadata.tombstone
            || metadata.commit_sequence > visible
            || metadata
                .effective_expiration_utc_micros
                .is_some_and(|expiration| self.now_micros() >= expiration)
        {
            return Err(EngineError::DocumentNotFound);
        }
        let view = state.record(entry)?;
        let document_id = metadata.document_id;
        let json = record_json(&self.descriptor, view, projection)?;
        Ok(Document {
            collection: self.descriptor.name.clone(),
            json,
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

    fn delete(&self, key: &[u8]) -> Result<Option<DocumentMetadata>, EngineError> {
        let mut state = self.state.write().map_err(|_| EngineError::Poisoned)?;
        self.ensure_writable()?;
        let Some(existing) = state.resolve(key)? else {
            return Ok(None);
        };
        let existing_metadata = state.metadata(existing)?;
        if existing_metadata.tombstone
            || existing_metadata
                .effective_expiration_utc_micros
                .is_some_and(|expiration| self.now_micros() >= expiration)
        {
            return Ok(None);
        }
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
        self.ensure_capacity(&mut state, key, record.len())?;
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
        state.primary.upsert(
            key,
            existing_metadata.document_id,
            PrimaryRecordRef {
                file_generation: log_generation,
                record_offset: location.record_offset,
                record_length: location.record_length,
                schema_version: metadata.schema_version,
                document_version,
                commit_sequence,
                effective_expiration_utc_micros: None,
                tombstone: true,
            },
        )?;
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
            })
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
    ) -> Result<(), EngineError> {
        if state.log.can_append(key.len(), record_length) && state.primary.can_upsert(key).is_ok() {
            return Ok(());
        }
        self.seal(state)?;
        if state.log.can_append(key.len(), record_length) && state.primary.can_upsert(key).is_ok() {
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
        for path in [&record_path, &primary_path, &document_path] {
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
        let documents = DocumentTable::open(&document_path)?;
        let records = RecordSegment::open(&record_path)?;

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
        state.sealed.push(SealedGeneration {
            primary,
            documents,
            records,
        });
        state.log = next_log;
        state.primary = next_delta;
        self.durable_sequence
            .store(maximum_sequence, Ordering::Release);
        Ok(())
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
            degraded_reason: self
                .degraded_reason
                .lock()
                .map_err(|_| EngineError::Poisoned)?
                .clone(),
        })
    }

    fn ensure_writable(&self) -> Result<(), EngineError> {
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

    fn now_micros(&self) -> i64 {
        let wall = Utc::now().timestamp_micros();
        self.monotonic_wall_micros
            .fetch_max(wall, Ordering::AcqRel)
            .max(wall)
    }
}

impl CollectionState {
    fn resolve(&self, key: &[u8]) -> Result<Option<ResolvedEntry>, EngineError> {
        if let Some(entry) = self.primary.lookup(key)? {
            return Ok(Some(ResolvedEntry::Mutable(entry)));
        }
        for (sealed_index, sealed) in self.sealed.iter().enumerate().rev() {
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
                return Ok(Some(ResolvedEntry::Sealed {
                    sealed_index,
                    document_id,
                    reference,
                }));
            }
        }
        Ok(None)
    }

    fn metadata(&self, entry: ResolvedEntry) -> Result<RecordMetadata, EngineError> {
        Ok(self.record(entry)?.metadata())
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
}

fn recovery_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("recovery-g{generation:020}.srt"))
}

fn immutable_path(directory: &Path, kind: &str, generation: u64) -> PathBuf {
    directory.join(format!("{kind}-g{generation:020}.srt"))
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
    for (index, generation) in generations.iter().copied().enumerate() {
        if generation
            != u64::try_from(index)
                .map_err(|_| EngineError::ResourceExhausted)?
                .saturating_add(1)
        {
            return Err(EngineError::Recovery(RecoveryError::Corrupt(
                "non-contiguous recovery generations",
            )));
        }
    }
    Ok(generations)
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
        .saturating_add(state.primary.mapped_bytes());
    let sealed = state.sealed.iter().fold(0_usize, |total, value| {
        total
            .saturating_add(value.primary.mapped_bytes())
            .saturating_add(value.documents.mapped_bytes())
            .saturating_add(value.records.mapped_bytes())
    });
    u64::try_from(mutable.saturating_add(sealed)).unwrap_or(u64::MAX)
}

fn align8(value: usize) -> Option<usize> {
    value.checked_add(7).map(|candidate| candidate & !7)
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

fn encode_primary_key(
    descriptor: &CollectionDescriptor,
    key: &PrimaryKey,
) -> Result<Vec<u8>, EngineError> {
    let field = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .ok_or(EngineError::Schema("schema primary key missing"))?;
    let bytes = match (field.value_type, key) {
        (ValueType::String, PrimaryKey::String(value)) => value.as_bytes().to_vec(),
        (ValueType::Int64, PrimaryKey::Int64(value)) => value.to_le_bytes().to_vec(),
        (ValueType::Bytes, PrimaryKey::Bytes(value)) => value.clone(),
        _ => return Err(EngineError::TypeMismatch(field.name.clone())),
    };
    if bytes.is_empty() || bytes.len() > MAX_PRIMARY_KEY_BYTES {
        return Err(EngineError::Schema("primary key size"));
    }
    Ok(bytes)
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

fn record_json(
    descriptor: &CollectionDescriptor,
    record: srotara_storage::RecordView<'_>,
    projection: &[String],
) -> Result<Vec<u8>, EngineError> {
    let selected = if projection.is_empty() {
        None
    } else {
        let names = projection
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        if names.len() != projection.len()
            || names.iter().any(|name| {
                !descriptor
                    .schema
                    .fields
                    .iter()
                    .any(|field| field.name == **name)
            })
        {
            return Err(EngineError::Schema("invalid projection"));
        }
        Some(names)
    };
    let key_name = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .map(|field| field.name.as_str())
        .ok_or(EngineError::Schema("schema primary key missing"))?;
    let mut object = Map::new();
    for field in &descriptor.schema.fields {
        if selected
            .as_ref()
            .is_some_and(|names| !names.contains(field.name.as_str()) && field.name != key_name)
        {
            continue;
        }
        let value = record
            .field(field.field_id)?
            .ok_or(EngineError::Schema("stored field missing"))?
            .decode()?;
        object.insert(field.name.clone(), json_value(field, value)?);
    }
    serde_json::to_vec(&Value::Object(object)).map_err(|_| EngineError::Schema("JSON response"))
}

fn json_value(field: &NormalizedField, value: RecordValue) -> Result<Value, EngineError> {
    if value == RecordValue::Null {
        return Ok(Value::Null);
    }
    if field.cardinality == Cardinality::Array {
        let values = match value {
            RecordValue::StringArray(values) => values.into_iter().map(Value::String).collect(),
            RecordValue::Int64Array(values) => values
                .into_iter()
                .map(|value| Value::Number(Number::from(value)))
                .collect(),
            RecordValue::Float64Array(values) => values.into_iter().map(float_json).collect(),
            RecordValue::DecimalArray(values) => values
                .into_iter()
                .map(|value| Value::String(format_decimal(value, field.scale.unwrap_or(0))))
                .collect(),
            RecordValue::DateArray(values) => values
                .into_iter()
                .map(|value| format_date(value).map(Value::String))
                .collect::<Result<_, _>>()?,
            RecordValue::TimestampArray(values) => values
                .into_iter()
                .map(|value| format_timestamp(value).map(Value::String))
                .collect::<Result<_, _>>()?,
            RecordValue::BooleanArray(values) => values.into_iter().map(Value::Bool).collect(),
            RecordValue::BytesArray(values) => values
                .into_iter()
                .map(|value| Value::String(BASE64.encode(value)))
                .collect(),
            _ => return Err(EngineError::Schema("stored array type mismatch")),
        };
        return Ok(Value::Array(values));
    }
    Ok(match value {
        RecordValue::String(value) => Value::String(value),
        RecordValue::Int64(value) => Value::Number(Number::from(value)),
        RecordValue::Float64(value) => float_json(value),
        RecordValue::Decimal(value) => {
            Value::String(format_decimal(value, field.scale.unwrap_or(0)))
        }
        RecordValue::Date(value) => Value::String(format_date(value)?),
        RecordValue::Timestamp(value) => Value::String(format_timestamp(value)?),
        RecordValue::Boolean(value) => Value::Bool(value),
        RecordValue::Bytes(value) => Value::String(BASE64.encode(value)),
        _ => return Err(EngineError::Schema("stored scalar type mismatch")),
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
        let engine = DocumentEngine::open(root.path(), catalog, config).expect("restart");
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
        let inserted = engine
            .put_json(
                "Documents",
                br#"{"id":"after-restart","tags":[],"amount":"3.00"}"#,
                ExpirationInput::Default,
            )
            .expect("insert after restart");
        assert_eq!(inserted.metadata.document_id, 181);
    }
}
