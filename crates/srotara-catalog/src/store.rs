use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use sha2::{Digest, Sha256};
use srotara_storage::{StorageError, publish_atomic};
use thiserror::Error;
use uuid::Uuid;

use crate::codec::{
    CatalogSnapshot, CodecError, PersistedOperation, PersistedOperationKind,
    PersistedOperationState, build_catalog_image, build_manifest_image, manifest_digest,
    validate_manifest,
};
use crate::model::{
    CollectionDefinition, CollectionDescriptor, ExpirationPolicy, SchemaError,
    validate_collection_name,
};

const MAX_PAGE_SIZE: usize = 1_000;
const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;
const MAX_OPERATION_RECEIPTS: usize = 4_096;

/// Persistent catalog and all collection manifests.
#[derive(Debug)]
pub struct Catalog {
    root: PathBuf,
    catalog_dir: PathBuf,
    collections_dir: PathBuf,
    read_view: RwLock<Arc<CatalogSnapshot>>,
    state: RwLock<CatalogState>,
}

#[derive(Debug)]
struct CatalogState {
    snapshot: Arc<CatalogSnapshot>,
    manifest_file_bytes: u64,
    operations: HashMap<String, CollectionOperation>,
    operation_receipts: Vec<PersistedOperation>,
}

/// Stable page of collection descriptors.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogPage {
    /// Catalog generation used by this page.
    pub generation: u64,
    /// Decoded descriptors in stable case-folded-name order.
    pub collections: Vec<CollectionDescriptor>,
    /// Opaque bounded continuation token.
    pub next_page_token: Option<String>,
}

/// Catalog-wide status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogStatus {
    /// Active generation.
    pub generation: u64,
    /// Visible collection count.
    pub collection_count: u64,
}

/// Per-collection status surface.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionStatus {
    /// Stable collection ID.
    pub collection_id: Uuid,
    /// User-facing name.
    pub name: String,
    /// Ready only after referenced manifest validation.
    pub ready: bool,
    /// Active manifest generation.
    pub manifest_generation: u64,
    /// Current configuration version.
    pub config_version: u64,
    /// Visible logical commit sequence; zero before Phase 2.
    pub visible_sequence: u64,
    /// Durable logical commit sequence; zero before Phase 2.
    pub durable_sequence: u64,
    /// Mutable segment state.
    pub mutable_segment_state: &'static str,
    /// Index state.
    pub index_state: &'static str,
    /// Files awaiting safe reclamation.
    pub pending_reclamation: u64,
    /// Degraded reason, absent when ready.
    pub degraded_reason: Option<String>,
}

/// Server storage status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageStatus {
    /// Active catalog generation.
    pub catalog_generation: u64,
    /// Visible collection count.
    pub collection_count: u64,
    /// Total mapped catalog and manifest bytes validated at startup/publication.
    pub mapped_bytes: u64,
    /// Approximate mapped file handle count.
    pub mapped_file_count: u64,
    /// Total bytes in active manifest files validated on open.
    pub active_manifest_file_bytes: u64,
    /// Storage-format version.
    pub storage_format_version: u32,
    /// Cache durability contract.
    pub durability_mode: &'static str,
}

/// State of an asynchronous administration operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationState {
    /// Accepted but not complete.
    Pending,
    /// Complete and visible.
    Completed,
    /// Logical change completed but file reclamation will be retried.
    PendingReclamation,
    /// Failed without partial logical publication.
    Failed,
}

/// Observable collection operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionOperation {
    /// Stable operation ID.
    pub operation_id: String,
    /// Operation state.
    pub state: OperationState,
    /// Collection name.
    pub collection_name: String,
    /// Safe diagnostic message.
    pub message: String,
}

/// YAML reconciliation summary.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReconcileReport {
    /// Collections created.
    pub created: Vec<String>,
    /// Expiration policies updated.
    pub updated: Vec<String>,
    /// Definitions already identical.
    pub unchanged: Vec<String>,
    /// Conflicting existing names left unchanged.
    pub conflicts: Vec<String>,
}

/// Catalog validation, persistence, and concurrency failure.
#[derive(Debug, Error)]
pub enum CatalogError {
    /// Filesystem operation failed.
    #[error("catalog I/O operation failed: {0}")]
    Io(#[from] std::io::Error),
    /// Schema or collection definition failed validation.
    #[error(transparent)]
    Schema(#[from] SchemaError),
    /// A published mapped file was corrupt or incompatible.
    #[error("catalog format validation failed: {0}")]
    Format(String),
    /// Existing collection has a different descriptor or request identity.
    #[error("collection already exists")]
    AlreadyExists,
    /// Requested collection does not exist.
    #[error("collection not found")]
    NotFound,
    /// Expected expiration configuration version was stale.
    #[error("collection configuration version conflict")]
    ConfigVersionConflict,
    /// Idempotency key is empty, oversized, or contains unsafe bytes.
    #[error("idempotency key must be 1-128 ASCII letters, digits, '.', '_', ':' or '-'")]
    InvalidIdempotencyKey,
    /// An idempotency key was previously used for another mutation.
    #[error("idempotency key was already used for a different mutation")]
    IdempotencyConflict,
    /// Cursor is malformed or bound to another generation.
    #[error("invalid or stale catalog page token")]
    InvalidPageToken,
    /// Requested page size is outside the public bound.
    #[error("page size must be between 1 and 1000")]
    InvalidPageSize,
    /// Internal lock was poisoned by a panic.
    #[error("catalog state lock is poisoned")]
    Poisoned,
}

impl From<CodecError> for CatalogError {
    fn from(error: CodecError) -> Self {
        Self::Format(error.to_string())
    }
}

impl From<StorageError> for CatalogError {
    fn from(error: StorageError) -> Self {
        Self::Format(error.to_string())
    }
}

impl Catalog {
    /// Opens or creates a catalog, maps the highest generation, and validates every active
    /// collection manifest before returning.
    pub fn open(root: &Path) -> Result<Self, CatalogError> {
        create_directory(root)?;
        let catalog_dir = root.join("catalog");
        let collections_dir = root.join("collections");
        create_directory(&catalog_dir)?;
        create_directory(&collections_dir)?;

        let generations = catalog_generations(&catalog_dir)?;
        let active_path = if let Some((_, path)) = generations.last() {
            path.clone()
        } else {
            let path = catalog_path(&catalog_dir, 1);
            let image = build_catalog_image(1, &[], &[])?;
            publish_atomic(&path, &image)?;
            path
        };
        let snapshot = Arc::new(CatalogSnapshot::open(&active_path)?);
        let manifest_file_bytes = validate_active_manifests(&collections_dir, &snapshot.all()?)?;
        let operation_receipts = snapshot.operations()?;
        let operations = operation_receipts
            .iter()
            .map(|receipt| {
                let operation = receipt_to_operation(receipt);
                (operation.operation_id.clone(), operation)
            })
            .collect();
        Ok(Self {
            root: root.to_path_buf(),
            catalog_dir,
            collections_dir,
            read_view: RwLock::new(Arc::clone(&snapshot)),
            state: RwLock::new(CatalogState {
                snapshot,
                manifest_file_bytes,
                operations,
                operation_receipts,
            }),
        })
    }

    /// Reconciles a completely validated YAML bootstrap set in one catalog generation.
    pub fn reconcile(
        &self,
        definitions: &[CollectionDefinition],
    ) -> Result<ReconcileReport, CatalogError> {
        let mut folded_names = BTreeSet::new();
        let mut normalized = Vec::with_capacity(definitions.len());
        for definition in definitions {
            let schema = definition.normalize()?;
            let folded = definition.name.to_ascii_lowercase();
            if !folded_names.insert(folded) {
                return Err(SchemaError::InvalidCollectionName.into());
            }
            normalized.push((definition, schema));
        }

        let mut state = self.write_state()?;
        let mut descriptors = state.snapshot.all()?;
        let mut report = ReconcileReport::default();
        let mut changed = false;
        for (definition, schema) in normalized {
            if let Some(position) = descriptors
                .iter()
                .position(|value| value.name.eq_ignore_ascii_case(&definition.name))
            {
                let existing = &descriptors[position];
                if existing.name != definition.name
                    || existing.schema.fingerprint != schema.fingerprint
                {
                    report.conflicts.push(definition.name.clone());
                    continue;
                }
                if existing.expiration == definition.expiration {
                    report.unchanged.push(definition.name.clone());
                    continue;
                }
                let mut updated = existing.clone();
                updated.config_version = updated
                    .config_version
                    .checked_add(1)
                    .ok_or_else(|| CatalogError::Format("configuration overflow".to_owned()))?;
                updated.manifest_generation =
                    updated.manifest_generation.checked_add(1).ok_or_else(|| {
                        CatalogError::Format("manifest generation overflow".to_owned())
                    })?;
                updated.expiration = definition.expiration;
                publish_manifest(&self.collections_dir, &mut updated)?;
                descriptors[position] = updated;
                report.updated.push(definition.name.clone());
                changed = true;
            } else {
                let mut descriptor = CollectionDescriptor {
                    collection_id: Uuid::new_v4(),
                    name: definition.name.clone(),
                    schema,
                    config_version: 1,
                    expiration: definition.expiration,
                    manifest_generation: 1,
                    manifest_digest: [0; 32],
                    create_idempotency_key: format!("yaml:{}", definition.name),
                };
                publish_manifest(&self.collections_dir, &mut descriptor)?;
                descriptors.push(descriptor);
                report.created.push(definition.name.clone());
                changed = true;
            }
        }
        if changed {
            self.publish_catalog_locked(&mut state, &descriptors)?;
        }
        Ok(report)
    }

    /// Creates one collection through the administration API.
    pub fn create(
        &self,
        definition: &CollectionDefinition,
        idempotency_key: &str,
    ) -> Result<CollectionDescriptor, CatalogError> {
        validate_idempotency_key(idempotency_key)?;
        let schema = definition.normalize()?;
        let mut state = self.write_state()?;
        let mut descriptors = state.snapshot.all()?;
        if state.operation_receipts.iter().any(|receipt| {
            receipt.idempotency_key == idempotency_key
                || (receipt.kind == PersistedOperationKind::Delete
                    && receipt.collection_name == definition.name
                    && receipt.prior_create_idempotency_key == idempotency_key)
        }) {
            return Err(CatalogError::IdempotencyConflict);
        }
        if let Some(existing) = descriptors
            .iter()
            .find(|descriptor| descriptor.name.eq_ignore_ascii_case(&definition.name))
        {
            if existing.name == definition.name
                && existing.schema.fingerprint == schema.fingerprint
                && existing.expiration == definition.expiration
                && existing.create_idempotency_key == idempotency_key
            {
                return Ok(existing.clone());
            }
            return Err(CatalogError::AlreadyExists);
        }
        if descriptors
            .iter()
            .any(|descriptor| descriptor.create_idempotency_key == idempotency_key)
        {
            return Err(CatalogError::IdempotencyConflict);
        }

        let mut descriptor = CollectionDescriptor {
            collection_id: Uuid::new_v4(),
            name: definition.name.clone(),
            schema,
            config_version: 1,
            expiration: definition.expiration,
            manifest_generation: 1,
            manifest_digest: [0; 32],
            create_idempotency_key: idempotency_key.to_owned(),
        };
        publish_manifest(&self.collections_dir, &mut descriptor)?;
        descriptors.push(descriptor.clone());
        self.publish_catalog_locked(&mut state, &descriptors)?;
        Ok(descriptor)
    }

    /// Returns a collection by its case-sensitive public name.
    pub fn get(&self, name: &str) -> Result<CollectionDescriptor, CatalogError> {
        self.get_versioned(name).map(|(_, descriptor)| descriptor)
    }

    /// Returns the mapped catalog generation and one collection from the same pinned read view.
    pub fn get_versioned(&self, name: &str) -> Result<(u64, CollectionDescriptor), CatalogError> {
        validate_collection_name(name)?;
        let snapshot = self.read_view()?;
        let generation = snapshot.generation();
        let descriptor = snapshot
            .find(name)?
            .filter(|descriptor| descriptor.name == name)
            .ok_or(CatalogError::NotFound)?;
        Ok((generation, descriptor))
    }

    /// Checks a cached descriptor generation against the current mapped catalog view.
    pub fn generation_is_current(&self, generation: u64) -> Result<bool, CatalogError> {
        Ok(self.read_view()?.generation() == generation)
    }

    /// Returns one bounded stable page.
    pub fn list(
        &self,
        page_size: usize,
        page_token: Option<&str>,
    ) -> Result<CatalogPage, CatalogError> {
        if !(1..=MAX_PAGE_SIZE).contains(&page_size) {
            return Err(CatalogError::InvalidPageSize);
        }
        let snapshot = self.read_view()?;
        let generation = snapshot.generation();
        let start = match page_token {
            Some(token) => parse_page_token(token, generation)?,
            None => 0,
        };
        if start > snapshot.count() {
            return Err(CatalogError::InvalidPageToken);
        }
        let collections = snapshot.page(start, page_size)?;
        let next = start.saturating_add(collections.len());
        let next_page_token = (next < snapshot.count()).then(|| format!("{generation}:{next}"));
        Ok(CatalogPage {
            generation,
            collections,
            next_page_token,
        })
    }

    /// Replaces only the expiration policy using optimistic configuration versioning.
    pub fn update_expiration(
        &self,
        name: &str,
        expected_config_version: u64,
        expiration: ExpirationPolicy,
        idempotency_key: &str,
    ) -> Result<CollectionDescriptor, CatalogError> {
        validate_idempotency_key(idempotency_key)?;
        expiration.validate()?;
        let request_digest = update_expiration_digest(name, expected_config_version, expiration);
        let mut state = self.write_state()?;
        if let Some(receipt) = state
            .operation_receipts
            .iter()
            .find(|receipt| receipt.idempotency_key == idempotency_key)
        {
            if receipt.kind != PersistedOperationKind::UpdateExpiration
                || receipt.collection_name != name
                || receipt.request_digest != request_digest
            {
                return Err(CatalogError::IdempotencyConflict);
            }
            return state
                .snapshot
                .find(name)?
                .filter(|descriptor| descriptor.name == name)
                .ok_or(CatalogError::NotFound);
        }
        let mut descriptors = state.snapshot.all()?;
        let position = descriptors
            .iter()
            .position(|value| value.name == name)
            .ok_or(CatalogError::NotFound)?;
        if descriptors[position].config_version != expected_config_version {
            return Err(CatalogError::ConfigVersionConflict);
        }
        let mut updated = descriptors[position].clone();
        updated.config_version = updated
            .config_version
            .checked_add(1)
            .ok_or_else(|| CatalogError::Format("configuration overflow".to_owned()))?;
        updated.manifest_generation = updated
            .manifest_generation
            .checked_add(1)
            .ok_or_else(|| CatalogError::Format("manifest generation overflow".to_owned()))?;
        updated.expiration = expiration;
        publish_manifest(&self.collections_dir, &mut updated)?;
        descriptors[position] = updated.clone();
        let receipt = PersistedOperation {
            idempotency_key: idempotency_key.to_owned(),
            operation_id: Uuid::new_v4().to_string(),
            collection_name: name.to_owned(),
            prior_create_idempotency_key: String::new(),
            collection_id: updated.collection_id,
            request_digest,
            kind: PersistedOperationKind::UpdateExpiration,
            state: PersistedOperationState::Completed,
            message: "collection expiration updated".to_owned(),
        };
        let receipt_id = receipt.operation_id.clone();
        let evicted = push_operation_receipt(&mut state, receipt);
        if let Err(error) = self.publish_catalog_locked(&mut state, &descriptors) {
            state.operation_receipts.pop();
            state.operations.remove(&receipt_id);
            restore_evicted_receipt(&mut state, evicted);
            return Err(error);
        }
        Ok(updated)
    }

    /// Deletes an empty Phase 1 collection and returns an observable operation.
    pub fn delete(
        &self,
        name: &str,
        idempotency_key: &str,
    ) -> Result<CollectionOperation, CatalogError> {
        validate_idempotency_key(idempotency_key)?;
        let request_digest = delete_digest(name);
        let mut state = self.write_state()?;
        if let Some(position) = state
            .operation_receipts
            .iter()
            .position(|receipt| receipt.idempotency_key == idempotency_key)
        {
            if state.operation_receipts[position].kind != PersistedOperationKind::Delete
                || state.operation_receipts[position].collection_name != name
                || state.operation_receipts[position].request_digest != request_digest
            {
                return Err(CatalogError::IdempotencyConflict);
            }
            if state.operation_receipts[position].state
                == PersistedOperationState::PendingReclamation
            {
                let previous_state = state.operation_receipts[position].state;
                complete_reclamation(&self.collections_dir, &mut state, position)?;
                if state.operation_receipts[position].state != previous_state {
                    let descriptors = state.snapshot.all()?;
                    self.publish_catalog_locked(&mut state, &descriptors)?;
                    let operation = receipt_to_operation(&state.operation_receipts[position]);
                    state
                        .operations
                        .insert(operation.operation_id.clone(), operation);
                }
            }
            return Ok(receipt_to_operation(&state.operation_receipts[position]));
        }
        let mut descriptors = state.snapshot.all()?;
        let position = descriptors
            .iter()
            .position(|value| value.name == name)
            .ok_or(CatalogError::NotFound)?;
        let removed = descriptors.remove(position);
        let receipt = PersistedOperation {
            idempotency_key: idempotency_key.to_owned(),
            operation_id: Uuid::new_v4().to_string(),
            collection_name: name.to_owned(),
            prior_create_idempotency_key: removed.create_idempotency_key.clone(),
            collection_id: removed.collection_id,
            request_digest,
            kind: PersistedOperationKind::Delete,
            state: PersistedOperationState::PendingReclamation,
            message: "collection hidden; file reclamation pending".to_owned(),
        };
        let receipt_id = receipt.operation_id.clone();
        let evicted = push_operation_receipt(&mut state, receipt);
        let receipt_position = state.operation_receipts.len() - 1;
        if let Err(error) = self.publish_catalog_locked(&mut state, &descriptors) {
            state.operation_receipts.pop();
            state.operations.remove(&receipt_id);
            restore_evicted_receipt(&mut state, evicted);
            return Err(error);
        }

        let collection_directory = collection_dir(&self.collections_dir, removed.collection_id);
        if fs::remove_dir_all(&collection_directory).is_ok() || !collection_directory.exists() {
            state.operation_receipts[receipt_position].state = PersistedOperationState::Completed;
            state.operation_receipts[receipt_position].message = "collection deleted".to_owned();
            if let Err(error) = self.publish_catalog_locked(&mut state, &descriptors) {
                state.operation_receipts[receipt_position].state =
                    PersistedOperationState::PendingReclamation;
                state.operation_receipts[receipt_position].message =
                    "collection hidden; file reclamation pending".to_owned();
                let operation = receipt_to_operation(&state.operation_receipts[receipt_position]);
                state
                    .operations
                    .insert(operation.operation_id.clone(), operation);
                return Err(error);
            }
        }
        let operation = receipt_to_operation(&state.operation_receipts[receipt_position]);
        state
            .operations
            .insert(operation.operation_id.clone(), operation.clone());
        Ok(operation)
    }

    /// Returns a persisted operation and retries pending file reclamation when polled.
    pub fn operation(&self, operation_id: &str) -> Result<CollectionOperation, CatalogError> {
        let observed = self
            .read_state()?
            .operations
            .get(operation_id)
            .cloned()
            .ok_or(CatalogError::NotFound)?;
        if observed.state != OperationState::PendingReclamation {
            return Ok(observed);
        }

        let mut state = self.write_state()?;
        let position = state
            .operation_receipts
            .iter()
            .position(|receipt| receipt.operation_id == operation_id)
            .ok_or(CatalogError::NotFound)?;
        let previous_state = state.operation_receipts[position].state;
        complete_reclamation(&self.collections_dir, &mut state, position)?;
        if state.operation_receipts[position].state != previous_state {
            let descriptors = state.snapshot.all()?;
            self.publish_catalog_locked(&mut state, &descriptors)?;
            let operation = receipt_to_operation(&state.operation_receipts[position]);
            state
                .operations
                .insert(operation.operation_id.clone(), operation.clone());
            return Ok(operation);
        }
        Ok(receipt_to_operation(&state.operation_receipts[position]))
    }

    /// Returns explicit collection readiness/state.
    pub fn collection_status(&self, name: &str) -> Result<CollectionStatus, CatalogError> {
        let descriptor = self.get(name)?;
        Ok(CollectionStatus {
            collection_id: descriptor.collection_id,
            name: descriptor.name,
            ready: true,
            manifest_generation: descriptor.manifest_generation,
            config_version: descriptor.config_version,
            visible_sequence: 0,
            durable_sequence: 0,
            mutable_segment_state: "not-created-phase-1",
            index_state: "schema-defined",
            pending_reclamation: 0,
            degraded_reason: None,
        })
    }

    /// Returns storage mapping/accounting status.
    pub fn storage_status(&self) -> Result<StorageStatus, CatalogError> {
        let state = self.read_state()?;
        Ok(StorageStatus {
            catalog_generation: state.snapshot.generation(),
            collection_count: u64::try_from(state.snapshot.count())
                .map_err(|_| CatalogError::Format("collection count overflow".to_owned()))?,
            mapped_bytes: state.snapshot.mapped_bytes(),
            mapped_file_count: 1,
            active_manifest_file_bytes: state.manifest_file_bytes,
            storage_format_version: 1,
            durability_mode: "CACHE_ASYNC",
        })
    }

    /// Active catalog status.
    pub fn status(&self) -> Result<CatalogStatus, CatalogError> {
        let snapshot = self.read_view()?;
        Ok(CatalogStatus {
            generation: snapshot.generation(),
            collection_count: u64::try_from(snapshot.count())
                .map_err(|_| CatalogError::Format("collection count overflow".to_owned()))?,
        })
    }

    /// Owned data root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn publish_catalog_locked(
        &self,
        state: &mut CatalogState,
        descriptors: &[CollectionDescriptor],
    ) -> Result<(), CatalogError> {
        let generation = state
            .snapshot
            .generation()
            .checked_add(1)
            .ok_or_else(|| CatalogError::Format("catalog generation overflow".to_owned()))?;
        let image = build_catalog_image(generation, descriptors, &state.operation_receipts)?;
        let path = catalog_path(&self.catalog_dir, generation);
        publish_atomic(&path, &image)?;
        let snapshot = Arc::new(CatalogSnapshot::open(&path)?);
        let manifest_file_bytes =
            validate_active_manifests(&self.collections_dir, &snapshot.all()?)?;
        state.snapshot = snapshot;
        state.manifest_file_bytes = manifest_file_bytes;
        *self.read_view.write().map_err(|_| CatalogError::Poisoned)? = Arc::clone(&state.snapshot);
        Ok(())
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, CatalogState>, CatalogError> {
        self.state.read().map_err(|_| CatalogError::Poisoned)
    }

    fn read_view(&self) -> Result<RwLockReadGuard<'_, Arc<CatalogSnapshot>>, CatalogError> {
        self.read_view.read().map_err(|_| CatalogError::Poisoned)
    }

    fn write_state(&self) -> Result<RwLockWriteGuard<'_, CatalogState>, CatalogError> {
        self.state.write().map_err(|_| CatalogError::Poisoned)
    }
}

fn push_operation_receipt(
    state: &mut CatalogState,
    receipt: PersistedOperation,
) -> Option<PersistedOperation> {
    let evicted = if state.operation_receipts.len() == MAX_OPERATION_RECEIPTS {
        let removed = state.operation_receipts.remove(0);
        state.operations.remove(&removed.operation_id);
        Some(removed)
    } else {
        None
    };
    let operation = receipt_to_operation(&receipt);
    state
        .operations
        .insert(operation.operation_id.clone(), operation);
    state.operation_receipts.push(receipt);
    evicted
}

fn restore_evicted_receipt(state: &mut CatalogState, receipt: Option<PersistedOperation>) {
    if let Some(receipt) = receipt {
        let operation = receipt_to_operation(&receipt);
        state
            .operations
            .insert(operation.operation_id.clone(), operation);
        state.operation_receipts.insert(0, receipt);
    }
}

fn complete_reclamation(
    collections_dir: &Path,
    state: &mut CatalogState,
    receipt_position: usize,
) -> Result<(), CatalogError> {
    let receipt = &state.operation_receipts[receipt_position];
    let directory = collection_dir(collections_dir, receipt.collection_id);
    if fs::remove_dir_all(&directory).is_ok() || !directory.exists() {
        state.operation_receipts[receipt_position].state = PersistedOperationState::Completed;
        state.operation_receipts[receipt_position].message = "collection deleted".to_owned();
    }
    Ok(())
}

fn receipt_to_operation(receipt: &PersistedOperation) -> CollectionOperation {
    CollectionOperation {
        operation_id: receipt.operation_id.clone(),
        state: match receipt.state {
            PersistedOperationState::Completed => OperationState::Completed,
            PersistedOperationState::PendingReclamation => OperationState::PendingReclamation,
        },
        collection_name: receipt.collection_name.clone(),
        message: receipt.message.clone(),
    }
}

fn update_expiration_digest(
    name: &str,
    expected_config_version: u64,
    expiration: ExpirationPolicy,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"srotara:update-expiration:v1\0");
    hasher.update(name.as_bytes());
    hasher.update(expected_config_version.to_le_bytes());
    hasher.update(
        expiration
            .default_ttl_seconds
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(expiration.max_ttl_seconds.unwrap_or(u64::MAX).to_le_bytes());
    hasher.update([expiration.document_override as u8]);
    hasher.finalize().into()
}

fn delete_digest(name: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"srotara:delete-collection:v1\0");
    hasher.update(name.as_bytes());
    hasher.finalize().into()
}

fn publish_manifest(
    collections_dir: &Path,
    descriptor: &mut CollectionDescriptor,
) -> Result<(), CatalogError> {
    let collection_directory = collection_dir(collections_dir, descriptor.collection_id);
    create_directory(&collection_directory)?;
    let image = build_manifest_image(descriptor)?;
    descriptor.manifest_digest = manifest_digest(&image);
    let path = manifest_path(&collection_directory, descriptor.manifest_generation);
    publish_atomic(&path, &image)?;
    validate_manifest(&path, descriptor)?;
    Ok(())
}

fn validate_active_manifests(
    collections_dir: &Path,
    descriptors: &[CollectionDescriptor],
) -> Result<u64, CatalogError> {
    let mut mapped_bytes = 0_u64;
    for descriptor in descriptors {
        let path = manifest_path(
            &collection_dir(collections_dir, descriptor.collection_id),
            descriptor.manifest_generation,
        );
        mapped_bytes = mapped_bytes
            .checked_add(validate_manifest(&path, descriptor)?)
            .ok_or_else(|| CatalogError::Format("manifest mapped bytes overflow".to_owned()))?;
    }
    Ok(mapped_bytes)
}

fn catalog_generations(directory: &Path) -> Result<Vec<(u64, PathBuf)>, CatalogError> {
    let mut generations = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(number) = name
            .strip_prefix("catalog-g")
            .and_then(|value| value.strip_suffix(".srt"))
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        generations.push((number, entry.path()));
    }
    generations.sort_unstable_by_key(|(generation, _)| *generation);
    Ok(generations)
}

fn catalog_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("catalog-g{generation:020}.srt"))
}

fn collection_dir(directory: &Path, collection_id: Uuid) -> PathBuf {
    directory.join(collection_id.simple().to_string())
}

fn manifest_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("manifest-g{generation:020}.srt"))
}

fn validate_idempotency_key(value: &str) -> Result<(), CatalogError> {
    if value.is_empty()
        || value.len() > MAX_IDEMPOTENCY_KEY_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
    {
        return Err(CatalogError::InvalidIdempotencyKey);
    }
    Ok(())
}

fn parse_page_token(token: &str, generation: u64) -> Result<usize, CatalogError> {
    if token.len() > 64 {
        return Err(CatalogError::InvalidPageToken);
    }
    let Some((token_generation, token_index)) = token.split_once(':') else {
        return Err(CatalogError::InvalidPageToken);
    };
    let parsed_generation = token_generation
        .parse::<u64>()
        .map_err(|_| CatalogError::InvalidPageToken)?;
    if parsed_generation != generation {
        return Err(CatalogError::InvalidPageToken);
    }
    token_index
        .parse::<usize>()
        .map_err(|_| CatalogError::InvalidPageToken)
}

#[cfg(unix)]
fn create_directory(path: &Path) -> Result<(), CatalogError> {
    use std::os::unix::fs::PermissionsExt;
    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(not(unix))]
fn create_directory(path: &Path) -> Result<(), CatalogError> {
    fs::create_dir_all(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Cardinality, FieldDefinition, ValueType};
    use tempfile::tempdir;

    fn definition(name: &str) -> CollectionDefinition {
        CollectionDefinition {
            name: name.to_owned(),
            schema_version: 1,
            expiration: ExpirationPolicy::default(),
            fields: vec![FieldDefinition {
                name: "id".to_owned(),
                value_type: ValueType::String,
                cardinality: Cardinality::Scalar,
                key: true,
                index: None,
                nullable: None,
                precision: None,
                scale: None,
            }],
        }
    }

    #[test]
    fn create_restart_page_update_and_delete() {
        let temporary = tempdir().expect("temporary");
        let catalog = Catalog::open(temporary.path()).expect("open");
        let created = catalog
            .create(&definition("Products"), "request-1")
            .expect("create");
        let retry = catalog
            .create(&definition("Products"), "request-1")
            .expect("idempotent retry");
        assert_eq!(created, retry);
        assert!(matches!(
            catalog.create(&definition("Products"), "request-2"),
            Err(CatalogError::AlreadyExists)
        ));
        assert!(matches!(
            catalog.create(&definition("OtherProducts"), "request-1"),
            Err(CatalogError::IdempotencyConflict)
        ));
        assert!(matches!(
            catalog.create(&definition("products"), "request-1"),
            Err(CatalogError::AlreadyExists)
        ));
        drop(catalog);

        let reopened = Catalog::open(temporary.path()).expect("restart");
        assert_eq!(
            reopened.get("Products").expect("get").collection_id,
            created.collection_id
        );
        let page = reopened.list(1, None).expect("page");
        assert_eq!(page.collections.len(), 1);

        let updated = reopened
            .update_expiration(
                "Products",
                1,
                ExpirationPolicy {
                    default_ttl_seconds: Some(60),
                    max_ttl_seconds: Some(600),
                    document_override: crate::DocumentOverride::Any,
                },
                "update-1",
            )
            .expect("update expiration");
        assert_eq!(updated.config_version, 2);
        drop(reopened);

        let reopened = Catalog::open(temporary.path()).expect("restart after update");
        let update_retry = reopened
            .update_expiration(
                "Products",
                1,
                ExpirationPolicy {
                    default_ttl_seconds: Some(60),
                    max_ttl_seconds: Some(600),
                    document_override: crate::DocumentOverride::Any,
                },
                "update-1",
            )
            .expect("idempotent update retry survives restart");
        assert_eq!(update_retry, updated);
        assert!(matches!(
            reopened.update_expiration("Products", 1, ExpirationPolicy::default(), "update-2"),
            Err(CatalogError::ConfigVersionConflict)
        ));

        let operation = reopened.delete("Products", "delete-1").expect("delete");
        assert_eq!(operation.state, OperationState::Completed);
        drop(reopened);

        let reopened = Catalog::open(temporary.path()).expect("restart after delete");
        let delete_retry = reopened
            .delete("Products", "delete-1")
            .expect("idempotent delete retry survives restart");
        assert_eq!(delete_retry, operation);
        assert_eq!(
            reopened
                .operation(&operation.operation_id)
                .expect("persisted operation"),
            operation
        );
        assert!(matches!(
            reopened.create(&definition("Products"), "request-1"),
            Err(CatalogError::IdempotencyConflict)
        ));
        assert!(matches!(
            reopened.get("Products"),
            Err(CatalogError::NotFound)
        ));
    }

    #[test]
    fn reconciles_many_definitions_in_one_generation() {
        let temporary = tempdir().expect("temporary");
        let catalog = Catalog::open(temporary.path()).expect("open");
        let definitions = (0..100)
            .map(|index| definition(&format!("Collection{index:04}")))
            .collect::<Vec<_>>();
        let before = catalog.status().expect("status").generation;
        let report = catalog.reconcile(&definitions).expect("reconcile");
        assert_eq!(report.created.len(), 100);
        assert_eq!(catalog.status().expect("status").generation, before + 1);
        assert_eq!(
            catalog.list(100, None).expect("list").collections.len(),
            100
        );
    }

    #[cfg(unix)]
    #[test]
    fn creates_private_directories_and_generation_files() {
        use std::os::unix::fs::PermissionsExt;

        let temporary = tempdir().expect("temporary");
        let catalog = Catalog::open(temporary.path()).expect("open");
        let descriptor = catalog
            .create(&definition("PrivateCollection"), "private-create")
            .expect("create");
        let catalog_directory = temporary.path().join("catalog");
        let collection_directory = collection_dir(
            &temporary.path().join("collections"),
            descriptor.collection_id,
        );
        assert_eq!(
            fs::metadata(&catalog_directory)
                .expect("catalog metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&collection_directory)
                .expect("collection metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        for file in [
            catalog_path(&catalog_directory, 2),
            manifest_path(&collection_directory, 1),
        ] {
            assert_eq!(
                fs::metadata(file)
                    .expect("generation metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }
}
