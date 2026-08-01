//! Immutable mmap-native function registry with append-only deletion records.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use srotara_storage::{
    BLOCK_HEADER_LEN, COMMON_HEADER_LEN, FileKind, ImmutableFileBuilder, MappedFile, StorageError,
};
use thiserror::Error;

use crate::{
    AbiCardinality, AbiValueType, ExecutionLimits, FunctionError, RegisteredPredicate,
    SandboxRuntime,
};

const FUNCTION_BLOCK_KIND: u16 = 1;
const FUNCTION_MAGIC: [u8; 8] = *b"SRTRFUN1";
const FUNCTION_HEADER_LEN: usize = 56;
const ACTION_REGISTER: u8 = 1;
const ACTION_DELETE: u8 = 2;

/// One declared document field or query argument.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct FunctionField {
    /// Stable UTF-8 name.
    pub name: String,
    /// Logical scalar/element type.
    pub value_type: AbiValueType,
    /// Scalar or array.
    pub cardinality: AbiCardinality,
    /// Whether a whole-value null is allowed.
    pub nullable: bool,
    /// Required decimal scale; absent for non-decimal values.
    pub decimal_scale: Option<u32>,
}

/// Immutable function-version metadata.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct FunctionDescriptor {
    /// Collection whose stable schema IDs this version is bound to.
    pub collection: String,
    /// Stable collection UUID bytes persisted in the common file header.
    pub collection_id: [u8; 16],
    /// Logical function name.
    pub name: String,
    /// Immutable semantic version.
    pub version: String,
    /// Guest ABI major version.
    pub abi_version: u16,
    /// Exact module SHA-256.
    pub digest: [u8; 32],
    /// Optional detached signature bytes retained for approval/audit policy.
    pub signature: Vec<u8>,
    /// Bounded signer/key identity.
    pub signer: String,
    /// Declared document fields, in registration order.
    pub fields: Vec<FunctionField>,
    /// Declared query arguments, in registration order.
    pub arguments: Vec<FunctionField>,
    /// Per-invocation policy.
    pub limits: ExecutionLimits,
    /// Monotonic local registration sequence.
    pub registration_sequence: u64,
}

/// Registry-wide resource ceilings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FunctionRegistryConfig {
    /// Maximum live plus deleted immutable versions recognized at startup.
    pub maximum_versions: usize,
    /// Maximum compiled module entries retained in heap.
    pub compiled_cache_entries: usize,
    /// Maximum concurrently executing instances.
    pub maximum_instances: usize,
    /// Maximum accepted Wasm bytes.
    pub maximum_module_bytes: usize,
}

impl Default for FunctionRegistryConfig {
    fn default() -> Self {
        Self {
            maximum_versions: 1_024,
            compiled_cache_entries: 64,
            maximum_instances: 64,
            maximum_module_bytes: 16 * 1024 * 1024,
        }
    }
}

/// Stable registry/storage failure.
#[derive(Debug, Error)]
pub enum RegistryError {
    /// Function metadata is malformed or exceeds a bound.
    #[error("invalid function registration")]
    Invalid,
    /// The immutable name/version has already been used, including a deleted version.
    #[error("function version already exists")]
    AlreadyExists,
    /// No live function has this name/version.
    #[error("function version not found")]
    NotFound,
    /// A configured registry resource ceiling was reached.
    #[error("function registry resource limit exceeded")]
    ResourceLimit,
    /// Wasm validation or compilation failed safely.
    #[error(transparent)]
    Function(#[from] FunctionError),
    /// Persistent mapped state could not be validated or published.
    #[error("function registry storage failed")]
    Storage(#[from] StorageError),
    /// Directory access failed.
    #[error("function registry storage failed")]
    Io(#[from] std::io::Error),
}

#[derive(Debug)]
struct StoredFunction {
    descriptor: FunctionDescriptor,
    mapping: Arc<MappedFile>,
    module_offset: usize,
    module_length: usize,
}

#[derive(Debug, Default)]
struct RegistryState {
    functions: BTreeMap<(String, String), Arc<StoredFunction>>,
    seen: BTreeSet<(String, String)>,
    mappings: Vec<Arc<MappedFile>>,
    compiled: BTreeMap<(String, String), Arc<RegisteredPredicate>>,
    lru: VecDeque<(String, String)>,
}

/// Process-local view over immutable V1 function files.
#[derive(Debug)]
pub struct FunctionRegistry {
    directory: PathBuf,
    config: FunctionRegistryConfig,
    runtime: Arc<SandboxRuntime>,
    state: Mutex<RegistryState>,
    compile_guard: Mutex<()>,
    next_sequence: AtomicU64,
}

impl FunctionRegistry {
    /// Opens all valid immutable function records and applies deletion records in sequence order.
    pub fn open(root: &Path, config: FunctionRegistryConfig) -> Result<Self, RegistryError> {
        validate_config(config)?;
        let directory = root.join("functions");
        fs::create_dir_all(&directory)?;
        let runtime = SandboxRuntime::new(config.maximum_instances)?;
        let mut paths = fs::read_dir(&directory)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("srt"))
            .collect::<Vec<_>>();
        paths.sort();
        if paths.len() > config.maximum_versions.saturating_mul(2) {
            return Err(RegistryError::ResourceLimit);
        }
        let mut state = RegistryState::default();
        let mut maximum_sequence = 0_u64;
        for path in paths {
            let mapping = Arc::new(MappedFile::open(&path, FileKind::Function, None)?);
            maximum_sequence = maximum_sequence.max(mapping.header().creation_sequence);
            apply_mapping(&mut state, mapping, config.maximum_versions)?;
        }
        Ok(Self {
            directory,
            config,
            runtime,
            state: Mutex::new(state),
            compile_guard: Mutex::new(()),
            next_sequence: AtomicU64::new(maximum_sequence.saturating_add(1)),
        })
    }

    /// Validates, compiles, and atomically publishes a never-before-used name/version.
    pub fn register(
        &self,
        mut descriptor: FunctionDescriptor,
        module: &[u8],
    ) -> Result<FunctionDescriptor, RegistryError> {
        validate_descriptor(&descriptor, module.len(), self.config.maximum_module_bytes)?;
        let actual: [u8; 32] = Sha256::digest(module).into();
        if actual != descriptor.digest {
            return Err(RegistryError::Function(FunctionError::DigestMismatch));
        }
        let key = (descriptor.name.clone(), descriptor.version.clone());
        {
            let state = self
                .state
                .lock()
                .map_err(|_| RegistryError::ResourceLimit)?;
            if state.seen.contains(&key) {
                return Err(RegistryError::AlreadyExists);
            }
            if state.seen.len() >= self.config.maximum_versions {
                return Err(RegistryError::ResourceLimit);
            }
        }
        let _compile = self
            .compile_guard
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        {
            let state = self
                .state
                .lock()
                .map_err(|_| RegistryError::ResourceLimit)?;
            if state.seen.contains(&key) {
                return Err(RegistryError::AlreadyExists);
            }
            if state.seen.len() >= self.config.maximum_versions {
                return Err(RegistryError::ResourceLimit);
            }
        }
        let compiled = Arc::new(RegisteredPredicate::register_with_runtime(
            Arc::clone(&self.runtime),
            module,
            descriptor.digest,
            descriptor.limits,
        )?);
        let sequence = self.next_sequence.fetch_add(1, Ordering::AcqRel);
        if sequence == 0 {
            return Err(RegistryError::ResourceLimit);
        }
        descriptor.registration_sequence = sequence;
        let mapping = self.publish(ACTION_REGISTER, &descriptor, module)?;
        let stored = stored_from_mapping(Arc::clone(&mapping))?
            .1
            .ok_or(RegistryError::Invalid)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        if state.seen.contains(&key) {
            return Err(RegistryError::AlreadyExists);
        }
        state.seen.insert(key.clone());
        state.functions.insert(key.clone(), Arc::new(stored));
        state.mappings.push(mapping);
        insert_compiled(
            &mut state,
            key,
            compiled,
            self.config.compiled_cache_entries,
        );
        Ok(descriptor)
    }

    /// Returns exact immutable metadata.
    pub fn get(&self, name: &str, version: &str) -> Result<FunctionDescriptor, RegistryError> {
        self.state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?
            .functions
            .get(&(name.to_owned(), version.to_owned()))
            .map(|function| function.descriptor.clone())
            .ok_or(RegistryError::NotFound)
    }

    /// Lists live versions in deterministic name/version order.
    pub fn list(&self) -> Result<Vec<FunctionDescriptor>, RegistryError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?
            .functions
            .values()
            .map(|function| function.descriptor.clone())
            .collect())
    }

    /// Publishes an append-only deletion marker. Existing pinned predicates remain executable.
    pub fn delete(&self, name: &str, version: &str) -> Result<(), RegistryError> {
        let _mutation = self
            .compile_guard
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        let key = (name.to_owned(), version.to_owned());
        let mut descriptor = self.get(name, version)?;
        let sequence = self.next_sequence.fetch_add(1, Ordering::AcqRel);
        descriptor.registration_sequence = sequence;
        let mapping = self.publish(ACTION_DELETE, &descriptor, &[])?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        state.functions.remove(&key);
        state.compiled.remove(&key);
        state.lru.retain(|candidate| candidate != &key);
        state.mappings.push(mapping);
        Ok(())
    }

    /// Pins or compiles one exact immutable version through the bounded LRU.
    pub fn predicate(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Arc<RegisteredPredicate>, RegistryError> {
        let key = (name.to_owned(), version.to_owned());
        if let Some(predicate) = self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?
            .compiled
            .get(&key)
            .cloned()
        {
            return Ok(predicate);
        }
        let _compile = self
            .compile_guard
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        let stored = self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?
            .functions
            .get(&key)
            .cloned()
            .ok_or(RegistryError::NotFound)?;
        let module_end = stored
            .module_offset
            .checked_add(stored.module_length)
            .ok_or(RegistryError::Invalid)?;
        let module = stored
            .mapping
            .bytes()
            .get(stored.module_offset..module_end)
            .ok_or(RegistryError::Invalid)?;
        let predicate = Arc::new(RegisteredPredicate::register_with_runtime(
            Arc::clone(&self.runtime),
            module,
            stored.descriptor.digest,
            stored.descriptor.limits,
        )?);
        let mut state = self
            .state
            .lock()
            .map_err(|_| RegistryError::ResourceLimit)?;
        if !state.functions.contains_key(&key) {
            return Err(RegistryError::NotFound);
        }
        insert_compiled(
            &mut state,
            key,
            Arc::clone(&predicate),
            self.config.compiled_cache_entries,
        );
        Ok(predicate)
    }

    fn publish(
        &self,
        action: u8,
        descriptor: &FunctionDescriptor,
        module: &[u8],
    ) -> Result<Arc<MappedFile>, RegistryError> {
        let metadata = serde_json::to_vec(descriptor).map_err(|_| RegistryError::Invalid)?;
        let payload_length = FUNCTION_HEADER_LEN
            .checked_add(metadata.len())
            .and_then(|value| value.checked_add(module.len()))
            .ok_or(RegistryError::ResourceLimit)?;
        let file_hash = Sha256::digest(
            [
                descriptor.name.as_bytes(),
                b"\0",
                descriptor.version.as_bytes(),
            ]
            .concat(),
        );
        let path = self.directory.join(format!(
            "{:020}-{}.srt",
            descriptor.registration_sequence,
            hex_prefix(&file_hash)
        ));
        let mut builder = ImmutableFileBuilder::create(
            &path,
            FileKind::Function,
            descriptor.collection_id,
            u32::from(descriptor.abi_version),
            descriptor.registration_sequence,
            payload_length,
        )?;
        let mut header = [0_u8; FUNCTION_HEADER_LEN];
        header[..8].copy_from_slice(&FUNCTION_MAGIC);
        header[8] = action;
        header[16..20].copy_from_slice(
            &u32::try_from(metadata.len())
                .map_err(|_| RegistryError::ResourceLimit)?
                .to_le_bytes(),
        );
        header[20..24].copy_from_slice(
            &u32::try_from(module.len())
                .map_err(|_| RegistryError::ResourceLimit)?
                .to_le_bytes(),
        );
        header[24..56].copy_from_slice(&descriptor.digest);
        builder.write_payload(0, &header)?;
        builder.write_payload(FUNCTION_HEADER_LEN, &metadata)?;
        builder.write_payload(FUNCTION_HEADER_LEN + metadata.len(), module)?;
        builder.publish(FUNCTION_BLOCK_KIND, 0)?;
        Ok(Arc::new(MappedFile::open(
            &path,
            FileKind::Function,
            Some(descriptor.collection_id),
        )?))
    }
}

fn validate_config(config: FunctionRegistryConfig) -> Result<(), RegistryError> {
    if config.maximum_versions == 0
        || config.compiled_cache_entries == 0
        || config.compiled_cache_entries > config.maximum_versions
        || config.maximum_instances == 0
        || !(64 * 1024..=64 * 1024 * 1024).contains(&config.maximum_module_bytes)
    {
        return Err(RegistryError::ResourceLimit);
    }
    Ok(())
}

fn validate_descriptor(
    descriptor: &FunctionDescriptor,
    module_length: usize,
    maximum_module_bytes: usize,
) -> Result<(), RegistryError> {
    if !valid_identifier(&descriptor.name, 128)
        || !valid_identifier(&descriptor.collection, 128)
        || descriptor.collection_id == [0; 16]
        || !valid_version(&descriptor.version)
        || descriptor.abi_version != crate::ABI_MAJOR
        || module_length == 0
        || module_length > maximum_module_bytes
        || descriptor.signature.len() > 16 * 1024
        || descriptor.signer.len() > 256
        || descriptor.fields.len() > 1_024
        || descriptor.arguments.len() > 256
        || descriptor.registration_sequence != 0
    {
        return Err(RegistryError::Invalid);
    }
    validate_fields(&descriptor.fields)?;
    validate_fields(&descriptor.arguments)?;
    descriptor.limits.validate()?;
    Ok(())
}

fn validate_fields(fields: &[FunctionField]) -> Result<(), RegistryError> {
    let mut names = BTreeSet::new();
    for field in fields {
        if !valid_identifier(&field.name, 128)
            || !names.insert(&field.name)
            || (field.value_type == AbiValueType::Decimal) != field.decimal_scale.is_some()
            || field.decimal_scale.is_some_and(|scale| scale > 38)
        {
            return Err(RegistryError::Invalid);
        }
    }
    Ok(())
}

fn valid_identifier(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value.is_ascii()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn valid_version(value: &str) -> bool {
    valid_identifier(value, 64)
        && value.split('.').count() == 3
        && value.split('.').all(|part| part.parse::<u32>().is_ok())
}

fn apply_mapping(
    state: &mut RegistryState,
    mapping: Arc<MappedFile>,
    maximum_versions: usize,
) -> Result<(), RegistryError> {
    let (action, stored) = stored_from_mapping(Arc::clone(&mapping))?;
    let stored = stored.ok_or(RegistryError::Invalid)?;
    let key = (
        stored.descriptor.name.clone(),
        stored.descriptor.version.clone(),
    );
    if action == ACTION_REGISTER {
        if state.seen.len() >= maximum_versions || !state.seen.insert(key.clone()) {
            return Err(RegistryError::Invalid);
        }
        state.functions.insert(key, Arc::new(stored));
    } else if action == ACTION_DELETE {
        if !state.seen.contains(&key) || state.functions.remove(&key).is_none() {
            return Err(RegistryError::Invalid);
        }
    } else {
        return Err(RegistryError::Invalid);
    }
    state.mappings.push(mapping);
    Ok(())
}

fn stored_from_mapping(
    mapping: Arc<MappedFile>,
) -> Result<(u8, Option<StoredFunction>), RegistryError> {
    let block = mapping.first_block(FUNCTION_BLOCK_KIND)?;
    let payload = block.payload;
    if payload.len() < FUNCTION_HEADER_LEN
        || payload[..8] != FUNCTION_MAGIC
        || payload[9..16].iter().any(|byte| *byte != 0)
    {
        return Err(RegistryError::Invalid);
    }
    let action = payload[8];
    let metadata_length = read_u32(payload, 16)? as usize;
    let module_length = read_u32(payload, 20)? as usize;
    let metadata_start = FUNCTION_HEADER_LEN;
    let module_start = metadata_start
        .checked_add(metadata_length)
        .ok_or(RegistryError::Invalid)?;
    let end = module_start
        .checked_add(module_length)
        .ok_or(RegistryError::Invalid)?;
    if end != payload.len() || action == ACTION_DELETE && module_length != 0 {
        return Err(RegistryError::Invalid);
    }
    let metadata = payload
        .get(metadata_start..module_start)
        .ok_or(RegistryError::Invalid)?;
    let descriptor: FunctionDescriptor =
        serde_json::from_slice(metadata).map_err(|_| RegistryError::Invalid)?;
    if descriptor.registration_sequence != mapping.header().creation_sequence
        || descriptor.abi_version != mapping.header().schema_version as u16
        || descriptor.digest != payload[24..56]
        || descriptor.collection_id != mapping.header().collection_id
    {
        return Err(RegistryError::Invalid);
    }
    if action == ACTION_REGISTER {
        let module = payload
            .get(module_start..end)
            .ok_or(RegistryError::Invalid)?;
        if <[u8; 32]>::from(Sha256::digest(module)) != descriptor.digest {
            return Err(RegistryError::Invalid);
        }
    }
    let absolute_module_offset = COMMON_HEADER_LEN
        .checked_add(BLOCK_HEADER_LEN)
        .and_then(|value| value.checked_add(module_start))
        .ok_or(RegistryError::Invalid)?;
    Ok((
        action,
        Some(StoredFunction {
            descriptor,
            mapping,
            module_offset: absolute_module_offset,
            module_length,
        }),
    ))
}

fn insert_compiled(
    state: &mut RegistryState,
    key: (String, String),
    predicate: Arc<RegisteredPredicate>,
    capacity: usize,
) {
    state.lru.retain(|candidate| candidate != &key);
    state.lru.push_back(key.clone());
    state.compiled.insert(key, predicate);
    while state.compiled.len() > capacity {
        if let Some(evicted) = state.lru.pop_front() {
            state.compiled.remove(&evicted);
        }
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, RegistryError> {
    let value = bytes
        .get(offset..offset.checked_add(4).ok_or(RegistryError::Invalid)?)
        .ok_or(RegistryError::Invalid)?
        .try_into()
        .map_err(|_| RegistryError::Invalid)?;
    Ok(u32::from_le_bytes(value))
}

fn hex_prefix(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(32);
    for byte in &bytes[..16] {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn module() -> Vec<u8> {
        wat::parse_str(r#"(module (memory (export "memory") 1 1) (func (export "srotara_predicate_v1") (param i32 i32) (result i32) i32.const 1))"#).expect("wat")
    }

    fn descriptor(bytes: &[u8]) -> FunctionDescriptor {
        FunctionDescriptor {
            collection: "People".to_owned(),
            collection_id: [1; 16],
            name: "eligible".to_owned(),
            version: "1.0.0".to_owned(),
            abi_version: 1,
            digest: Sha256::digest(bytes).into(),
            signature: vec![1, 2, 3],
            signer: "test-key".to_owned(),
            fields: vec![FunctionField {
                name: "age".to_owned(),
                value_type: AbiValueType::Int64,
                cardinality: AbiCardinality::Scalar,
                nullable: false,
                decimal_scale: None,
            }],
            arguments: Vec::new(),
            limits: ExecutionLimits::default(),
            registration_sequence: 0,
        }
    }

    #[test]
    fn lifecycle_survives_restart_and_versions_are_immutable() {
        let root = tempfile::tempdir().expect("tempdir");
        let bytes = module();
        let registry =
            FunctionRegistry::open(root.path(), FunctionRegistryConfig::default()).expect("open");
        let registered = registry
            .register(descriptor(&bytes), &bytes)
            .expect("register");
        assert_eq!(registry.get("eligible", "1.0.0").expect("get"), registered);
        assert_eq!(
            registry
                .register(descriptor(&bytes), &bytes)
                .expect_err("duplicate")
                .to_string(),
            "function version already exists"
        );
        drop(registry);

        let registry = FunctionRegistry::open(root.path(), FunctionRegistryConfig::default())
            .expect("restart");
        let pinned = registry.predicate("eligible", "1.0.0").expect("pin");
        registry.delete("eligible", "1.0.0").expect("delete");
        assert_eq!(pinned.execute(&crate::empty_input_frame()), Ok(true));
        assert!(matches!(
            registry.predicate("eligible", "1.0.0"),
            Err(RegistryError::NotFound)
        ));
        drop(registry);
        let registry = FunctionRegistry::open(root.path(), FunctionRegistryConfig::default())
            .expect("restart deleted");
        assert!(matches!(
            registry.get("eligible", "1.0.0"),
            Err(RegistryError::NotFound)
        ));
        assert!(matches!(
            registry.register(descriptor(&bytes), &bytes),
            Err(RegistryError::AlreadyExists)
        ));
    }
}
