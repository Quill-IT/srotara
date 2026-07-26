//! Sandboxed custom-function boundary.
//!
//! Modules are compiled at registration, contain no imports, and execute with bounded Wasmtime
//! stores. The query engine supplies an already-canonical ABI frame containing only authorized,
//! declared fields.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use thiserror::Error;
use wasmtime::{Config, Engine, ExternType, Instance, Module, Store, StoreLimitsBuilder};

/// V1 predicate export name.
pub const PREDICATE_EXPORT_V1: &str = "srotara_predicate_v1";
/// Guest linear-memory export name.
pub const MEMORY_EXPORT: &str = "memory";
/// Canonical ABI frame magic.
pub const ABI_MAGIC: [u8; 8] = *b"SRTRABI1";
/// Canonical ABI header length.
pub const ABI_HEADER_LEN: usize = 32;
/// Current guest ABI major version.
pub const ABI_MAJOR: u16 = 1;
/// Current guest ABI minor version.
pub const ABI_MINOR: u16 = 0;

/// Stable registration or execution failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
pub enum FunctionError {
    /// Module bytes do not match the declared SHA-256 digest.
    #[error("function digest mismatch")]
    DigestMismatch,
    /// WebAssembly bytes or required ABI exports are invalid.
    #[error("invalid function module")]
    InvalidModule,
    /// The module requests a denied host capability.
    #[error("function imports are forbidden")]
    ImportDenied,
    /// An ABI frame is malformed or exceeds a configured bound.
    #[error("invalid function input")]
    InvalidInput,
    /// Guest execution exceeded fuel, time, memory, stack, or another resource bound.
    #[error("function resource limit exceeded")]
    ResourceLimit,
    /// Guest execution trapped or returned an invalid result.
    #[error("function execution failed")]
    ExecutionFailed,
}

/// Bounds applied independently to every invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionLimits {
    /// Wasmtime fuel available to one predicate call.
    pub fuel: u64,
    /// Monotonic wall-time budget.
    pub wall_time: Duration,
    /// Maximum guest linear-memory bytes.
    pub memory_bytes: usize,
    /// Maximum canonical input-frame bytes.
    pub input_bytes: usize,
    /// Maximum native Wasm stack bytes.
    pub wasm_stack_bytes: usize,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            fuel: 100_000,
            wall_time: Duration::from_millis(10),
            memory_bytes: 2 * 1024 * 1024,
            input_bytes: 256 * 1024,
            wasm_stack_bytes: 512 * 1024,
        }
    }
}

impl ExecutionLimits {
    fn validate(self) -> Result<Self, FunctionError> {
        if self.fuel == 0
            || self.wall_time.is_zero()
            || !(64 * 1024..=64 * 1024 * 1024).contains(&self.memory_bytes)
            || !(ABI_HEADER_LEN..=16 * 1024 * 1024).contains(&self.input_bytes)
            || !(64 * 1024..=8 * 1024 * 1024).contains(&self.wasm_stack_bytes)
        {
            return Err(FunctionError::ResourceLimit);
        }
        Ok(self)
    }
}

/// One immutable, validated, version-pinned predicate module.
#[derive(Clone)]
pub struct RegisteredPredicate {
    engine: Arc<Engine>,
    module: Arc<Module>,
    digest: [u8; 32],
    limits: ExecutionLimits,
}

impl std::fmt::Debug for RegisteredPredicate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RegisteredPredicate")
            .field("digest", &hex_digest(&self.digest))
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl RegisteredPredicate {
    /// Validates and compiles an immutable predicate outside the request path.
    pub fn register(
        module_bytes: &[u8],
        expected_digest: [u8; 32],
        limits: ExecutionLimits,
    ) -> Result<Self, FunctionError> {
        let digest: [u8; 32] = Sha256::digest(module_bytes).into();
        if digest != expected_digest {
            return Err(FunctionError::DigestMismatch);
        }
        let limits = limits.validate()?;
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .epoch_interruption(true)
            .max_wasm_stack(limits.wasm_stack_bytes);
        let engine = Engine::new(&config).map_err(|_| FunctionError::InvalidModule)?;
        let module =
            Module::new(&engine, module_bytes).map_err(|_| FunctionError::InvalidModule)?;
        validate_module(&module)?;
        Ok(Self {
            engine: Arc::new(engine),
            module: Arc::new(module),
            digest,
            limits,
        })
    }

    /// Returns the SHA-256 digest binding the exact registered bytes.
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Executes one canonical ABI frame in a fresh bounded store and instance.
    pub fn execute(&self, input: &[u8]) -> Result<bool, FunctionError> {
        validate_frame(input, self.limits.input_bytes)?;
        let store_limits = StoreLimitsBuilder::new()
            .memory_size(self.limits.memory_bytes)
            .instances(1)
            .tables(1)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(&self.engine, store_limits);
        store.limiter(|limits| limits);
        store
            .set_fuel(self.limits.fuel)
            .map_err(|_| FunctionError::ResourceLimit)?;
        store.set_epoch_deadline(1);
        let instance = Instance::new(&mut store, &self.module, &[])
            .map_err(|error| classify_execution_error(&error))?;
        let memory = instance
            .get_memory(&mut store, MEMORY_EXPORT)
            .ok_or(FunctionError::InvalidModule)?;
        if input.len() > memory.data_size(&store) {
            return Err(FunctionError::ResourceLimit);
        }
        memory
            .write(&mut store, 0, input)
            .map_err(|_| FunctionError::ResourceLimit)?;
        let predicate = instance
            .get_typed_func::<(i32, i32), i32>(&mut store, PREDICATE_EXPORT_V1)
            .map_err(|_| FunctionError::InvalidModule)?;

        let engine = Arc::clone(&self.engine);
        let deadline = self.limits.wall_time;
        let (finished, cancellation) = std::sync::mpsc::channel();
        let epoch = std::thread::spawn(move || {
            if cancellation.recv_timeout(deadline).is_err() {
                engine.increment_epoch();
            }
        });
        let started = Instant::now();
        let result = predicate.call(&mut store, (0, input.len() as i32));
        let elapsed = started.elapsed();
        let _ = finished.send(());
        // The timer owns no guest state and cancellation makes a fast invocation avoid waiting for
        // the complete deadline.
        let _ = epoch.join();
        let value = result.map_err(|error| classify_execution_error(&error))?;
        if elapsed > self.limits.wall_time {
            return Err(FunctionError::ResourceLimit);
        }
        match value {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(FunctionError::ExecutionFailed),
        }
    }
}

fn validate_module(module: &Module) -> Result<(), FunctionError> {
    if module.imports().next().is_some() {
        return Err(FunctionError::ImportDenied);
    }
    let mut memory = false;
    let mut predicate = false;
    for export in module.exports() {
        match (export.name(), export.ty()) {
            (MEMORY_EXPORT, ExternType::Memory(memory_type)) => {
                if memory_type.is_64()
                    || memory_type.is_shared()
                    || memory_type.minimum() > 1
                    || memory_type.maximum().is_none()
                {
                    return Err(FunctionError::InvalidModule);
                }
                memory = true;
            }
            (PREDICATE_EXPORT_V1, ExternType::Func(function)) => {
                let mut parameters = function.params();
                let mut results = function.results();
                if !parameters.next().is_some_and(|value| value.is_i32())
                    || !parameters.next().is_some_and(|value| value.is_i32())
                    || parameters.next().is_some()
                    || !results.next().is_some_and(|value| value.is_i32())
                    || results.next().is_some()
                {
                    return Err(FunctionError::InvalidModule);
                }
                predicate = true;
            }
            _ => return Err(FunctionError::InvalidModule),
        }
    }
    if memory && predicate {
        Ok(())
    } else {
        Err(FunctionError::InvalidModule)
    }
}

/// Builds an empty canonical V1 frame. Typed entry encoding follows in the next storage increment.
pub fn empty_input_frame() -> Vec<u8> {
    let mut frame = vec![0_u8; ABI_HEADER_LEN];
    frame[..8].copy_from_slice(&ABI_MAGIC);
    frame[8..10].copy_from_slice(&ABI_MAJOR.to_le_bytes());
    frame[10..12].copy_from_slice(&ABI_MINOR.to_le_bytes());
    frame[12..16].copy_from_slice(&(ABI_HEADER_LEN as u32).to_le_bytes());
    frame[24..28].copy_from_slice(&(ABI_HEADER_LEN as u32).to_le_bytes());
    frame[28..32].copy_from_slice(&(ABI_HEADER_LEN as u32).to_le_bytes());
    frame
}

/// Validates the common V1 frame envelope before guest execution.
pub fn validate_frame(frame: &[u8], maximum_bytes: usize) -> Result<(), FunctionError> {
    if frame.len() < ABI_HEADER_LEN || frame.len() > maximum_bytes || frame[..8] != ABI_MAGIC {
        return Err(FunctionError::InvalidInput);
    }
    let major = u16::from_le_bytes([frame[8], frame[9]]);
    let minor = u16::from_le_bytes([frame[10], frame[11]]);
    let length = read_u32(frame, 12)? as usize;
    let field_count = read_u32(frame, 16)? as usize;
    let argument_count = read_u32(frame, 20)? as usize;
    let table_offset = read_u32(frame, 24)? as usize;
    let values_offset = read_u32(frame, 28)? as usize;
    let entry_count = field_count
        .checked_add(argument_count)
        .ok_or(FunctionError::InvalidInput)?;
    let table_length = entry_count
        .checked_mul(16)
        .ok_or(FunctionError::InvalidInput)?;
    let expected_values = table_offset
        .checked_add(table_length)
        .ok_or(FunctionError::InvalidInput)?;
    if major != ABI_MAJOR
        || minor != ABI_MINOR
        || length != frame.len()
        || table_offset != ABI_HEADER_LEN
        || values_offset != expected_values
        || values_offset > frame.len()
    {
        return Err(FunctionError::InvalidInput);
    }
    Ok(())
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, FunctionError> {
    let end = offset.checked_add(4).ok_or(FunctionError::InvalidInput)?;
    let value = bytes
        .get(offset..end)
        .ok_or(FunctionError::InvalidInput)?
        .try_into()
        .map_err(|_| FunctionError::InvalidInput)?;
    Ok(u32::from_le_bytes(value))
}

fn classify_execution_error(error: &wasmtime::Error) -> FunctionError {
    if error.downcast_ref::<wasmtime::Trap>().is_some_and(|trap| {
        matches!(
            trap,
            wasmtime::Trap::OutOfFuel
                | wasmtime::Trap::Interrupt
                | wasmtime::Trap::StackOverflow
                | wasmtime::Trap::MemoryOutOfBounds
        )
    }) {
        return FunctionError::ResourceLimit;
    }
    let message = format!("{error:#}");
    if message.contains("fuel")
        || message.contains("epoch")
        || message.contains("memory")
        || message.contains("stack")
        || message.contains("limit")
    {
        FunctionError::ResourceLimit
    } else {
        FunctionError::ExecutionFailed
    }
}

fn hex_digest(digest: &[u8; 32]) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

/// Current implementation milestone for diagnostics.
pub const PHASE_STATUS: &str = "phase-8-wasm-sandbox-foundation";

#[cfg(test)]
mod tests {
    use super::*;

    fn register(wat: &str, limits: ExecutionLimits) -> Result<RegisteredPredicate, FunctionError> {
        let bytes = wat::parse_str(wat).map_err(|_| FunctionError::InvalidModule)?;
        let digest = Sha256::digest(&bytes).into();
        RegisteredPredicate::register(&bytes, digest, limits)
    }

    #[test]
    fn executes_boolean_predicate_with_canonical_frame() {
        let predicate = register(
            r#"(module
                (memory (export "memory") 1 1)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    local.get 1
                    i32.const 32
                    i32.eq))"#,
            ExecutionLimits::default(),
        )
        .expect("valid module");
        assert_eq!(predicate.execute(&empty_input_frame()), Ok(true));
    }

    #[test]
    fn rejects_digest_mismatch_imports_and_wrong_signature() {
        let valid = wat::parse_str(
            r#"(module
                (memory (export "memory") 1 1)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    i32.const 1))"#,
        )
        .expect("wat");
        assert_eq!(
            RegisteredPredicate::register(&valid, [0_u8; 32], ExecutionLimits::default())
                .expect_err("digest mismatch"),
            FunctionError::DigestMismatch
        );
        assert_eq!(
            register(
                r#"(module
                    (import "wasi_snapshot_preview1" "clock_time_get" (func))
                    (memory (export "memory") 1 1)
                    (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                        i32.const 1))"#,
                ExecutionLimits::default(),
            )
            .expect_err("import must fail"),
            FunctionError::ImportDenied
        );
        assert_eq!(
            register(
                r#"(module
                    (memory (export "memory") 1 1)
                    (func (export "srotara_predicate_v1") (result i32) i32.const 1))"#,
                ExecutionLimits::default(),
            )
            .expect_err("signature must fail"),
            FunctionError::InvalidModule
        );
    }

    #[test]
    fn bounds_infinite_loop_memory_and_return_contract() {
        let limits = ExecutionLimits {
            fuel: 1_000,
            wall_time: Duration::from_millis(20),
            ..ExecutionLimits::default()
        };
        let looping = register(
            r#"(module
                (memory (export "memory") 1 1)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    (loop $forever br $forever)
                    i32.const 0))"#,
            limits,
        )
        .expect("valid loop module");
        assert_eq!(
            looping.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );

        let memory_growth = register(
            r#"(module
                (memory (export "memory") 1 64)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    i32.const 63
                    memory.grow
                    drop
                    i32.const 1))"#,
            limits,
        )
        .expect("valid memory-growth module");
        assert_eq!(
            memory_growth.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );

        let invalid_return = register(
            r#"(module
                (memory (export "memory") 1 1)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    i32.const 2))"#,
            ExecutionLimits::default(),
        )
        .expect("valid module");
        assert_eq!(
            invalid_return.execute(&empty_input_frame()),
            Err(FunctionError::ExecutionFailed)
        );
    }

    #[test]
    fn validates_canonical_empty_frame_and_rejects_corruption() {
        let frame = empty_input_frame();
        assert_eq!(validate_frame(&frame, frame.len()), Ok(()));
        for offset in [0, 8, 12, 24, 28] {
            let mut corrupted = frame.clone();
            corrupted[offset] ^= 0xff;
            assert_eq!(
                validate_frame(&corrupted, corrupted.len()),
                Err(FunctionError::InvalidInput)
            );
        }
    }
}
