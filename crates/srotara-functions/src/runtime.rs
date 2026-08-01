//! Shared Wasmtime engine, interruption ticker, and bounded invocation admission.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use thiserror::Error;
use wasmtime::{
    Config, Engine, ExternType, Instance, Module, Store, StoreLimits, StoreLimitsBuilder,
};

use crate::validate_frame;

/// V1 predicate export name.
pub const PREDICATE_EXPORT_V1: &str = "srotara_predicate_v1";
/// Guest linear-memory export name.
pub const MEMORY_EXPORT: &str = "memory";

/// Stable registration or execution failure safe for transport mapping.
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
    /// Guest execution exceeded a configured resource bound.
    #[error("function resource limit exceeded")]
    ResourceLimit,
    /// The caller cancelled guest execution.
    #[error("function execution cancelled")]
    Cancelled,
    /// Guest execution trapped or returned an invalid result.
    #[error("function execution failed")]
    ExecutionFailed,
}

/// Bounds applied independently to every invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct ExecutionLimits {
    /// Wasmtime fuel available to one predicate call.
    pub fuel: u64,
    /// Monotonic wall-time budget.
    #[serde(with = "duration_micros")]
    pub wall_time: Duration,
    /// Maximum guest linear-memory bytes.
    pub memory_bytes: usize,
    /// Maximum canonical input-frame bytes.
    pub input_bytes: usize,
    /// Maximum bytes the V1 guest may logically return (the boolean result occupies four).
    pub output_bytes: usize,
    /// Maximum native Wasm stack bytes.
    pub wasm_stack_bytes: usize,
    /// Maximum candidate invocations charged to one query.
    pub candidate_count: usize,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            fuel: 100_000,
            wall_time: Duration::from_millis(10),
            memory_bytes: 2 * 1024 * 1024,
            input_bytes: 256 * 1024,
            output_bytes: 4,
            wasm_stack_bytes: 512 * 1024,
            candidate_count: 10_000,
        }
    }
}

impl ExecutionLimits {
    pub(crate) fn validate(self) -> Result<Self, FunctionError> {
        if self.fuel == 0
            || self.wall_time.is_zero()
            || self.wall_time > Duration::from_secs(10)
            || !(64 * 1024..=64 * 1024 * 1024).contains(&self.memory_bytes)
            || !(crate::ABI_HEADER_LEN..=16 * 1024 * 1024).contains(&self.input_bytes)
            || self.output_bytes != 4
            || self.wasm_stack_bytes != 512 * 1024
            || self.candidate_count == 0
            || self.candidate_count > 1_000_000
        {
            return Err(FunctionError::ResourceLimit);
        }
        Ok(self)
    }
}

mod duration_micros {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_micros().try_into().unwrap_or(u64::MAX))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_micros(u64::deserialize(deserializer)?))
    }
}

/// Bounded-label execution counters for one function version.
#[derive(Debug, Default)]
pub struct ExecutionMetrics {
    invocations: AtomicU64,
    candidates: AtomicU64,
    duration_micros: AtomicU64,
    fuel_used: AtomicU64,
    traps: AtomicU64,
    timeouts: AtomicU64,
    cancellations: AtomicU64,
    rejected: AtomicU64,
}

/// Point-in-time metrics snapshot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExecutionMetricsSnapshot {
    /// Calls admitted to Wasmtime.
    pub invocations: u64,
    /// Candidate rows presented.
    pub candidates: u64,
    /// Aggregate execution microseconds.
    pub duration_micros: u64,
    /// Aggregate consumed fuel.
    pub fuel_used: u64,
    /// Guest traps.
    pub traps: u64,
    /// Resource-limit/time interruptions.
    pub timeouts: u64,
    /// Caller cancellations.
    pub cancellations: u64,
    /// Concurrency admissions rejected.
    pub rejected: u64,
}

impl ExecutionMetrics {
    /// Reads counters without resetting them.
    pub fn snapshot(&self) -> ExecutionMetricsSnapshot {
        ExecutionMetricsSnapshot {
            invocations: self.invocations.load(Ordering::Relaxed),
            candidates: self.candidates.load(Ordering::Relaxed),
            duration_micros: self.duration_micros.load(Ordering::Relaxed),
            fuel_used: self.fuel_used.load(Ordering::Relaxed),
            traps: self.traps.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            cancellations: self.cancellations.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
        }
    }
}

/// One process-wide Wasmtime engine with a single interruption ticker and bounded concurrency.
#[derive(Debug)]
pub struct SandboxRuntime {
    engine: Arc<Engine>,
    active_instances: AtomicUsize,
    maximum_instances: usize,
    stop: Arc<AtomicBool>,
    ticker: Mutex<Option<JoinHandle<()>>>,
}

impl SandboxRuntime {
    /// Creates an engine. No WASI or host linker is constructed, so imports fail closed.
    pub fn new(maximum_instances: usize) -> Result<Arc<Self>, FunctionError> {
        if maximum_instances == 0 || maximum_instances > 65_536 {
            return Err(FunctionError::ResourceLimit);
        }
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .epoch_interruption(true)
            .max_wasm_stack(512 * 1024);
        let engine = Arc::new(Engine::new(&config).map_err(|_| FunctionError::InvalidModule)?);
        let stop = Arc::new(AtomicBool::new(false));
        let ticker_engine = Arc::clone(&engine);
        let ticker_stop = Arc::clone(&stop);
        let ticker = std::thread::Builder::new()
            .name("srotara-wasm-epoch".to_owned())
            .spawn(move || {
                while !ticker_stop.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(1));
                    ticker_engine.increment_epoch();
                }
            })
            .map_err(|_| FunctionError::ResourceLimit)?;
        Ok(Arc::new(Self {
            engine,
            active_instances: AtomicUsize::new(0),
            maximum_instances,
            stop,
            ticker: Mutex::new(Some(ticker)),
        }))
    }

    pub(crate) fn engine(&self) -> &Engine {
        &self.engine
    }

    fn acquire(&self) -> Result<InstancePermit<'_>, FunctionError> {
        let result =
            self.active_instances
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                    (active < self.maximum_instances).then_some(active + 1)
                });
        result
            .map(|_| InstancePermit { runtime: self })
            .map_err(|_| FunctionError::ResourceLimit)
    }
}

impl Drop for SandboxRuntime {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Ok(ticker) = self.ticker.get_mut()
            && let Some(ticker) = ticker.take()
        {
            let _ = ticker.join();
        }
    }
}

struct InstancePermit<'a> {
    runtime: &'a SandboxRuntime,
}

impl Drop for InstancePermit<'_> {
    fn drop(&mut self) {
        self.runtime.active_instances.fetch_sub(1, Ordering::AcqRel);
    }
}

struct StoreState {
    limits: StoreLimits,
    cancelled: Arc<AtomicBool>,
    started: Instant,
    wall_time: Duration,
}

/// One immutable, validated, version-pinned predicate module.
#[derive(Clone)]
pub struct RegisteredPredicate {
    runtime: Arc<SandboxRuntime>,
    module: Arc<Module>,
    digest: [u8; 32],
    limits: ExecutionLimits,
    metrics: Arc<ExecutionMetrics>,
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
    /// Validates and compiles an immutable predicate using a standalone bounded runtime.
    pub fn register(
        module_bytes: &[u8],
        expected_digest: [u8; 32],
        limits: ExecutionLimits,
    ) -> Result<Self, FunctionError> {
        Self::register_with_runtime(
            SandboxRuntime::new(1)?,
            module_bytes,
            expected_digest,
            limits,
        )
    }

    /// Validates and compiles using the shared process runtime.
    pub fn register_with_runtime(
        runtime: Arc<SandboxRuntime>,
        module_bytes: &[u8],
        expected_digest: [u8; 32],
        limits: ExecutionLimits,
    ) -> Result<Self, FunctionError> {
        let digest: [u8; 32] = Sha256::digest(module_bytes).into();
        if digest != expected_digest {
            return Err(FunctionError::DigestMismatch);
        }
        let limits = limits.validate()?;
        let module = Module::new(runtime.engine(), module_bytes)
            .map_err(|_| FunctionError::InvalidModule)?;
        validate_module(&module, limits)?;
        Ok(Self {
            runtime,
            module: Arc::new(module),
            digest,
            limits,
            metrics: Arc::new(ExecutionMetrics::default()),
        })
    }

    /// Returns the SHA-256 digest binding the exact registered bytes.
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Effective resource policy.
    pub const fn limits(&self) -> ExecutionLimits {
        self.limits
    }

    /// Bounded per-version metrics.
    pub fn metrics(&self) -> &ExecutionMetrics {
        &self.metrics
    }

    /// Executes one canonical ABI frame.
    pub fn execute(&self, input: &[u8]) -> Result<bool, FunctionError> {
        self.execute_cancelable(input, Arc::new(AtomicBool::new(false)))
    }

    /// Executes one frame and checks cancellation on every shared epoch tick.
    pub fn execute_cancelable(
        &self,
        input: &[u8],
        cancelled: Arc<AtomicBool>,
    ) -> Result<bool, FunctionError> {
        validate_frame(input, self.limits.input_bytes)?;
        if cancelled.load(Ordering::Acquire) {
            self.metrics.cancellations.fetch_add(1, Ordering::Relaxed);
            return Err(FunctionError::Cancelled);
        }
        let _permit = self.runtime.acquire().inspect_err(|_| {
            self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
        })?;
        self.metrics.invocations.fetch_add(1, Ordering::Relaxed);
        self.metrics.candidates.fetch_add(1, Ordering::Relaxed);
        let store_limits = StoreLimitsBuilder::new()
            .memory_size(self.limits.memory_bytes)
            .instances(1)
            .tables(1)
            .trap_on_grow_failure(true)
            .build();
        let started = Instant::now();
        let mut store = Store::new(
            self.runtime.engine(),
            StoreState {
                limits: store_limits,
                cancelled,
                started,
                wall_time: self.limits.wall_time,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(self.limits.fuel)
            .map_err(|_| FunctionError::ResourceLimit)?;
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|context| {
            if context.data().cancelled.load(Ordering::Acquire) {
                return Err(wasmtime::Error::msg("srotara function cancelled"));
            }
            if context.data().started.elapsed() >= context.data().wall_time {
                return Err(wasmtime::Error::msg("srotara function timeout"));
            }
            Ok(wasmtime::UpdateDeadline::Continue(1))
        });
        let result = self.execute_store(&mut store, input);
        let elapsed = started.elapsed();
        self.metrics.duration_micros.fetch_add(
            elapsed.as_micros().try_into().unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        if let Ok(remaining) = store.get_fuel() {
            self.metrics.fuel_used.fetch_add(
                self.limits.fuel.saturating_sub(remaining),
                Ordering::Relaxed,
            );
        }
        match result {
            Err(FunctionError::Cancelled) => {
                self.metrics.cancellations.fetch_add(1, Ordering::Relaxed);
            }
            Err(FunctionError::ResourceLimit) => {
                self.metrics.timeouts.fetch_add(1, Ordering::Relaxed);
            }
            Err(FunctionError::ExecutionFailed) => {
                self.metrics.traps.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        result
    }

    fn execute_store(
        &self,
        store: &mut Store<StoreState>,
        input: &[u8],
    ) -> Result<bool, FunctionError> {
        let instance = Instance::new(&mut *store, &self.module, &[])
            .map_err(|error| classify_execution_error(&error))?;
        let memory = instance
            .get_memory(&mut *store, MEMORY_EXPORT)
            .ok_or(FunctionError::InvalidModule)?;
        if input.len() > memory.data_size(&*store) {
            return Err(FunctionError::ResourceLimit);
        }
        memory
            .write(&mut *store, 0, input)
            .map_err(|_| FunctionError::ResourceLimit)?;
        let predicate = instance
            .get_typed_func::<(i32, i32), i32>(&mut *store, PREDICATE_EXPORT_V1)
            .map_err(|_| FunctionError::InvalidModule)?;
        match predicate
            .call(&mut *store, (0, input.len() as i32))
            .map_err(|error| classify_execution_error(&error))?
        {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(FunctionError::ExecutionFailed),
        }
    }
}

fn validate_module(module: &Module, limits: ExecutionLimits) -> Result<(), FunctionError> {
    if module.imports().next().is_some() {
        return Err(FunctionError::ImportDenied);
    }
    let maximum_pages = u64::try_from(limits.memory_bytes / (64 * 1024)).unwrap_or(u64::MAX);
    let mut memory = false;
    let mut predicate = false;
    for export in module.exports() {
        match (export.name(), export.ty()) {
            (MEMORY_EXPORT, ExternType::Memory(memory_type)) => {
                if memory_type.is_64()
                    || memory_type.is_shared()
                    || memory_type.minimum() > maximum_pages
                    || memory_type.maximum().is_none()
                    || memory_type
                        .maximum()
                        .is_some_and(|maximum| maximum > maximum_pages)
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
            ("__data_end" | "__heap_base", ExternType::Global(global))
                if global.content().is_i32() && global.mutability().is_const() => {}
            _ => return Err(FunctionError::InvalidModule),
        }
    }
    (memory && predicate)
        .then_some(())
        .ok_or(FunctionError::InvalidModule)
}

fn classify_execution_error(error: &wasmtime::Error) -> FunctionError {
    let message = format!("{error:#}");
    if message.contains("srotara function cancelled") {
        return FunctionError::Cancelled;
    }
    if message.contains("srotara function timeout")
        || error.downcast_ref::<wasmtime::Trap>().is_some_and(|trap| {
            matches!(
                trap,
                wasmtime::Trap::OutOfFuel
                    | wasmtime::Trap::Interrupt
                    | wasmtime::Trap::StackOverflow
                    | wasmtime::Trap::MemoryOutOfBounds
            )
        })
        || message.contains("fuel")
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::empty_input_frame;

    fn register(wat: &str, limits: ExecutionLimits) -> Result<RegisteredPredicate, FunctionError> {
        let bytes = wat::parse_str(wat).map_err(|_| FunctionError::InvalidModule)?;
        let digest = Sha256::digest(&bytes).into();
        RegisteredPredicate::register(&bytes, digest, limits)
    }

    #[test]
    fn executes_and_denies_imports_or_wrong_digest() {
        let predicate = register(
            r#"(module (memory (export "memory") 1 1) (func (export "srotara_predicate_v1") (param i32 i32) (result i32) i32.const 1))"#,
            ExecutionLimits::default(),
        ).expect("register");
        assert_eq!(predicate.execute(&empty_input_frame()), Ok(true));
        assert_eq!(
            RegisteredPredicate::register(b"bad", [0; 32], ExecutionLimits::default())
                .expect_err("digest"),
            FunctionError::DigestMismatch
        );
        assert_eq!(register(
            r#"(module (import "wasi_snapshot_preview1" "clock_time_get" (func)) (memory (export "memory") 1 1) (func (export "srotara_predicate_v1") (param i32 i32) (result i32) i32.const 1))"#,
            ExecutionLimits::default(),
        ).expect_err("import"), FunctionError::ImportDenied);
    }

    #[test]
    fn bounds_loop_memory_stack_return_cancellation_and_concurrency() {
        let limits = ExecutionLimits {
            fuel: 1_000,
            wall_time: Duration::from_millis(20),
            ..ExecutionLimits::default()
        };
        let looping = register(
            r#"(module (memory (export "memory") 1 1) (func (export "srotara_predicate_v1") (param i32 i32) (result i32) (loop $forever br $forever) i32.const 0))"#,
            limits,
        ).expect("loop");
        assert_eq!(
            looping.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );

        let invalid = register(
            r#"(module (memory (export "memory") 1 1) (func (export "srotara_predicate_v1") (param i32 i32) (result i32) i32.const 2))"#,
            limits,
        ).expect("invalid result");
        assert_eq!(
            invalid.execute(&empty_input_frame()),
            Err(FunctionError::ExecutionFailed)
        );

        let memory_growth = register(
            r#"(module
                (memory (export "memory") 1 32)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    i32.const 32
                    memory.grow
                    drop
                    i32.const 1))"#,
            limits,
        )
        .expect("memory growth fixture");
        assert_eq!(
            memory_growth.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );

        let deep_stack = register(
            r#"(module
                (memory (export "memory") 1 1)
                (func $recurse (result i32) call $recurse)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    call $recurse))"#,
            ExecutionLimits {
                fuel: u64::MAX,
                ..limits
            },
        )
        .expect("stack fixture");
        assert_eq!(
            deep_stack.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );

        let cancelled = Arc::new(AtomicBool::new(true));
        assert_eq!(
            looping.execute_cancelable(&empty_input_frame(), cancelled),
            Err(FunctionError::Cancelled)
        );
    }

    #[test]
    fn wall_timeout_and_instance_admission_are_independent_of_fuel() {
        let bytes = wat::parse_str(
            r#"(module (memory (export "memory") 1 1)
                (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                    (loop $forever br $forever) i32.const 0))"#,
        )
        .expect("wat");
        let runtime = SandboxRuntime::new(1).expect("runtime");
        let predicate = RegisteredPredicate::register_with_runtime(
            runtime,
            &bytes,
            Sha256::digest(&bytes).into(),
            ExecutionLimits {
                fuel: u64::MAX,
                wall_time: Duration::from_millis(50),
                ..ExecutionLimits::default()
            },
        )
        .expect("register");
        let concurrent = predicate.clone();
        let worker = std::thread::spawn(move || concurrent.execute(&empty_input_frame()));
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(
            predicate.execute(&empty_input_frame()),
            Err(FunctionError::ResourceLimit)
        );
        assert_eq!(
            worker.join().expect("worker"),
            Err(FunctionError::ResourceLimit)
        );
        let metrics = predicate.metrics().snapshot();
        assert!(metrics.timeouts >= 1);
        assert!(metrics.rejected >= 1);
    }
}
