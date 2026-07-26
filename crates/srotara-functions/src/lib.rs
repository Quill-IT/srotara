//! Immutable, mmap-backed WebAssembly predicates and their stable row ABI.

mod abi;
mod registry;
mod runtime;

pub use abi::{
    ABI_HEADER_LEN, ABI_MAGIC, ABI_MAJOR, ABI_MINOR, AbiCardinality, AbiEntry, AbiValueType,
    empty_input_frame, encode_input_frame, validate_frame,
};
pub use registry::{
    FunctionDescriptor, FunctionField, FunctionRegistry, FunctionRegistryConfig, RegistryError,
};
pub use runtime::{
    ExecutionLimits, ExecutionMetrics, ExecutionMetricsSnapshot, FunctionError, MEMORY_EXPORT,
    PREDICATE_EXPORT_V1, RegisteredPredicate, SandboxRuntime,
};

/// Current implementation milestone for diagnostics.
pub const PHASE_STATUS: &str = "phase-8-wasm-predicates-complete";
