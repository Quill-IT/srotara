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

#[cfg(test)]
mod guest_language_conformance {
    use sha2::{Digest, Sha256};

    use super::*;

    const RUST_GUEST: &[u8] = include_bytes!("../../../fixtures/wasm-guests/is_adult_rust.wasm");
    const C_GUEST: &[u8] = include_bytes!("../../../fixtures/wasm-guests/is_adult_c.wasm");

    #[test]
    fn rust_and_c_guests_execute_the_same_typed_predicate() {
        for (language, module) in [("Rust", RUST_GUEST), ("C", C_GUEST)] {
            let predicate = RegisteredPredicate::register(
                module,
                Sha256::digest(module).into(),
                ExecutionLimits::default(),
            )
            .unwrap_or_else(|error| panic!("{language} fixture registration failed: {error}"));
            for (age, expected) in [(17_i64, false), (18, true), (65, true)] {
                let encoded = age.to_le_bytes();
                let frame = encode_input_frame(
                    &[AbiEntry {
                        id: 1,
                        value_type: AbiValueType::Int64,
                        cardinality: AbiCardinality::Scalar,
                        value: Some(&encoded),
                    }],
                    &[],
                    1_024,
                )
                .expect("canonical frame");
                assert_eq!(
                    predicate.execute(&frame),
                    Ok(expected),
                    "{language} age {age}"
                );
            }
        }
    }
}
