//! Generated, versioned gRPC API and driver types.

/// Version 1 of the public Srotara protocol.
#[allow(clippy::clone_on_ref_ptr)]
pub mod v1 {
    tonic::include_proto!("srotara.v1");

    /// Encoded descriptor set for reflection, conformance tooling, and non-Rust code generation.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("srotara_descriptor");
}

/// Stable numeric API version.
pub const API_VERSION: u32 = 1;

/// Published mmap-native Storage Format V1.
pub const STORAGE_FORMAT_VERSION: u32 = 1;
