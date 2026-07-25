//! Generated, versioned gRPC API and driver types.

/// Version 1 of the public Srotara protocol.
#[allow(clippy::clone_on_ref_ptr)]
pub mod v1 {
    tonic::include_proto!("srotara.v1");

    /// Encoded descriptor set for reflection, conformance tooling, and non-Rust code generation.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("srotara_descriptor");
}

/// Stable numeric API version advertised by Phase 0 servers.
pub const API_VERSION: u32 = 1;

/// Storage format zero means that no canonical engine format has been published yet.
pub const STORAGE_FORMAT_VERSION: u32 = 0;
