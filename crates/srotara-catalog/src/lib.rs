//! Mmap-native collection catalog, normalized schemas, and generation manifests.

mod codec;
mod model;
mod store;

pub use model::{
    Cardinality, CollectionDefinition, CollectionDescriptor, DocumentOverride, ExpirationPolicy,
    FieldDefinition, IndexDefinition, IndexType, NormalizedField, NormalizedSchema, SchemaError,
    ValueType, validate_collection_name,
};
pub use store::{
    Catalog, CatalogError, CatalogPage, CatalogStatus, CollectionOperation, CollectionStatus,
    OperationState, ReconcileReport, StorageStatus,
};

/// Current implementation milestone for diagnostics.
pub const PHASE_STATUS: &str = "phase-1-storage-format-v1";
