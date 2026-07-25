use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use prost::Message;
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_server::CollectionService;
use srotara_api::v1::document_service_server::DocumentService;
use srotara_api::v1::lifecycle_service_server::LifecycleService;
use srotara_api::v1::query_service_server::QueryService;
use srotara_api::{API_VERSION, STORAGE_FORMAT_VERSION};
use srotara_catalog as catalog;
use srotara_catalog::{Catalog, CatalogError, SchemaError};
use tokio::sync::watch;
use tonic::{Code, Request, Response, Status};
use tracing::{info, warn};
use uuid::Uuid;

const REQUEST_ID_HEADER: &str = "x-request-id";

/// Shared state for lifecycle and engine public services.
#[derive(Clone, Debug)]
pub struct ServiceState {
    node_id: Arc<str>,
    ready: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
    catalog: Arc<Catalog>,
}

impl ServiceState {
    /// Creates one node-local service state after catalog recovery.
    pub fn new(node_id: String, shutdown: watch::Sender<bool>, catalog: Arc<Catalog>) -> Self {
        Self {
            node_id: Arc::from(node_id),
            ready: Arc::new(AtomicBool::new(false)),
            shutdown,
            catalog,
        }
    }

    /// Marks the node ready after catalog recovery, listener bind, and health publication.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    /// Marks the node not ready before graceful shutdown.
    pub fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Whether all current readiness gates have completed.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    fn request_id<T>(&self, request: &Request<T>) -> String {
        request
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| valid_correlation_id(value))
            .map_or_else(|| Uuid::new_v4().to_string(), ToOwned::to_owned)
    }

    fn response<T>(&self, body: T, request_id: &str) -> Response<T> {
        let mut response = Response::new(body);
        if let Ok(value) = request_id.parse() {
            response.metadata_mut().insert(REQUEST_ID_HEADER, value);
        }
        response
    }

    fn unimplemented<T>(&self, request: &Request<T>, reason: &'static str) -> Status {
        let request_id = self.request_id(request);
        warn!(request_id, reason, "future_phase_capability_called");
        typed_status(
            Code::Unimplemented,
            api::ErrorCode::Unsupported,
            "capability is not available in this phase",
            request_id,
            false,
        )
    }

    async fn catalog_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&Catalog) -> Result<T, CatalogError> + Send + 'static,
    {
        let catalog = Arc::clone(&self.catalog);
        let result = tokio::task::spawn_blocking(move || operation(&catalog))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "catalog worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| catalog_status(error, request_id))
    }
}

#[tonic::async_trait]
impl LifecycleService for ServiceState {
    async fn get_server_info(
        &self,
        request: Request<api::GetServerInfoRequest>,
    ) -> Result<Response<api::ServerInfo>, Status> {
        let request_id = self.request_id(&request);
        info!(request_id, rpc = "GetServerInfo", "request_completed");
        Ok(self.response(
            api::ServerInfo {
                product: "srotara".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                commit: env!("SROTARA_BUILD_COMMIT").to_owned(),
                target: env!("SROTARA_BUILD_TARGET").to_owned(),
                profile: env!("SROTARA_BUILD_PROFILE").to_owned(),
                api_version: API_VERSION,
                storage_format_version: STORAGE_FORMAT_VERSION,
                node_id: self.node_id.to_string(),
                capabilities: vec![
                    "grpc-health-v1".to_owned(),
                    "lifecycle-v1".to_owned(),
                    "typed-errors-v1".to_owned(),
                    "storage-format-v1".to_owned(),
                    "mmap-catalog-v1".to_owned(),
                    "collection-admin-v1".to_owned(),
                    "yaml-bootstrap-v1".to_owned(),
                    "document-placeholder-v1".to_owned(),
                    "query-placeholder-v1".to_owned(),
                ],
                request_id: request_id.clone(),
                durability_mode: "CACHE_ASYNC".to_owned(),
            },
            &request_id,
        ))
    }

    async fn liveness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        let request_id = self.request_id(&request);
        Ok(self.response(
            api::HealthResponse {
                serving: true,
                status: "alive".to_owned(),
                node_id: self.node_id.to_string(),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn readiness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        let request_id = self.request_id(&request);
        let ready = self.is_ready();
        let response = api::HealthResponse {
            serving: ready,
            status: if ready { "ready" } else { "not_ready" }.to_owned(),
            node_id: self.node_id.to_string(),
            request_id: request_id.clone(),
        };
        if ready {
            Ok(self.response(response, &request_id))
        } else {
            Err(Status::unavailable("server is not ready"))
        }
    }

    async fn shutdown(
        &self,
        request: Request<api::ShutdownRequest>,
    ) -> Result<Response<api::ShutdownResponse>, Status> {
        let request_id = self.request_id(&request);
        let reason = request.get_ref().reason.clone();
        self.mark_not_ready();
        let accepted = self.shutdown.send(true).is_ok();
        info!(request_id, reason, accepted, "graceful_shutdown_requested");
        Ok(self.response(
            api::ShutdownResponse {
                accepted,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl CollectionService for ServiceState {
    async fn create_collection(
        &self,
        request: Request<api::CreateCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let definition = collection_definition(input.collection).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let idempotency_key = input.idempotency_key;
        let result = self
            .catalog_call(&request_id, move |catalog| {
                catalog.create(&definition, &idempotency_key)
            })
            .await?;
        info!(
            request_id,
            collection_id = %result.collection_id,
            collection = result.name,
            operation = "create_collection",
            "request_completed"
        );
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(result)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_collection(
        &self,
        request: Request<api::GetCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| catalog.get(&name))
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn list_collections(
        &self,
        request: Request<api::ListCollectionsRequest>,
    ) -> Result<Response<api::ListCollectionsResponse>, Status> {
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let page_size = if input.page_size == 0 {
            100
        } else {
            usize::try_from(input.page_size).map_err(|_| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    "page size is invalid",
                    request_id.clone(),
                    false,
                )
            })?
        };
        let page_token = (!input.page_token.is_empty()).then_some(input.page_token);
        let page = self
            .catalog_call(&request_id, move |catalog| {
                catalog.list(page_size, page_token.as_deref())
            })
            .await?;
        Ok(self.response(
            api::ListCollectionsResponse {
                collections: page
                    .collections
                    .into_iter()
                    .map(collection_descriptor)
                    .collect(),
                next_page_token: page.next_page_token.unwrap_or_default(),
                catalog_generation: page.generation,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn update_collection_expiration(
        &self,
        request: Request<api::UpdateCollectionExpirationRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let expiration = expiration_policy(input.expiration).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| {
                catalog.update_expiration(
                    &input.name,
                    input.expected_config_version,
                    expiration,
                    &input.idempotency_key,
                )
            })
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_collection(
        &self,
        request: Request<api::DeleteCollectionRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let operation = self
            .catalog_call(&request_id, move |catalog| {
                catalog.delete(&input.name, &input.idempotency_key)
            })
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_operation(
        &self,
        request: Request<api::GetCollectionOperationRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        let request_id = self.request_id(&request);
        let operation_id = request.into_inner().operation_id;
        let operation = self
            .catalog_call(&request_id, move |catalog| catalog.operation(&operation_id))
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_status(
        &self,
        request: Request<api::GetCollectionStatusRequest>,
    ) -> Result<Response<api::CollectionStatus>, Status> {
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let status = self
            .catalog_call(&request_id, move |catalog| catalog.collection_status(&name))
            .await?;
        Ok(self.response(
            api::CollectionStatus {
                collection_id: status.collection_id.to_string(),
                name: status.name,
                ready: status.ready,
                manifest_generation: status.manifest_generation,
                config_version: status.config_version,
                visible_sequence: status.visible_sequence,
                durable_sequence: status.durable_sequence,
                mutable_segment_state: status.mutable_segment_state.to_owned(),
                index_state: status.index_state.to_owned(),
                pending_reclamation: status.pending_reclamation,
                degraded_reason: status.degraded_reason.unwrap_or_default(),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_storage_status(
        &self,
        request: Request<api::GetStorageStatusRequest>,
    ) -> Result<Response<api::StorageStatus>, Status> {
        let request_id = self.request_id(&request);
        let status = self
            .catalog_call(&request_id, Catalog::storage_status)
            .await?;
        Ok(self.response(
            api::StorageStatus {
                catalog_generation: status.catalog_generation,
                collection_count: status.collection_count,
                mapped_bytes: status.mapped_bytes,
                mapped_file_count: status.mapped_file_count,
                storage_format_version: status.storage_format_version,
                durability_mode: status.durability_mode.to_owned(),
                request_id: request_id.clone(),
                active_manifest_file_bytes: status.active_manifest_file_bytes,
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl DocumentService for ServiceState {
    async fn put_document(
        &self,
        request: Request<api::PutDocumentRequest>,
    ) -> Result<Response<api::DocumentResponse>, Status> {
        Err(self.unimplemented(&request, "document storage begins in Phase 2"))
    }
}

#[tonic::async_trait]
impl QueryService for ServiceState {
    async fn execute_query(
        &self,
        request: Request<api::ExecuteQueryRequest>,
    ) -> Result<Response<api::QueryResponse>, Status> {
        Err(self.unimplemented(&request, "query execution begins in Phase 3"))
    }
}

fn collection_definition(
    input: Option<api::CollectionDefinition>,
) -> Result<catalog::CollectionDefinition, &'static str> {
    let input = input.ok_or("collection definition is required")?;
    let fields = input
        .fields
        .into_iter()
        .map(field_definition)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(catalog::CollectionDefinition {
        name: input.name,
        schema_version: if input.schema_version == 0 {
            1
        } else {
            input.schema_version
        },
        expiration: expiration_policy(input.expiration)?,
        fields,
    })
}

fn field_definition(input: api::FieldDefinition) -> Result<catalog::FieldDefinition, &'static str> {
    let value_type =
        match api::ValueType::try_from(input.value_type).map_err(|_| "value type is invalid")? {
            api::ValueType::String => catalog::ValueType::String,
            api::ValueType::Int64 => catalog::ValueType::Int64,
            api::ValueType::Float64 => catalog::ValueType::Float64,
            api::ValueType::Decimal => catalog::ValueType::Decimal,
            api::ValueType::Date => catalog::ValueType::Date,
            api::ValueType::Timestamp => catalog::ValueType::Timestamp,
            api::ValueType::Boolean => catalog::ValueType::Boolean,
            api::ValueType::Bytes => catalog::ValueType::Bytes,
            api::ValueType::Unspecified => return Err("value type is required"),
        };
    let cardinality = match api::Cardinality::try_from(input.cardinality)
        .map_err(|_| "cardinality is invalid")?
    {
        api::Cardinality::Unspecified | api::Cardinality::Scalar => catalog::Cardinality::Scalar,
        api::Cardinality::Array => catalog::Cardinality::Array,
    };
    let index = input
        .index
        .map(|definition| {
            let index_type = match api::IndexType::try_from(definition.r#type)
                .map_err(|_| "index type is invalid")?
            {
                api::IndexType::String => catalog::IndexType::String,
                api::IndexType::Numeric => catalog::IndexType::Numeric,
                api::IndexType::Date => catalog::IndexType::Date,
                api::IndexType::Timestamp => catalog::IndexType::Timestamp,
                api::IndexType::Unspecified => return Err("index type is required"),
            };
            Ok(catalog::IndexDefinition { index_type })
        })
        .transpose()?;
    Ok(catalog::FieldDefinition {
        name: input.name,
        value_type,
        cardinality,
        key: input.key,
        index,
        nullable: input.nullable,
        precision: input
            .precision
            .map(|value| u16::try_from(value).map_err(|_| "decimal precision is too large"))
            .transpose()?,
        scale: input
            .scale
            .map(|value| u16::try_from(value).map_err(|_| "decimal scale is too large"))
            .transpose()?,
    })
}

fn expiration_policy(
    input: Option<api::ExpirationPolicy>,
) -> Result<catalog::ExpirationPolicy, &'static str> {
    let Some(input) = input else {
        return Ok(catalog::ExpirationPolicy::default());
    };
    let document_override = match api::DocumentOverride::try_from(input.document_override)
        .map_err(|_| "document override policy is invalid")?
    {
        api::DocumentOverride::Unspecified | api::DocumentOverride::Deny => {
            catalog::DocumentOverride::Deny
        }
        api::DocumentOverride::ShortenOnly => catalog::DocumentOverride::ShortenOnly,
        api::DocumentOverride::Any => catalog::DocumentOverride::Any,
    };
    Ok(catalog::ExpirationPolicy {
        default_ttl_seconds: input.default_ttl_seconds,
        max_ttl_seconds: input.max_ttl_seconds,
        document_override,
    })
}

fn collection_descriptor(input: catalog::CollectionDescriptor) -> api::CollectionDescriptor {
    api::CollectionDescriptor {
        collection_id: input.collection_id.to_string(),
        name: input.name,
        schema_version: input.schema.version,
        schema_fingerprint: input.schema.fingerprint.to_vec(),
        fields: input
            .schema
            .fields
            .into_iter()
            .map(|field| api::NormalizedField {
                field_id: u32::from(field.field_id),
                name: field.name,
                value_type: api_value_type(field.value_type) as i32,
                cardinality: api_cardinality(field.cardinality) as i32,
                key: field.key,
                index_type: field
                    .index
                    .map_or(api::IndexType::Unspecified, api_index_type)
                    as i32,
                indexed: field.index.is_some(),
                nullable: field.nullable,
                precision: field.precision.map(u32::from),
                scale: field.scale.map(u32::from),
            })
            .collect(),
        config_version: input.config_version,
        expiration: Some(api_expiration(input.expiration)),
        manifest_generation: input.manifest_generation,
    }
}

fn api_value_type(value: catalog::ValueType) -> api::ValueType {
    match value {
        catalog::ValueType::String => api::ValueType::String,
        catalog::ValueType::Int64 => api::ValueType::Int64,
        catalog::ValueType::Float64 => api::ValueType::Float64,
        catalog::ValueType::Decimal => api::ValueType::Decimal,
        catalog::ValueType::Date => api::ValueType::Date,
        catalog::ValueType::Timestamp => api::ValueType::Timestamp,
        catalog::ValueType::Boolean => api::ValueType::Boolean,
        catalog::ValueType::Bytes => api::ValueType::Bytes,
    }
}

fn api_cardinality(value: catalog::Cardinality) -> api::Cardinality {
    match value {
        catalog::Cardinality::Scalar => api::Cardinality::Scalar,
        catalog::Cardinality::Array => api::Cardinality::Array,
    }
}

fn api_index_type(value: catalog::IndexType) -> api::IndexType {
    match value {
        catalog::IndexType::String => api::IndexType::String,
        catalog::IndexType::Numeric => api::IndexType::Numeric,
        catalog::IndexType::Date => api::IndexType::Date,
        catalog::IndexType::Timestamp => api::IndexType::Timestamp,
    }
}

fn api_expiration(value: catalog::ExpirationPolicy) -> api::ExpirationPolicy {
    let document_override = match value.document_override {
        catalog::DocumentOverride::Deny => api::DocumentOverride::Deny,
        catalog::DocumentOverride::ShortenOnly => api::DocumentOverride::ShortenOnly,
        catalog::DocumentOverride::Any => api::DocumentOverride::Any,
    };
    api::ExpirationPolicy {
        default_ttl_seconds: value.default_ttl_seconds,
        max_ttl_seconds: value.max_ttl_seconds,
        document_override: document_override as i32,
    }
}

fn collection_operation(
    value: catalog::CollectionOperation,
    request_id: String,
) -> api::CollectionOperation {
    let state = match value.state {
        catalog::OperationState::Pending => api::OperationState::Pending,
        catalog::OperationState::Completed => api::OperationState::Completed,
        catalog::OperationState::PendingReclamation => api::OperationState::PendingReclamation,
        catalog::OperationState::Failed => api::OperationState::Failed,
    };
    api::CollectionOperation {
        operation_id: value.operation_id,
        state: state as i32,
        collection_name: value.collection_name,
        message: value.message,
        request_id,
    }
}

fn catalog_status(error: CatalogError, request_id: &str) -> Status {
    let (grpc_code, error_code, reason, retryable) = match error {
        CatalogError::Schema(SchemaError::InvalidPrimaryKey) => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidPrimaryKeyType,
            "invalid primary key definition",
            false,
        ),
        CatalogError::Schema(_) => (
            Code::InvalidArgument,
            api::ErrorCode::SchemaViolation,
            "collection schema validation failed",
            false,
        ),
        CatalogError::AlreadyExists => (
            Code::AlreadyExists,
            api::ErrorCode::CollectionAlreadyExists,
            "collection already exists",
            false,
        ),
        CatalogError::NotFound => (
            Code::NotFound,
            api::ErrorCode::CollectionNotFound,
            "collection or operation not found",
            false,
        ),
        CatalogError::ConfigVersionConflict => (
            Code::Aborted,
            api::ErrorCode::ConfigVersionConflict,
            "collection configuration version conflict",
            true,
        ),
        CatalogError::IdempotencyConflict => (
            Code::AlreadyExists,
            api::ErrorCode::IdempotencyConflict,
            "idempotency key was already used for another mutation",
            false,
        ),
        CatalogError::InvalidPageToken => (
            Code::InvalidArgument,
            api::ErrorCode::PageTokenInvalid,
            "invalid or stale page token",
            false,
        ),
        CatalogError::InvalidPageSize | CatalogError::InvalidIdempotencyKey => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidArgument,
            "collection request is invalid",
            false,
        ),
        CatalogError::Format(_) => (
            Code::DataLoss,
            api::ErrorCode::StorageCorruption,
            "catalog storage validation failed",
            false,
        ),
        CatalogError::Io(_) | CatalogError::Poisoned => (
            Code::Internal,
            api::ErrorCode::Internal,
            "catalog operation failed",
            true,
        ),
    };
    typed_status(
        grpc_code,
        error_code,
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn typed_status(
    grpc_code: Code,
    error_code: api::ErrorCode,
    reason: &'static str,
    request_id: String,
    retryable: bool,
) -> Status {
    let detail = api::ErrorDetail {
        code: error_code.into(),
        reason: reason.to_owned(),
        request_id,
        retryable,
    };
    Status::with_details(grpc_code, reason, Bytes::from(detail.encode_to_vec()))
}

fn valid_correlation_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}
