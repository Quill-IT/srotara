use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use prost::Message;
use srotara_api::v1::collection_service_server::CollectionService;
use srotara_api::v1::document_service_server::DocumentService;
use srotara_api::v1::lifecycle_service_server::LifecycleService;
use srotara_api::v1::query_service_server::QueryService;
use srotara_api::v1::{
    CollectionResponse, CreateCollectionRequest, DocumentResponse, ErrorCode, ErrorDetail,
    ExecuteQueryRequest, GetServerInfoRequest, HealthRequest, HealthResponse, PutDocumentRequest,
    QueryResponse, ServerInfo, ShutdownRequest, ShutdownResponse,
};
use srotara_api::{API_VERSION, STORAGE_FORMAT_VERSION};
use tokio::sync::watch;
use tonic::{Code, Request, Response, Status};
use tracing::{info, warn};
use uuid::Uuid;

const REQUEST_ID_HEADER: &str = "x-request-id";

/// Shared lifecycle state for all public services.
#[derive(Clone, Debug)]
pub struct ServiceState {
    node_id: Arc<str>,
    ready: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
}

impl ServiceState {
    /// Creates one node-local service state.
    pub fn new(node_id: String, shutdown: watch::Sender<bool>) -> Self {
        Self {
            node_id: Arc::from(node_id),
            ready: Arc::new(AtomicBool::new(false)),
            shutdown,
        }
    }

    /// Marks the node ready after listener and operational initialization.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    /// Marks the node not ready before graceful shutdown.
    pub fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Whether all Phase 0 readiness gates have completed.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    fn request_id<T>(&self, request: &Request<T>) -> String {
        request
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 128
                    && value.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
                    })
            })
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
        let detail = ErrorDetail {
            code: ErrorCode::Unsupported.into(),
            reason: reason.to_owned(),
            request_id: request_id.clone(),
            retryable: false,
        };
        warn!(request_id, reason, "phase_0_placeholder_called");
        Status::with_details(
            Code::Unimplemented,
            "capability is not available in Phase 0",
            Bytes::from(detail.encode_to_vec()),
        )
    }
}

#[tonic::async_trait]
impl LifecycleService for ServiceState {
    async fn get_server_info(
        &self,
        request: Request<GetServerInfoRequest>,
    ) -> Result<Response<ServerInfo>, Status> {
        let request_id = self.request_id(&request);
        info!(request_id, rpc = "GetServerInfo", "request_completed");
        Ok(self.response(
            ServerInfo {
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
                    "collection-placeholder-v1".to_owned(),
                    "document-placeholder-v1".to_owned(),
                    "query-placeholder-v1".to_owned(),
                ],
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn liveness(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let request_id = self.request_id(&request);
        Ok(self.response(
            HealthResponse {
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
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let request_id = self.request_id(&request);
        let ready = self.is_ready();
        let response = HealthResponse {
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
        request: Request<ShutdownRequest>,
    ) -> Result<Response<ShutdownResponse>, Status> {
        let request_id = self.request_id(&request);
        let reason = request.get_ref().reason.clone();
        self.mark_not_ready();
        let accepted = self.shutdown.send(true).is_ok();
        info!(request_id, reason, accepted, "graceful_shutdown_requested");
        Ok(self.response(
            ShutdownResponse {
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
        request: Request<CreateCollectionRequest>,
    ) -> Result<Response<CollectionResponse>, Status> {
        Err(self.unimplemented(&request, "collection catalog begins in Phase 1"))
    }
}

#[tonic::async_trait]
impl DocumentService for ServiceState {
    async fn put_document(
        &self,
        request: Request<PutDocumentRequest>,
    ) -> Result<Response<DocumentResponse>, Status> {
        Err(self.unimplemented(&request, "document storage begins in Phase 2"))
    }
}

#[tonic::async_trait]
impl QueryService for ServiceState {
    async fn execute_query(
        &self,
        request: Request<ExecuteQueryRequest>,
    ) -> Result<Response<QueryResponse>, Status> {
        Err(self.unimplemented(&request, "query execution begins in Phase 3"))
    }
}
