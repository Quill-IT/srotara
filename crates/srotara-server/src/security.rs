use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use sha2::{Digest, Sha256};
use tonic::metadata::MetadataMap;
use tonic::service::Interceptor;
use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
use tonic::{Code, Request, Status};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::config::{PrincipalConfig, Role, SecurityConfig};

const AUTHORIZATION_HEADER: &str = "authorization";

/// Immutable authenticated identity propagated to every service handler.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallerContext {
    /// Stable configured principal identifier.
    pub principal_id: Arc<str>,
    /// Stable configured tenant identifier.
    pub tenant: Arc<str>,
    /// Granted role.
    pub role: Role,
    /// Safe authentication method name for audit events.
    pub authentication_method: &'static str,
    /// Listener plane on which the request arrived.
    pub listener_plane: ListenerPlane,
}

impl CallerContext {
    fn development_admin() -> Self {
        Self {
            principal_id: Arc::from("development-anonymous"),
            tenant: Arc::from("development"),
            role: Role::Admin,
            authentication_method: "development",
            listener_plane: ListenerPlane::Combined,
        }
    }
}

#[derive(Debug)]
struct Principal {
    context: CallerContext,
    bearer_digest: Option<[u8; 32]>,
    certificate_digest: Option<[u8; 32]>,
    requests_per_second: u32,
    rate_epoch: AtomicU64,
    admitted: AtomicU32,
}

/// Shared authentication and fixed-window per-principal admission state.
#[derive(Clone)]
pub struct Authenticator {
    required: bool,
    bearer_principals: Arc<HashMap<[u8; 32], Arc<Principal>>>,
    certificate_principals: Arc<HashMap<[u8; 32], Arc<Principal>>>,
    rate_clock: Arc<Instant>,
}

impl Authenticator {
    /// Builds immutable credential lookup state from a validated configuration.
    pub fn new(config: &SecurityConfig) -> Self {
        let mut bearer_principals = HashMap::new();
        let mut certificate_principals = HashMap::new();
        for configured in &config.principals {
            let Some(principal) = principal_from_config(configured) else {
                continue;
            };
            let principal = Arc::new(principal);
            if let Some(digest) = principal.bearer_digest {
                bearer_principals.insert(digest, Arc::clone(&principal));
            }
            if let Some(digest) = principal.certificate_digest {
                certificate_principals.insert(digest, principal);
            }
        }
        Self {
            required: config.authentication_required,
            bearer_principals: Arc::new(bearer_principals),
            certificate_principals: Arc::new(certificate_principals),
            rate_clock: Arc::new(Instant::now()),
        }
    }

    fn authenticate(&self, request: &Request<()>) -> Result<CallerContext, Status> {
        if !self.required {
            return Ok(CallerContext::development_admin());
        }

        let bearer = bearer_digest(request.metadata())?;
        let certificate = request
            .extensions()
            .get::<TlsConnectInfo<TcpConnectInfo>>()
            .and_then(TlsConnectInfo::peer_certs)
            .and_then(|certificates| {
                certificates
                    .first()
                    .map(|certificate| -> [u8; 32] { Sha256::digest(certificate.as_ref()).into() })
            });

        let matched = bearer
            .as_ref()
            .and_then(|digest| self.bearer_principals.get(digest))
            .map(|principal| (principal.as_ref(), "bearer"))
            .or_else(|| {
                certificate
                    .as_ref()
                    .and_then(|digest| self.certificate_principals.get(digest))
                    .map(|principal| (principal.as_ref(), "mtls"))
            });

        let Some((principal, method)) = matched else {
            warn!(
                event = "authentication_denied",
                reason = "invalid_credentials",
                "request authentication denied"
            );
            return Err(Status::unauthenticated("authentication required"));
        };
        self.admit(principal)?;
        let mut context = principal.context.clone();
        context.authentication_method = method;
        debug!(
            event = "authentication_succeeded",
            principal_id = %context.principal_id,
            tenant = %context.tenant,
            authentication_method = context.authentication_method,
            "request identity established"
        );
        Ok(context)
    }

    fn admit(&self, principal: &Principal) -> Result<(), Status> {
        let epoch = self.rate_clock.elapsed().as_secs();
        let observed_epoch = principal.rate_epoch.load(Ordering::Acquire);
        if observed_epoch != epoch
            && principal
                .rate_epoch
                .compare_exchange(observed_epoch, epoch, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            principal.admitted.store(0, Ordering::Release);
        }
        let admitted = principal.admitted.fetch_add(1, Ordering::AcqRel);
        if admitted >= principal.requests_per_second {
            principal.admitted.fetch_sub(1, Ordering::AcqRel);
            warn!(
                event = "request_quota_denied",
                principal_id = %principal.context.principal_id,
                tenant = %principal.context.tenant,
                reason = "principal_requests_per_second",
                "request admission denied"
            );
            return Err(Status::resource_exhausted("request quota exceeded"));
        }
        Ok(())
    }
}

impl fmt::Debug for Authenticator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Authenticator")
            .field("required", &self.required)
            .field("bearer_principals", &self.bearer_principals.len())
            .field("certificate_principals", &self.certificate_principals.len())
            .finish_non_exhaustive()
    }
}

/// Authentication interceptor shared by every non-health service.
#[derive(Clone, Debug)]
pub struct AuthenticationInterceptor {
    authenticator: Authenticator,
    plane: ListenerPlane,
}

/// Network plane used to keep administrative mutations off the data listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListenerPlane {
    /// Documents, queries, and non-mutating lifecycle diagnostics.
    Data,
    /// Catalog, maintenance, shutdown, and administrative diagnostics.
    Admin,
    /// Development-only compatibility listener exposing both planes.
    Combined,
}

impl AuthenticationInterceptor {
    /// Creates an interceptor over shared immutable credential state.
    pub fn new(authenticator: Authenticator, plane: ListenerPlane) -> Self {
        Self {
            authenticator,
            plane,
        }
    }
}

impl Interceptor for AuthenticationInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if self.plane == ListenerPlane::Data
            && request
                .extensions()
                .get::<tonic::GrpcMethod<'_>>()
                .is_some_and(|method| method.method() == "Shutdown")
        {
            return Err(correlated_status(
                &request,
                Code::PermissionDenied,
                "administrative RPC requires the administration listener",
            ));
        }
        let mut context = self
            .authenticator
            .authenticate(&request)
            .map_err(|status| attach_request_id(status, &request))?;
        context.listener_plane = self.plane;
        request.extensions_mut().insert(context);
        Ok(request)
    }
}

/// Rejects a control-plane mutation that arrived on the public data listener.
pub fn authorize_admin_plane<T>(request: &Request<T>) -> Result<(), Status> {
    let Some(context) = request.extensions().get::<CallerContext>() else {
        return Err(correlated_status(
            request,
            Code::Unauthenticated,
            "authentication required",
        ));
    };
    if context.listener_plane == ListenerPlane::Data {
        return Err(correlated_status(
            request,
            Code::PermissionDenied,
            "administrative RPC requires the administration listener",
        ));
    }
    Ok(())
}

/// Enforces one service-handler role after authentication.
pub fn authorize<T>(
    request: &Request<T>,
    required: Role,
    action: &'static str,
) -> Result<(), Status> {
    let Some(context) = request.extensions().get::<CallerContext>() else {
        return Err(correlated_status(
            request,
            Code::Unauthenticated,
            "authentication required",
        ));
    };
    if context.role < required {
        warn!(
            event = "authorization_denied",
            principal_id = %context.principal_id,
            tenant = %context.tenant,
            action,
            reason = "role",
            "request authorization denied"
        );
        return Err(correlated_status(
            request,
            Code::PermissionDenied,
            "permission denied",
        ));
    }
    debug!(
        event = "authorization_succeeded",
        principal_id = %context.principal_id,
        tenant = %context.tenant,
        action,
        "request authorization granted"
    );
    Ok(())
}

fn attach_request_id<T>(mut status: Status, request: &Request<T>) -> Status {
    let request_id = request
        .metadata()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_request_id(value))
        .map_or_else(|| Uuid::new_v4().to_string(), ToOwned::to_owned);
    if let Ok(value) = request_id.parse() {
        status.metadata_mut().insert("x-request-id", value);
    }
    status
}

fn correlated_status<T>(request: &Request<T>, code: Code, message: &'static str) -> Status {
    attach_request_id(Status::new(code, message), request)
}

fn valid_request_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

fn bearer_digest(metadata: &MetadataMap) -> Result<Option<[u8; 32]>, Status> {
    let Some(value) = metadata.get(AUTHORIZATION_HEADER) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| Status::unauthenticated("authentication required"))?;
    let Some(token) = value.strip_prefix("Bearer ") else {
        return Err(Status::unauthenticated("authentication required"));
    };
    if token.is_empty() || token.len() > 4_096 {
        return Err(Status::unauthenticated("authentication required"));
    }
    Ok(Some(Sha256::digest(token.as_bytes()).into()))
}

fn principal_from_config(config: &PrincipalConfig) -> Option<Principal> {
    Some(Principal {
        context: CallerContext {
            principal_id: Arc::from(config.id.as_str()),
            tenant: Arc::from(config.tenant.as_str()),
            role: config.role,
            authentication_method: "configured",
            listener_plane: ListenerPlane::Combined,
        },
        bearer_digest: config
            .bearer_token_sha256
            .as_deref()
            .and_then(decode_sha256),
        certificate_digest: config
            .client_certificate_sha256
            .as_deref()
            .and_then(decode_sha256),
        requests_per_second: config.requests_per_second,
        rate_epoch: AtomicU64::new(0),
        admitted: AtomicU32::new(0),
    })
}

fn decode_sha256(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut result = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high = hex_digit(pair[0])?;
        let low = hex_digit(pair[1])?;
        result[index] = (high << 4) | low;
    }
    Some(result)
}

const fn hex_digit(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_sha256_verifiers() {
        let expected = [0xabu8; 32];
        let encoded = "ab".repeat(32);
        assert_eq!(decode_sha256(&encoded), Some(expected));
    }
}
