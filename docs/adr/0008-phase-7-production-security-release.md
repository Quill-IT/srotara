# ADR 0008: Phase 7 production security and release boundary

- Status: accepted
- Date: 2026-07-25

## Context

Srotara is a cache, but it stores application documents, accepts mutations, and exposes destructive
administration operations. “Not a source of truth” reduces durability requirements; it does not
make plaintext, anonymous access, unsafe listeners, or unbounded requests acceptable.

The design was checked against established primary sources:

- [gRPC authentication guidance](https://grpc.io/docs/guides/auth/) uses TLS for server identity
  and encryption, optional mutual TLS for client identity, and metadata/interceptors for token
  credentials.
- [Redis security guidance](https://redis.io/docs/latest/operate/oss_and_stack/management/security/)
  treats the service as trusted-network infrastructure and warns against direct unprotected
  exposure.
- [Redis ACLs](https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/) separate
  authenticated users and permissions rather than relying on one process-wide password.
- [Docker multi-platform builds](https://docs.docker.com/build/building/multi-platform/) publish a
  manifest that selects the native architecture-specific image.
- [GitHub artifact attestations](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations)
  bind release subjects to their repository, commit, workflow, and build identity.

## Decision

1. Production requires TLS on a data listener and a distinct TLS administration listener.
2. The standard gRPC health service is intentionally unauthenticated and reveals only serving
   state. Every Srotara RPC requires an authenticated caller in production.
3. V1 supports bearer tokens stored only as SHA-256 digests and client certificates identified by
   the SHA-256 digest of their DER encoding. Clear tokens are never stored in configuration.
   Credential verifiers are predecoded into bounded O(1) lookup maps, so authentication does not
   scan every principal on the request path.
4. Caller context contains a stable principal ID, tenant, role, authentication method, and listener
   plane. Roles are ordered `reader < writer < admin`; policy denies by default.
5. The data listener exposes document/query/lifecycle diagnostics. Catalog, storage maintenance,
   and shutdown use the administration listener. A development-only combined listener preserves
   the direct single-server workflow.
6. Each principal has a bounded fixed-window request rate. Existing global concurrency bounds remain
   in force. Client-streaming ingestion also has independent item and encoded-byte ceilings, so one
   long stream cannot bypass admission.
7. Production rejects reflection, missing authentication, missing admin identities, missing TLS
   material, remote plaintext, and non-distinct fixed administration addresses before readiness.
8. Unix production data directories are forced to owner-only `0700`; the lock file is `0600`.
9. Audit events contain correlation, principal, tenant, action, outcome, and reason codes. Tokens,
   documents, private keys, and filesystem paths are excluded.
10. The release matrix is Windows x64 MSVC, Linux x64 GNU, Linux x64 musl, and OCI
    `linux/amd64`/`linux/arm64`. Archives have SHA-256 manifests and GitHub/Sigstore build
    provenance; OCI builds include provenance and SBOM attestations.

## Consequences and limits

- Baseline V1 authorization is role-based. Collection/field-specific policy and federated OIDC are
  future compatible additions; handler authorization is centralized so they do not require storage
  format changes.
- Certificate and principal changes require restart in V1. A later phase may add atomic credential
  reload.
- Fixed-window admission is deliberately cheap. It bounds abuse without placing a heap allocation
  or asynchronous policy lookup in the ordinary document/query path.
- Health checks must be network-restricted because they are anonymous. They expose no catalog,
  identity, topology, path, or document data.
- GitHub attestations establish provenance, not correctness. Consumers must verify the repository
  identity and digest before trusting an artifact.
