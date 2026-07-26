# Phase 7 verification

Phase 7 qualifies Srotara as an experimental public build with a fail-closed production profile.

## Implemented

- TLS and optional/required-by-trust-root mTLS through tonic/rustls.
- Bearer token digests and client-certificate digests in predecoded O(1) verifier maps.
- Immutable principal/tenant/role/authentication/listener context.
- Reader, writer, and admin authorization at every Srotara RPC handler.
- Separate data and administration listeners; shutdown rejects the data plane.
- Per-principal request admission and bounded bulk stream items/bytes.
- Production startup refusal for plaintext, missing TLS identity, missing admin listener,
  authentication without an admin identity, reflection, and unsafe listener combinations.
- Owner-only Unix data directory and lock-file permissions.
- Safe typed errors and structured security/audit events without tokens, paths, or documents.
- Windows x64 MSVC, Linux x64 GNU/musl, and OCI amd64/arm64 release definitions.
- Non-root, read-only-root OCI smoke/restart CI.
- Archive checksums, SBOM inclusion, GitHub/Sigstore provenance, and OCI provenance/SBOM.
- Installation, production configuration, upgrades, troubleshooting, capacity, metrics, dashboard,
  alerts, and benchmark documentation.

## Integration evidence

`production_security.rs` starts a real process and proves:

- production startup refusal for plaintext, a missing or shared administration listener,
  anonymous access, a missing administrator identity, and reflection;
- TLS trusted/untrusted roots and mandatory client-certificate transport;
- bearer and mTLS authentication success/failure;
- role authorization and caller-context audit propagation;
- distinct listeners and data-plane shutdown refusal;
- principal quota and bulk-stream quota enforcement;
- secret, path, and document redaction;
- clean authenticated shutdown.

The existing real-server suites continue to cover malformed protobuf, oversized messages, client
deadlines/cancellation, slow streaming/backpressure, crash recovery, V1 fixtures, and all engine
operations. CI runs them in parallel with isolated data.

The OCI job runs the built image as UID/GID 65532 with a read-only root, bounded `/tmp`, a writable
data bind, and no privileged mode. It loads/gets data through the generated driver, shuts down,
restarts the same volume, verifies the document again, and requires exit code zero.

## Load evidence

`security_load.py` runs identical development and production profiles against the real server. It
loads documents, performs concurrent point reads across principals, executes equality and
correlated batch queries, restarts/shuts down through the correct listener, and reports TLS/auth
overhead and per-worker p99 fairness.

The initial Windows local qualification at 1,000 documents/reads, four principals, and two workers
completed with zero errors and all eight correlated query items:

- development p99: 1,769 microseconds;
- production TLS+mTLS+authorization p99: 1,027 microseconds;
- secure p99 review threshold: at most 200% overhead;
- fairness p99 ratio: 1.069.

The small negative measured overhead is sampling noise, not a performance claim. Hosted Windows and
Linux CI retain the JSON reports and apply the same review threshold.
