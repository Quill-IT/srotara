# Phase 0 verification report

**Implementation version:** `0.1.0-alpha.1`  
**Verification date:** July 25, 2026  
**Status:** Implementation complete and qualified locally under the Srotara identity. Native
Linux and full nightly qualification are performed by the repository workflows.

## Requirements and invariants satisfied

- Separate Rust crates establish server, API, catalog, storage, index, query, functions,
  observability, integration-test, and benchmark boundaries.
- Rust 1.88.0 and the complete dependency graph are pinned.
- The official SSPL v1.0 text is included verbatim; package metadata reports `SSPL-1.0`.
- `srotara.v1` defines lifecycle, server information, typed errors, and placeholder collection,
  document, and query services.
- Tonic serves custom lifecycle APIs and standard `grpc.health.v1`.
- Plaintext is limited to loopback development listeners. Remote plaintext and plaintext
  production mode fail before binding.
- One process owns a data directory through an exclusive OS file lock held for its lifetime.
- Structured JSON logs contain request IDs and bounded, safe startup errors.
- The server has bounded message sizes, request concurrency, HTTP/2 streams, and request timeouts.
- Shutdown RPC and Ctrl+C both drive graceful shutdown and remove readiness-discovery state.
- No canonical persistent records or heap-native placeholder catalog were introduced before
  Storage Format V1.

## Prior art and selected patterns

The lifecycle ADR records primary-source review of Tonic standard gRPC health, Redis protected
network defaults, and RocksDB exclusive database-directory locking. Srotara combines the standard
health protocol, stricter loopback plaintext defaults, and an OS lock rather than a stale PID
file.

## Real-server integration evidence

`cargo test --workspace --all-targets --locked --no-fail-fast`

- 4 focused configuration component tests passed.
- 10 public-surface, real-process integration tests passed.
- The integration tests cover startup, liveness, readiness, server information, standard gRPC
  health, request-ID correlation, graceful shutdown, strict/unsupported configuration, exclusive
  directory locking, unique parallel ports/directories, remote plaintext rejection, typed
  placeholder errors, oversized input, malformed Protobuf, deadline/cancellation behavior,
  forced termination, stale-lock recovery, and version diagnostics.
- The harness starts the actual Cargo-built binary, uses OS-assigned ports and unique temporary
  directories, polls readiness with a monotonic deadline, terminates children on drop, cleans
  successful runs, and retains failed-run diagnostics under `SROTARA_TEST_ARTIFACT_ROOT` in CI.

## Static, supply-chain, and packaging evidence

- `cargo fmt --all --check` passed.
- `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings` passed.
- `cargo deny check` passed for advisories, dependency sources, allowed licenses, and bans.
  Multiple transitive versions are warnings for review, not hidden failures.
- Cargo CycloneDX generated a valid JSON SBOM for `srotara-server` with 137 components.
- The official LICENSE file was byte-compared with MongoDB's SSPL v1.0 source; SHA-256:
  `09d99ca61eb07873d5334077acba22c33e7f7d0a9fa08c92734e0ac8430d6e27`.
- The Windows x64 release binary was packaged, extracted into a clean directory, started by the
  generated Python client, queried for version/liveness/readiness, shut down through gRPC, and
  verified to exit successfully without a stale readiness file.
- GitHub Actions definitions provide native Windows x64 and Linux x64 validation, integration
  tests, generated Python-client tests, SBOM inclusion, checksums, packages, package smoke tests,
  test evidence, and tagged release publication from the exact qualified commit.

## Deterministic dataset

Two independently generated 1,000-record flat JSONL datasets using seed `20260725` were
byte-identical:

- SHA-256: `77ebfaac6319c981f227a43727f382879b0ad156463776c45b7dc97e4e96a9a3`
- 64 expected categories
- 91 empty arrays
- 77 null values
- Repeated array elements and Unicode examples included
- No nested object or nested-array values

## Local performance evidence

The release-mode Windows x64 short baseline used 20 independent clients for five seconds:

| Metric | Result |
|---|---:|
| Calls | 356,449 |
| Errors | 0 |
| Throughput | 71,265 calls/second |
| Unary p50 | 271 μs |
| Unary p95 | 415 μs |
| Unary p99 | 502 μs |
| Unary p99.9 | 639 μs |
| Connection p50 | 994 μs |
| Connection p99 | 1,478 μs |

This is engineering evidence from one development host, not a portable product guarantee.
The benchmark harness also checks steady-state RSS and handle growth.

A local ten-cycle start/stop process and handle soak passed. The nightly workflow runs the
normative 100-cycle soak and 100-client/five-minute load test and preserves its JSON evidence.

## Single-server, cluster, CAP, and mmap impact

- The single-server lifecycle path is direct and has no coordinator, consensus, or extra network
  hop.
- Stable node and API identities leave room for future topology epochs without baking local
  paths or socket addresses into logical engine data.
- Phase 0 stores no user data and introduces no data-plane CAP choice.
- Storage format is advertised as zero. The lock and readiness file are operational state, not
  canonical records or indexes.
- Mmap-native catalog, manifest, and schema formats begin in Phase 1; no incompatible placeholder
  format exists to migrate.

## Remaining external qualification

- Native Linux x64 workflow results must pass on GitHub-hosted infrastructure.
- The complete five-minute load and 100-cycle nightly gate is defined for scheduled or manually
  dispatched execution.
- SSPL distribution, contributor terms, and public release remain subject to legal review.
