# Srotara

Srotara is a source-available, mmap-native cache engine written in Rust. The current Phase 7
foundation includes typed documents, primary and secondary indexes, correlated parallel queries,
manifest-driven compaction, corruption isolation, operational recovery, and a fail-closed
production security/release profile.

The server and core-engine source are licensed under the Server Side Public License,
Version 1 (SSPL v1.0). This project is source-available and is not described as OSI open
source.

## Current capabilities

- Versioned `srotara.v1` Protobuf API
- Server information, liveness, readiness, graceful shutdown, and standard gRPC health
- Collection administration and document services with typed error details
- YAML configuration with strict version and field validation
- YAML and gRPC collection creation with identical schema normalization
- Persistent generation-numbered catalog and per-collection manifests
- Collection get/list/delete, expiration versioning, operation status, and storage status
- Checked little-endian V1 headers, CRC32C blocks, SHA-256 references, and read-only mappings
- Canonical scalar/array record encoding with stable document IDs, versions, tombstones, and TTL
  metadata
- Mmap-native recovery logs, bounded primary deltas, immutable primary indexes, and dense
  document-ID tables
- Unary and streaming gRPC put, get, batch-get, and delete operations
- Fixed, bounded point-read workers with pipelined bidirectional gRPC reads and stage metrics
- Optional development-only RESP3 point reads through `GET`, `HGET`, or `SROTARA.GETINT64`
- Cache-async visible/durable sequences, background flush, valid-prefix crash recovery, and basic
  sealing
- Loopback-only plaintext development listener
- Exclusive data-directory locking
- Structured JSON logging and request IDs
- Real-process integration-test harness with isolated ports and directories
- Deterministic datasets plus lifecycle, catalog, and primary-layout load tests
- Windows x64 and Linux x64 package workflows
- Manifest-driven record/index compaction with bounded maintenance admission and disk headroom
- Secondary-index quarantine and online rebuild while primary reads continue
- Public flush, compact, rebuild, and maintenance-status gRPC operations
- TLS and mTLS transport, bearer/certificate identities, reader/writer/admin roles, and safe audit
  events
- Separate data and administration listeners with per-principal and bulk-stream quotas
- Non-root read-only-root OCI image definitions for Linux amd64/arm64
- Windows x64, Linux x64 GNU/musl, checksums, SBOM, provenance, dashboard, and alert definitions

Phase 4 added typed range/residual predicates, TTL cleanup, deterministic document-ID ordering, and
integrity-bound stateless cursors. Phase 5 added bounded, completion-ordered correlated query
batches over gRPC server streaming. Phase 6 adds manifest compaction, mapped-view retirement,
secondary quarantine/rebuild, and crash-idempotent reclamation. Phase 7 adds production
TLS/mTLS/authentication, role authorization, quota isolation, operational packaging, and release
attestations. The engine does not introduce a heap-wide canonical key map.

## Build

Prerequisites:

- Rust 1.88.0 (automatically selected by `rust-toolchain.toml`)

The Protobuf compiler is vendored through the Rust build and does not need to be installed.

```text
cargo build --workspace --locked
cargo test --workspace --locked
```

## Run

Copy `config/srotara.example.yaml`, choose a private data directory, then:

```text
cargo run --locked --bin srotara-server -- --config config/srotara.example.yaml
```

The example binds only to `127.0.0.1`. Plaintext listeners on non-loopback interfaces are
rejected. Send `Ctrl+C` for graceful shutdown.

For Redis-client experiments, uncomment `resp` in the development configuration. The adapter
accepts RESP3 array/bulk-string commands such as `GET products:42:0`; the segments are collection,
integer key, and stable field ID. It is bounded, preserves pipelined reply order, and uses the same
storage dispatcher as gRPC. It is not a general Redis implementation and is rejected in production
mode until transport authentication is defined.

Production starts from `config/srotara.production.example.yaml` and requires TLS, authentication,
an administrator identity, and a distinct administration listener. See
`docs/production-security.md` before exposing a listener.

Version diagnostics:

```text
cargo run --locked --bin srotara-server -- --version
```

## Test

The lifecycle integration suite starts the actual compiled server executable. Each test owns
an OS-assigned port and an isolated temporary data directory.

```text
cargo test -p srotara-server --test lifecycle --locked
cargo test -p srotara-server --test catalog --locked
cargo test -p srotara-server --test documents --locked -- --test-threads=4
cargo test -p srotara-server --test maintenance --locked -- --test-threads=4
cargo test -p srotara-server --test production_security --locked
cargo test -p srotara-storage --test golden --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
```

Run a short lifecycle load test against a running server:

```text
cargo run -p srotara-benchmarks --bin lifecycle-load -- \
  --endpoint http://127.0.0.1:7777 --clients 100 --duration-seconds 300
```

Generate the deterministic dataset reserved for later storage phases:

```text
cargo run -p srotara-benchmarks --bin generate-dataset -- \
  --records 10000 --seed 20260725 --output artifacts/dataset.jsonl
```

Run the Phase 1 catalog and primary-layout qualification workloads:

```text
cargo run --release --locked -p srotara-benchmarks --bin catalog-load -- \
  --collections 10000 --page-size 250
cargo run --release --locked -p srotara-benchmarks --bin primary-layout-bench -- \
  --keys 1000000 --seed 20260725
```

The nightly native pipeline also starts the release server with 10,000 YAML-defined collections,
paginates them through the generated Python gRPC driver, runs parallel mapped catalog reads during
isolated create/delete churn, and records RSS, mapped bytes, handle stability, and latency.

Run the Phase 2 public-driver load gate (the default is one million streamed documents):

```text
python clients/python/document_load.py \
  --server target/release/srotara-server \
  --records 1000000 \
  --reads 100000 \
  --read-workers 16 \
  --output artifacts/phase2-document-load.json
```

See `docs/installation.md`, `docs/production-security.md`, `docs/operations.md`,
`docs/upgrade-compatibility.md`, `docs/storage-format-v1.md`, `docs/platform-support.md`, and the
accepted architecture decisions under `docs/adr/`.
