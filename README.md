# Srotara

Srotara is a source-available, mmap-native cache engine written in
Rust. Phase 0 establishes its versioned gRPC API, secure server lifecycle, test foundation,
and cross-platform release pipeline.

The server and core-engine source are licensed under the Server Side Public License,
Version 1 (SSPL v1.0). This project is source-available and is not described as OSI open
source.

## Phase 0 capabilities

- Versioned `srotara.v1` Protobuf API
- Server information, liveness, readiness, graceful shutdown, and standard gRPC health
- Placeholder collection, document, and query services with typed error details
- YAML configuration with strict version and field validation
- Loopback-only plaintext development listener
- Exclusive data-directory locking
- Structured JSON logging and request IDs
- Real-process integration-test harness with isolated ports and directories
- Deterministic future-phase dataset generator and lifecycle load test
- Windows x64 and Linux x64 package workflows

Persistent records and indexes begin in Phase 1. Phase 0 intentionally does not introduce a
temporary heap-native storage model.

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

Version diagnostics:

```text
cargo run --locked --bin srotara-server -- --version
```

## Test

The lifecycle integration suite starts the actual compiled server executable. Each test owns
an OS-assigned port and an isolated temporary data directory.

```text
cargo test -p srotara-server --test lifecycle --locked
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

See `docs/platform-support.md` for platform tiers and `docs/adr/0001-phase-0-lifecycle.md`
for Phase 0 design evidence.
