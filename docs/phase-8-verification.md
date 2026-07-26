# Phase 8 verification

Phase 8 is implemented on `phase/8-wasm-predicates`. Its dependency-policy blocker was resolved by
moving from the vulnerable Wasmtime 35 line to patched Wasmtime 36.0.x and explicitly accepting the
standard `Apache-2.0 WITH LLVM-exception` license used by Cranelift. `cargo deny check` reports
advisories, bans, licenses, and sources as passing.

Implemented surfaces:

- V1 typed row ABI with scalar, ordered/duplicate-preserving arrays, whole-value nulls, canonical
  little-endian encodings, full checked validation, and a future-version boundary.
- Collection-bound immutable function metadata: semantic version, ABI, module SHA-256, detached
  signature/signer metadata, fields, arguments, decimal scale, and resource policy.
- Mmap-native Storage Format V1 function files, atomic restrictive publication, restart recovery,
  append-only deletion tombstones, permanent version non-reuse, and pinned mapping lifetimes.
- Wasmtime without WASI or imports; patched runtime; fuel, a single shared epoch ticker, wall time,
  memory/table/instance, 512-KiB stack, input, boolean-output, candidate, compile-cache, and global
  concurrency bounds.
- `RegisterFunction`, `GetFunction`, `ListFunctions`, and `DeleteFunction` generated gRPC clients and
  server handlers. Mutations require the admin plane and Admin role.
- Query integration after indexed candidates, visibility, and built-in residuals but before
  projection/limit. Cursors bind the exact module and encoded arguments. Only registered fields are
  copied into guest memory.
- Safe transport errors, prompt single-query and batch-timeout cancellation, bounded per-version
  counters, and explain counters for custom candidates/matches.

The real-server integration test registers through gRPC, rejects a duplicate version, writes indexed
candidates containing an undeclared secret, filters them with Wasm, verifies execution order and
explain counters, restarts against the same data directory, executes the pinned version again, lists
it, deletes it, and verifies discovery fails. Unit tests cover digest/import/export validation,
typed ABI corruption, infinite loop, independent wall timeout, memory growth, deep stack, invalid
output/trap behavior, cancellation, concurrency exhaustion, mmap lifecycle, restart, and permanent
version non-reuse. Checked-in freestanding Rust and C guests compile to independent Wasm modules
and pass the same typed-field conformance vector.

Run local qualification with:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --lib --bins --locked
cargo test -p srotara-server --tests --locked
cargo deny check
```

The reproducible load executable `wasm-predicate-load` compares an equivalent native residual with
Wasm over configurable candidate/module/concurrency counts and can mix trapping modules. Production
benchmark publication remains a release/qualification activity; it is not required to trust an
unpublished number committed by a development machine.
