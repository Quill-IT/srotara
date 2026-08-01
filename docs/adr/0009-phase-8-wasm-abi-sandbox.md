# ADR 0009: Phase 8 WebAssembly ABI and sandbox boundary

- Status: accepted
- Date: 2026-07-26

## Context

Phase 8 adds deterministic custom predicates to indexed queries without allowing tenant code to
access the filesystem, network, clocks, randomness, environment, processes, undeclared document
fields, or another cache query. The request path must execute already-validated, version-pinned
modules only after indexed candidate reduction and must bound CPU, time, memory, output,
candidates, compilation, instances, and queues.

Relevant established systems and runtimes were reviewed:

- [Wasmtime resource limiting](https://docs.wasmtime.dev/api/wasmtime/struct.Store.html) associates
  guest state and limits with one store; fuel, epoch interruption, and store limiters bound guest
  execution independently of guest cooperation.
- [Redis Functions](https://redis.io/docs/latest/develop/programmability/functions-intro/) treats
  code as a named, persisted database artifact compiled at load time rather than accepting and
  compiling source on every invocation. Redis function execution is atomic but blocks the server,
  which does not fit Srotara's concurrent latency goals.
- [Aerospike UDF management](https://aerospike.com/docs/database/manage/cluster/udfs/) registers
  modules administratively and caches execution states. Its documented latency and sandbox
  hardening concerns support bounded pools and deny-by-default capabilities, while its optional
  native-module path is unsuitable for an in-process untrusted boundary.

## Decision

1. The V1 guest contract is row-oriented and exports `srotara_predicate_v1(i32, i32) -> i32`.
   The arguments are an offset and length into guest linear memory containing one canonical input
   frame. Return value `0` is false and `1` is true; every other value is an ABI violation.
2. The host writes only declared document fields and typed query arguments into the input frame.
   A guest has no host callback for reading fields, querying storage, logging values, or allocating
   host resources.
3. The canonical input encoding is specified in `docs/wasm-guest-abi-v1.md`. Integers and lengths
   are little-endian, strings are UTF-8, floating-point values use IEEE-754 bits, and arrays are
   homogeneous. The encoding is independent of host layout, pointer width, locale, and platform.
4. Registration rejects every import, unknown export, missing required memory/export, malformed
   signature, digest mismatch, duplicate name/version, unsupported proposal, and policy value
   outside configured bounds. WASI is never linked.
5. Name plus semantic version identifies an immutable collection-bound registration. SHA-256 binds
   the exact module bytes; mapped metadata separately binds ABI, fields, arguments, resource policy,
   collection, signer identity, and detached signature bytes.
6. Canonical module bytes and metadata use Storage Format V1 function files and are accessed through
   validated read-only mappings. Publication is write-new, flush, rename, and re-open validation;
   deletion appends an immutable tombstone and published files are never modified in place.
7. Compilation happens on blocking registration/query workers, never on an async request executor.
   One serialized compile admission gate, a bounded process-wide compiled-module cache, and bounded
   process-wide instance concurrency apply before creating Wasmtime state.
8. Each invocation receives fresh or proven-reset memory and a Wasmtime store configured with fuel,
   epoch deadline, stack, linear-memory, table, instance, output, and candidate limits. Traps fail
   the query with a stable safe error by default.
9. Query planning requires a positive indexed predicate before a Wasm predicate. Explain exposes
   predicate candidates/matches; bounded per-version counters expose invocations, candidates,
   duration, fuel, traps, timeouts, cancellation, and admission rejection.

## Consequences

- The single-server fast path is unchanged when no Wasm predicate is present. A Wasm query adds no
  network hop and invokes only after local mmap-native index reduction.
- Function identity includes collection, normalized name, semantic version, ABI version, and digest;
  these logical identities remain valid when collections are partitioned. Physical mapped offsets
  are never exposed.
- Registration and deletion are control-plane operations. Future replication must publish immutable
  bytes by digest and make retries idempotent. A stale replica may execute only the version pinned by
  the accepted query contract or fail explicitly; it cannot substitute another version.
- No new CAP tradeoff is introduced in single-server mode. Cluster registration will require the
  consistent control plane; availability cannot silently replace missing function metadata.
- Row encoding costs bounded copying of declared fields per candidate. This is accepted for V1
  isolation and simplicity; candidate reduction and benchmarks guard amplification. A future
  version may add an Arrow batch ABI under a distinct ABI identifier.

## Verification

- Golden ABI vectors covering scalar, array, null, offsets, corruption, and canonical ordering.
- Mmap function-file golden, truncation, checksum, wrong-kind, wrong-version, and restart tests.
- Real-server registration/get/list/delete/version-pinning tests through gRPC.
- Import/export, digest, signature-metadata, undeclared-field, scalar/array/null tests.
- Infinite-loop, memory-growth, deep-stack, huge-output, trap, timeout, cancellation, pool and cache
  exhaustion tests mixed with ordinary key/query traffic.
- Before/after query workloads across candidate counts, recording throughput, p50/p95/p99/p99.9,
  fuel, allocations, heap, mapped/resident bytes, and warm/cold mappings.
