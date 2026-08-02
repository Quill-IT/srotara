# ADR 0011: Multi-channel saturation and open-loop load client

- Status: accepted
- Date: 2026-08-01

## Context

The existing Rust open-loop client could issue concurrent requests, but every worker cloned one
Tonic `Channel`, so it could not model the independently established connections used by common
Redis-compatible load tests. It also generated only string keys, which prevented it from testing
the SCM item collection's `INT64` primary-key path. Four synchronous Python callers constrained the
observed SCM throughput to approximately concurrency divided by mean latency and did not establish
the server's saturation point.

Primary documentation from established tooling informed the change:

- [memtier_benchmark](https://github.com/redis/memtier_benchmark) uses explicit threads and clients,
  bounded per-connection rate limiting, configurable key generation, and full latency percentiles.
- [gRPC performance guidance](https://grpc.io/docs/guides/performance/) recommends reusing channels
  and stubs, and identifies a pool of independently configured channels as the escape hatch when
  one HTTP/2 connection's concurrent-stream queue limits throughput.
- [Dragonfly's published benchmark](https://github.com/dragonflydb/dragonfly#benchmarks) reports the
  exact memtier thread, connection, pipeline, value-size, and latency settings needed to interpret
  its GET throughput rather than comparing only headline operations per second.

## Decision

1. The existing `open-loop-load` binary remains the shared load client; a duplicate SCM-only client
   is not introduced.
2. `--channels` establishes that many independent Tonic channels before warm-up. Workers are
   assigned to channels round-robin and reuse their client stubs. `channels` must be positive and
   must not exceed the bounded worker count.
3. `--workers` remains the maximum simultaneous unary operations. Open-loop workers retain one
   bounded arrival queue and rejected arrivals remain observable instead of creating unbounded
   tasks. Closed-loop mode keeps exactly one request outstanding per worker to reproduce a
   memtier-style connection saturation run; it is labeled separately because it can exhibit
   coordinated omission.
4. Key-hit and key-miss workloads accept `STRING` and `INT64` keys. Integer ranges use a declared
   inclusive start and are validated against signed 64-bit bounds before traffic begins.
5. Key reads accept an explicit reusable projection field list so full-document, key-only, and
   selected-field workloads can use the same client.
6. Benchmark result schema V3 records channels, key type, integer start, and projection fields.
   Schema V2 remains in the repository for previously published results.
7. A gRPC channel is not claimed to be protocol-equivalent to one memtier Redis connection. Peer
   comparisons must still match hardware, client host, payload, concurrency, arrival rate,
   durability, warm/cold state, and test duration.

## Alternatives rejected

- Increasing Python thread count would retain Python runtime, synchronous gRPC, and JSON parsing as
  possible client bottlenecks and would not provide authoritative load results.
- Treating cloned Tonic channels as independent connections would misstate the transport because
  clones share the underlying HTTP/2 service.
- An unbounded task per arrival could manufacture impressive offered rates while hiding queue and
  memory amplification; it violates the engine's backpressure requirements.
- Replacing open-loop arrivals with only a closed-loop client would conceal queueing collapse and
  coordinated-omission effects near saturation.

## Single-server and cluster impact

This decision changes benchmark tooling only. It does not add a server network hop, storage
identity, consistency behavior, or CAP tradeoff. Single-server calls continue through the public
gRPC API. Future cluster tests can use the same bounded client against a gateway or a smart-routed
endpoint, but must report redirects, topology epochs, retries, and per-node channel pools
separately.

## Verification

- Real-server integration coverage loads deterministic string-key and `INT64`-key collections
  through the public API, invokes the compiled load-client process, and asserts zero errors.
- The integration test verifies V3 channel, key-type, integer-range, projection, completion, and
  latency fields.
- Invalid zero/excess channel counts and overflowing integer ranges fail before traffic starts.
- Saturation runs step offered RPS until rejection, error, p99, or CPU reaches its declared gate and
  record p50, p95, p99, p99.9, RSS, mapped bytes, faults, allocation, I/O, and network counters.
- Linux is the performance authority. Windows runs are functional and diagnostic only.
