# ADR 0015: Point-read transport amortization before RESP compatibility

Status: accepted; bounded dispatcher, streaming, and development RESP3 adapter implemented

## Problem and workload

One-field INT64 reads resolve the mmap primary index in about 1.3 microseconds, but the measured
single-reader unary gRPC p50 is about 172 microseconds and four-CPU throughput saturates around
21,000-23,000 operations per second. The target workload is 100,000 and 1,000,000 keys, one, 16,
and 32 concurrent readers, bounded messages, primary-consistent routing, TLS/auth compatibility,
and warm plus cold/page-fault-sensitive mappings. A transport change must not create a second
storage engine or weaken typed errors, backpressure, cancellation, or cluster redirects.

## Prior art

- [Redis RESP specification](https://redis.io/docs/latest/develop/reference/protocol-spec/) uses a
  length-prefixed request/response protocol with pipelining on persistent TCP connections.
- [Redis pipelining guidance](https://redis.io/docs/latest/develop/using-commands/pipelining/)
  attributes much of the gain to amortized round trips and socket system calls, and requires bounded
  batches because servers retain pending replies.
- [Garnet compatibility guidance](https://microsoft.github.io/garnet/docs/welcome/compatibility)
  uses RESP for the client ecosystem but explicitly documents semantic differences rather than
  claiming perfect Redis compatibility.
- [gRPC performance guidance](https://grpc.io/docs/guides/performance/) recommends long-lived
  streaming for logical flows where avoiding repeated RPC initiation materially helps, while noting
  load-balancing and failure-handling costs.
- [PostgreSQL 18 protocol flow](https://www.postgresql.org/docs/18/protocol-flow.html) permits
  pipelining with the extended query protocol while retaining ordered execution on one server
  connection.
- [tokio-postgres pipelining](https://docs.rs/tokio-postgres/latest/tokio_postgres/#pipelining)
  sends independent requests as a pipeline when their futures are polled concurrently.

RESP is attractive for simple cache commands and existing clients. It has weaker native expression
for Srotara's schemas, typed values, structured queries, per-item errors, topology metadata, and
administration. gRPC streaming retains those contracts but cannot be load-balanced after opening;
Srotara therefore binds a point-read stream to the owner selected by the client and terminates it
with the existing redirect status if ownership is wrong.

## Decision

Use one process-wide, fixed-size point-read dispatcher backed by a bounded MPMC admission queue.
Dedicated blocking threads isolate mmap page faults from Tokio I/O executors, drain ready work up to
a configured microbatch size without adding a timer, and publish queue, execution, response-wait,
batch-size, and rejection metrics. Slow consumers are bounded by per-connection/stream semaphores
and response channels.

`GetInt64Fields` is a bidirectional Protobuf stream over this dispatcher. The first message binds one
collection and stable field ID. Later messages contain only a `uint64` correlation sequence and
`int64` key. Responses may complete out of order and are correlated by sequence. Document and schema
errors are typed per item; routing redirects and malformed stream state terminate the stream.

Retain gRPC as the canonical API. The optional RESP3 adapter is a development-only, loopback-only
data adapter supporting `GET collection:key:field_id`, `HGET collection:key field_id`, and
`SROTARA.GETINT64 collection key field_id`. It accepts only bounded RESP arrays/bulk strings, bounds
connections and per-connection pipelines, preserves response order, and calls the same dispatcher.
Production configuration fails closed until RESP TLS and authentication semantics are specified.

## Rejected alternatives

- Replacing the canonical API with RESP conflicts with the versioned Protobuf contract and would
  force Srotara-specific query, schema, metadata, and error semantics into loosely typed commands.
- Running mmap reads directly on Tokio I/O executors risks blocking those executors on cold mapping
  page faults. Dedicated fixed workers preserve executor responsiveness without one
  `spawn_blocking` scheduling operation per lookup.
- Adding large server-side stream queues could increase apparent throughput while making memory and
  tail latency unbounded under slow consumers.

## Verification and gates

Real-server tests cover success, misses, malformed stream order, cancellation, typed arrays, and
restart. Benchmarks compare the same deterministic data, key sequence, correctness checks, worker
counts, repetitions, and duration for unary and streaming reads, reporting throughput, errors,
p50/p95/p99/p99.9, heap, mapped bytes, RSS, allocation rate, page-fault-sensitive access, and
foreground/maintenance interaction where available.

Proceed to a RESP3 prototype only if streaming does not close the transport gap or RESP client
compatibility is independently required. Accept RESP only with a repeatable material throughput or
tail-latency gain and no correctness, security, memory-bound, or cluster-routing regression.

The initial matched Linux release run recorded a 54.5-63.2% throughput increase in all six 100k/1M and
1/16/32-worker cells. Streaming p99 improved by 19.8-88.3%, with no measured errors. At one million
keys, streaming reached roughly 8.9k, 35.1k, and 35.4k operations per second; the separately run
PostgreSQL comparison remained about 2.10x, 2.37x, and 2.30x faster. The RESP3 prototype gate is
therefore satisfied, while canonical gRPC remains required.

The bounded-dispatcher Linux diagnostic at 100k keys and 16 streams recorded approximately 59.9k
ops/s at depth 1, 128.5k at depth 4, 154.2k at depth 8, 188.4k at depth 16, and 266.4k at depth 32.
Depths 16 and 32 drove p99 to roughly 55-63 ms, so they are rejected as defaults. Depth 4 is the
recommended latency/throughput setting: it exceeded the earlier PostgreSQL 16-client throughput by
about 54%, while keeping p99 near 1.65 ms. Depth 1 remains available when minimizing tail latency is
more important than throughput. These Docker Desktop results are controlled local diagnostics, not
bare-metal release claims.

A later matched transport run used the same process, data, dispatcher, 16 clients, and repetitions
for gRPC and RESP3. At depth 1, RESP3 reached 68.2k ops/s versus 61.4k for gRPC, with p99 591 us
versus 623 us. At depth 4, gRPC reached 137.6k versus RESP3's 98.1k with nearly equal p99
(1.51-1.54 ms), although RESP3 had the better p99.9 (1.96 ms versus 20.86 ms). At depth 8, gRPC
reached 191.9k versus RESP3's 124.2k. Therefore RESP does not replace gRPC: RESP3 is useful for
single-outstanding Redis-client compatibility and stable high-percentile latency, while pipelined
gRPC remains the recommended throughput path.

A subsequent one-million-key comparison removed the earlier PostgreSQL mismatch. Both servers were
limited to four CPUs and 12 GiB; the same client used 16 long-lived connections, the same key
sequence, five two-second warmups plus five-second measurements, five repetitions, prepared
PostgreSQL primary-key reads, and equal outstanding-request depths. At depth 1, PostgreSQL reached
78.5k reads/s versus Srotara's 58.6k, with equal 656 us p99. At depth 4, Srotara reached 123.9k
reads/s versus PostgreSQL's 78.9k, with p99 of 1.86 ms versus 3.17 ms. PostgreSQL executes a pipeline
sequentially per connection, whereas Srotara's dispatcher can complete stream items out of order;
the result is therefore a matched native application-path comparison, not a claim that the two
servers have identical internal scheduling or durability architecture.

## Single-server and cluster impact

Single-server mode calls the same local engine directly beneath the adapter. The stream introduces
no durable identity or file-format change. In cluster mode it remains partition-owner-local;
clients reconnect after a topology redirect. Retry, freshness, replication, and current-primary
semantics remain unchanged, so this decision introduces no new CAP tradeoff.
