# ADR 0006: Phase 5 Correlated Parallel Query Batches

- Status: accepted for Phase 5
- Date: 2026-07-25

## Context

Clients often know several independent cache queries at once. Sending them as sequential unary RPCs
adds round trips and prevents the server from using available cores. A batch must preserve query
identity, allow fast siblings to finish first, bound every queue/task/buffer, and avoid starving
ordinary unary traffic.

## Prior art

- gRPC server streaming amortizes RPC setup and uses HTTP/2 flow control so a slow receiver applies
  backpressure instead of forcing unbounded server buffering.
- gRPC deadlines and cancellation require application work spawned by a handler to stop or discard
  results when the caller is no longer interested.
- Tokio `JoinSet` reports tasks in completion order and aborts owned asynchronous tasks when
  dropped. Tokio semaphores provide a fair bounded admission queue.
- Redis/Valkey client multiplexing and pipelining correlate independent commands over one
  connection instead of imposing response-order head-of-line blocking.

Primary references:

- <https://grpc.io/docs/guides/flow-control/>
- <https://grpc.io/docs/guides/deadlines/>
- <https://grpc.io/docs/guides/cancellation/>
- <https://docs.rs/tokio/latest/tokio/task/struct.JoinSet.html>
- <https://docs.rs/tokio/latest/tokio/sync/struct.Semaphore.html>

## Decision

`ExecuteQueryBatch` is a unary-request/server-streaming RPC. The request carries a bounded list of
items, each with a unique query ID, unique retry-deduplication key, complete typed query, and
optional item timeout. Responses carry batch/query IDs, zero-based chunk sequence, completion flag,
deduplication key, SHA-256 query fingerprint, and either a normal query chunk or typed item error.

A batch owns a FIFO pending queue and a `JoinSet`. At most the configured per-batch parallelism is
spawned. Each task must also hold one process-wide batch semaphore permit. The semaphore limits
batch work only; unary queries keep their independent admission path. Completed tasks are joined
and streamed immediately, so a selective query can complete before an unrelated wide query.

The stream handoff is a bounded Tokio channel. Awaiting channel capacity propagates gRPC/HTTP2
receiver backpressure. Dropping the client stream closes the channel, aborts remaining asynchronous
batch tasks, and stops scheduling pending items. Rust blocking queries are finite and
resource-bounded; a blocking operation that has already started may finish after its wrapper is
cancelled, matching Tokio's documented `spawn_blocking` limitation, but its result is discarded and
its global permit remains held until completion.

An item deadline covers global-permit wait plus execution. One item failure produces one completed
typed error and does not cancel siblings. Configuration bounds batch size, per-batch/global
parallelism, response chunk size, channel capacity, and default timeout.

Metrics are process-wide counters only: batches, items, failures, and current in-flight items. Query
or batch IDs are never metric labels.

## Consequences

- Independent queries use one RPC and one connection while retaining per-query completion/error
  identity.
- Completion-order streaming avoids waiting for a slow sibling before delivering a fast result.
- Memory and task counts remain bounded under slow clients and oversized workloads.
- The server does not cache query results for replay. Drivers safely deduplicate retry responses
  with `(deduplication_key, query_fingerprint, chunk_sequence)`.
- Phase 9 can reuse the same correlated envelope while each item fans out to cluster shards and
  reduces results.

