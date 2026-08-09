# ADR 0013: INT64 single-field read fast path

Status: accepted for measured implementation

## Problem and workload

SCM-style point reads use an `INT64` primary key, request one known field, omit metadata, and are
latency-sensitive. The existing typed `GetDocument` path is correct and remains the general API,
but it constructs a projection hash set, a document vector, field-name and collection strings,
metadata, and nested typed-document messages for every lookup. The target workload is 100,000 to
1,000,000 records, one to 32 concurrent readers, predominantly reads, cache-async durability, and
single-server p99 sensitivity. Cluster requests must continue routing by the logical integer key.

## Prior art

- [Aerospike selected-bin reads](https://aerospike.com/docs/develop/client/rust/usage/atomic/read/)
  let a key read request only specific bins and can omit record data for metadata-only reads.
- [Redis HMGET](https://redis.io/docs/latest/commands/hmget/) returns only requested hash fields and
  defines work proportional to the requested field count.
- [gRPC performance guidance](https://grpc.io/docs/guides/performance/) recommends channel reuse and
  says long-lived streaming can avoid repeated RPC initiation, but also warns that streams cannot
  be rebalanced after they start and should be adopted only with measured benefit.

These systems optimize projection and wire work without changing the primary-key index. Aerospike
and Redis retain general value containers; Srotara can additionally use its stable normalized
schema field IDs to omit a field-name lookup from the wire request.

## Decision

Add versioned capability `int64-field-fast-path-v1` and unary `GetInt64Field`. Its request contains
collection name, signed integer key, and normalized `uint32 field_id`; its response contains the key
and one existing typed `FieldValue`. The engine stack-encodes the key and decodes only that field.
It does not build the general projection set, `Document`, metadata, JSON, or typed-document wrapper.

The canonical mmap primary index, record format, validation, visibility, expiration, authorization,
error mapping, admission, and routed engine call remain unchanged. A missing key is `NOT_FOUND`; an
unknown or out-of-range field ID and a non-integer collection key are invalid requests. Field IDs
come from the normalized collection descriptor and therefore remain tied to its schema version.

## Rejected alternatives

- A B-tree or B+tree does not address the measured bottleneck. The existing mapped hash lookup is
  about 1.3 microseconds and stays flat between 100k and 1M keys; ordered-tree comparisons add work
  to equality-only reads and are reserved for range access.
- Hashing key strings into an integer identity risks collisions unless original key bytes are still
  verified. It would not improve native integer keys and is not a durable identity.
- A schema-specific SCM response would be faster but would put application fields into the storage
  protocol and would not be reusable across collections.
- Bidirectional streaming may amortize RPC initiation, but it pins routing/load-balancing state and
  adds cancellation/retry complexity. It is a separate measured follow-up if the unary fast path
  proves transport-bound.

## Verification and performance gate

The real-server document integration test covers success, missing key, invalid field ID, typed
arrays, clean shutdown, restart, and mapped recovery through the public gRPC client. Strict lint and
the complete server integration suite remain required. The SCM comparison runs existing
`item-key` and new `item-key-fast` against the same loaded 100k and 1M datasets at 1, 16, and 32
workers and records throughput plus p50/p95/p99/p99.9 and sampled engine stages. The fast path is
retained only if it has no material regression and provides a repeatable benefit.

## Single-server and cluster impact

The single-server path is one direct local engine call below gRPC. Logical identity is collection,
partition, schema version, integer key, and field ID; no mmap offset becomes public. Cluster routing
uses the same typed integer key and current-primary policy as `GetDocument`. Retries remain
idempotent. A stale-replica mode is not introduced, so there is no new CAP tradeoff or silent
consistency downgrade.
