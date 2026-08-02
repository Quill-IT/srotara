# ADR 0012: Typed document wire fast path

- Status: accepted
- Date: 2026-08-01

## Context

Srotara stores canonical records as typed, versioned mmap bytes. The original public read path
decoded projected fields into owned record values, rebuilt a `serde_json::Value` tree, serialized
that tree, wrapped the JSON bytes in Protobuf, and required typed applications to parse JSON again.
Typed writes took the reverse detour: Protobuf values were converted to JSON and then parsed by the
engine. At 100,000 warm SCM item records on the reference 4-core/16-GB Windows host, unary key reads
reached approximately 45,000 operations/second while one bounded 256-key batch resolved roughly
1.42 million logical keys/second. This indicates that per-document materialization, envelope, and
transport work is a material part of the user-visible hot path.

The target workload is selective key and indexed reads, commonly with a small projection, at high
concurrency. Values must preserve exact schema types, existing JSON clients must keep working, and
corrupt mapped records must continue to fail closed. The single-server path must not acquire a
network or cluster abstraction, and future partition responses must preserve the same logical value
contract.

## Prior art

- [Redis RESP](https://redis.io/docs/latest/develop/reference/protocol-spec/) uses length-prefixed,
  binary-safe scalar and aggregate replies. RESP3 adds explicit null, boolean, double, map, set, and
  other reply types; bulk values do not require JSON-style scanning, quoting, or escaping.
- [Dragonfly](https://github.com/dragonflydb/dragonfly) implements the Redis/Memcached APIs and
  therefore keeps its normal cache hot path on their compact protocol values rather than requiring
  a JSON document round trip. Its thread-per-core architecture addresses scheduling and contention;
  that is complementary to, but independent from, Srotara's wire representation.
- [Aerospike records and bins](https://aerospike.com/docs/develop/client/sdk/concepts/data-model/)
  expose records as named, typed bin values. Its documented scalar model preserves integer,
  double, string, boolean, and byte values directly rather than reducing every read to JSON.

Redis/Dragonfly optimize a command-oriented, mostly schema-free cache contract. Aerospike's named
typed values are closer to Srotara's projected documents. Srotara retains Protobuf because its API
already depends on versioned gRPC, deadlines, typed errors, and future cluster metadata.

## Decision

1. The engine's public read result is a transport-independent ordered vector of named logical typed
   values plus metadata. It no longer contains eagerly serialized JSON.
2. JSON remains a backward-compatible adapter. Existing requests default to JSON; callers may opt
   into `TYPED` responses on key, batch-key, single-query, and correlated batch-query operations.
3. Typed responses reuse `TypedDocument`, `TypedField`, and `FieldValue`. Decimal, date, and
   timestamp values remain their canonical strings at the API boundary; fixed-width canonical
   numeric forms remain internal to mapped storage.
4. Typed input is validated directly against the collection schema and converted to canonical
   record fields. It does not pass through `serde_json::Value` or JSON bytes.
5. A projection is validated and compiled to schema fields once per operation. Batch key reads pin
   one collection state read view, visible sequence, durable sequence, and clock observation for
   the bounded batch, then resolve keys in request order.
6. `include_metadata = false` omits document metadata. Per-item batch documents do not repeat the
   outer request ID.
7. Mapped bytes are never exposed as raw pointers, offsets, or borrowed response fields. Record
   checksums, bounds, type, UTF-8, and array validation remain mandatory before values enter a
   response. Protobuf still owns variable-width output buffers.

## Tradeoffs and rejected alternatives

- Returning raw mapped record bytes would minimize transformation but would expose a physical file
  format, complicate mapping lifetimes, couple clients to schema/file versions, and violate the rule
  against physical offsets as distributed identities.
- Replacing the API with JSON-free responses would break existing clients. An explicit response
  format permits gradual migration and benchmark comparison from the same server.
- FlatBuffers, Arrow, or a new custom protocol could reduce some copies, but would introduce a
  second public transport and client ecosystem before typed Protobuf is measured. Protobuf already
  supports every P0 scalar and array shape.
- Retaining eager JSON in the engine and merely adding typed Protobuf at the server would preserve
  the largest avoidable allocation and serialization costs.

The typed path adds generated-client fields and conversion code. Variable-width fields still incur
one owned response allocation/copy because a gRPC response cannot safely borrow from a mapping after
the read view is released. JSON clients retain their former serialization cost by choice.

## Single-server and cluster impact

The single-server fast path is `mapped record -> checked projected values -> typed Protobuf`; it
uses a direct local engine call and one pinned state view per key operation or bounded batch. Stable
collection, partition, document, schema, and commit identities are unchanged. Projection order is
schema order and comparisons remain deterministic.

Partition-local query execution uses the same projected values. A coordinator may encode them in
the requested logical response format, but must not reinterpret values or weaken visibility. Reads
remain idempotent under retry. This change introduces no new consistency level and no CAP tradeoff;
primary, stale, completeness, topology epoch, and retry contracts remain unchanged.

## Verification

- Real-server integration tests write equivalent JSON and typed documents through gRPC, retrieve
  JSON and typed projections, compare logical values, verify metadata omission, and repeat after a
  server restart.
- Batch-key integration tests cover ordered mixed hit/miss results and prove the typed response has
  no JSON payload or repeated per-document request ID.
- Indexed-query and correlated batch-query integration tests compare typed results with the existing
  JSON oracle, including arrays, nulls, decimal/date/timestamp boundaries, projections, and cursors.
- Focused engine tests prove JSON and typed writes produce equivalent mapped records and values.
- The same fully warm 100,000-record native workload records throughput, p50, p95, p99, p99.9,
  serialization and field-decode time, heap/RSS, mapped bytes, allocation, I/O, and errors before
  and after. Open-loop runs at matched rates guard against hidden queueing and coordinated omission.
- Cold mapped reads, concurrent writes, restart/recovery, compaction, and corruption tests remain
  required because validation and mapping safety are not relaxed by the fast path.
