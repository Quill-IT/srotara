# Phase 2 Verification

Phase 2 implements canonical records, the mmap-native primary path, document CRUD, bounded
streaming ingestion, cache-async recovery, and basic immutable sealing.

## Delivered behavior

- Every V1 scalar and one-dimensional array type has a checked canonical encoding.
- Flat JSON and typed Protobuf documents share the same schema validation and stored encoding.
- STRING, INT64, and BYTES primary keys use seeded XXH3 open addressing with full-key verification.
- Ordinary point reads borrow STRING/BYTES request storage and encode INT64 in an eight-byte stack
  value, so canonical key preparation performs no heap allocation.
- Inserts retain stable document IDs across replacement, sealing, restart, and deletion.
- Recovery publishes a mutation frame by writing its length last. Restart accepts only the
  checksummed prefix and fails closed on interior corruption.
- Mutable recovery and primary mappings are capacity bounded. Capacity pressure seals a record
  segment, immutable primary index, and dense document-ID table before creating the next recovery
  generation.
- Creation of recovery generation `N+1` is the Phase 2 seal commit marker for generation `N`.
  Derived current-generation outputs without that marker are rebuilt from the authoritative
  recovery log.
- Readers hold a read view across primary resolution and record decoding, so a generation remains
  mapped while it is in use.
- `PutDocument`, bidirectional `PutDocuments`, `GetDocument`, `BatchGetDocuments`, and
  `DeleteDocument` expose typed errors and correlation IDs.

## Test gates

The workspace gate is:

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo deny check
```

The document integration suite starts real server processes and covers all scalar/array types,
nulls, Unicode, decimals, timestamps, projection, typed input, non-string keys, bulk mixed
results, duplicate item IDs, parallel isolation, replacement, delete, restart, sealing, torn-tail
recovery, and fail-closed interior corruption.

## Load gates

`clients/python/document_load.py` starts a release server, streams documents over the public
bidirectional gRPC API, performs concurrent warm primary-key reads, records ingest/read
throughput and p50/p95/p99/p99.9 latency, and samples server RSS. Its qualification defaults are
one million documents, 100,000 reads, and 16 read workers. Warm primary-key p99 must remain below
2 ms on the declared reference host.

Pull-request/native CI uses a 10,000-document cross-platform smoke profile; the million-document
qualification result is retained separately with host and build details.

The focused Windows `INT64` point-read diagnostic is retained in
`benchmark-results/int64-primary-key-point-read-windows-local.md` with raw before/after JSON. Its
stable one-client result showed +0.28% median throughput, unchanged p50/p95, +2.6% p99, and +0.2%
p99.9 while removing one key-encoding allocation per read. These are local diagnostic results, not
portable service-level claims.

## Phase boundary

Phase 2 intentionally permits multiple immutable primary generations and bounds them to 64.
Phase 6 replaces this basic policy with full manifest-driven compaction, mapped-view retirement,
reclamation, and disk-headroom admission. Equality and range indexes are not inferred from the
primary path; they begin in Phases 3 and 4.
