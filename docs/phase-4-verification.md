# Phase 4 Verification

Phase 4 implements mmap-native ordered range runs and active deltas, typed residual predicates,
absolute TTL visibility and bounded cleanup, deterministic document-ID ordering, and stateless
pagination through the public gRPC API.

## Delivered behavior

- `INT64`, `FLOAT64`, `DECIMAL`, `DATE`, and `TIMESTAMP` have bytewise sortable encodings.
- Numeric/date/timestamp scalar and array indexes support missing, inclusive, and exclusive bounds.
  Multiple qualifying array elements produce one document.
- Immutable range runs are fixed-width, checksummed, sorted mmaps. Active add/remove markers occupy
  a bounded preallocated mmap.
- Every candidate is checked against the newest primary record, expiration, and full expression;
  stale entries from replacement/delete affect work but cannot affect results.
- Typed residual comparisons execute only after an indexed equality/range anchor reduces the
  candidate space.
- Results are ordered by stable collection-local document ID. Cursors are bound to collection,
  schema, expression, and projection and reject corruption or cross-query reuse.
- TTL reads are immediately invisible at the absolute expiration boundary. Background cleanup
  writes bounded tombstones and reports `expired_documents_cleaned`.

## Test gates

The complete gate is:

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo deny check
```

Component tests cover immutable and mutable range mapping, inclusive/exclusive bounds, duplicate
document suppression, signed/decimal/float ordering, zero normalization, and indexed NaN rejection.

The real-process integration suite starts the server, loads an isolated dataset, forces immutable
generation publication, restarts the server, and checks scalar and array ranges, negative float
boundaries, calendar dates, timezone timestamps, indexed plus residual expressions, exact limits,
all-page no-duplicate/no-omission behavior, cursor tampering, cross-query cursor rejection, TTL
logical invisibility, and bounded cleanup metrics. Existing equality, Boolean, corruption
quarantine, document, catalog, lifecycle, batch, and bootstrap suites remain required.

## Load gate

`clients/python/query_load.py` starts a release server and loads flat JSON only through generated
gRPC drivers. Its fixed-seed oracle mixes unique equality, lower-cardinality equality, and random
inclusive integer ranges, validates array membership, paginates a 1,000-document result in
113-document pages, samples latency/RSS, and validates range lookup again after restart.

Native Windows x64 and Linux x64 CI run the smaller 10,000-document/100,000-operation profile on
every phase branch and on `main`.

The retained Windows x64 qualification report is
`benchmark-results/phase-4-million-range-query-windows-local.json`:

- 1,000,000 documents, seven indexes, and zero item errors;
- 4,884 ingested documents/second;
- 10,000,000 fixed-seed oracle operations and 10,001 real server queries;
- 1,844 microseconds p50, 6,066 microseconds p95, 6,488 microseconds p99, and 7,839
  microseconds p99.9;
- approximately 897 MB RSS after ingest and 882 MB after queries;
- mapped restart and validation in 2,547 ms.

The recorded p99 remains below the Phase 4 10-ms selective-query engineering target. These figures
describe the recorded host and are not portable service-level guarantees.

## Phase boundary

Phase 4 provides single-query range, TTL, residual, and pagination behavior. Correlated parallel
multi-query streaming begins in Phase 5. Physical stale-entry elimination and mapped generation
reclamation remain Phase 6.
