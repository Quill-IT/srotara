# Phase 3 Verification

Phase 3 implements mmap-native equality dictionaries and adaptive postings for sealed and active
generations, typed Boolean query execution, array membership, null terms, current-version
validation, explain counters, and the public gRPC query boundary.

## Delivered behavior

- Every indexed scalar uses its canonical record bytes as the exact term identity. Null is an
  explicit term and cannot alias empty strings, bytes, or arrays.
- Array elements create scalar membership postings and duplicate values in one document are
  collapsed.
- Immutable generations publish a sorted dictionary and a separate posting mapping. Posting
  selection is deterministic: inline (up to four IDs), delta-varint sparse, portable
  high-48/low-16 Roaring-style containers, or a base-relative dense bitmap.
- The active generation uses a bounded mmap open-addressed exact dictionary and append-only mmap
  posting chains. A separate bounded mmap document-ID delta provides direct newest-record
  validation.
- `AND` evaluates smallest sets first; `OR` unions candidates; `NOT` subtracts from the
  generation's live-document universe.
- Transient query candidates stay in a tree below 4,096 IDs, promote to Roaring at the threshold,
  and demote after selective intersections. Canonical postings remain mmap-native.
- Replacements, deletes, expiration, and stale postings are filtered by current record metadata and
  a full predicate recheck before a document is returned.
- Query expressions are limited to 32 levels and 1,024 nodes. Candidates are capped at ten million
  and responses at ten thousand documents.
- `ExecuteQuery` accepts typed equality/array-membership predicates, Boolean groups, projection,
  limit, and optional explain counters.

## Test gates

The full workspace gate is:

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo deny check
```

Component tests cover every immutable posting representation, mutable dictionary collisions and
deduplication, direct mutable document lookup, empty generations, Boolean expression limits, and
seal/restart behavior.

The real-process query suite starts an actual server, forces multiple immutable generations, and
checks scalar equality, duplicate array elements, nulls, nested `AND`/`OR`/`NOT`, projection,
replacements, deletes, stale postings, explain output, and restart against independently calculated
expected sets.

## Load gates

`clients/python/query_load.py` starts a release server and loads flat JSON through the public
bidirectional gRPC API. The qualification profile uses one million documents and five indexes. It
then performs ten million fixed-seed oracle operations while sampling 10,001 real gRPC queries
across unique and lower-selectivity terms, validates array membership, samples RSS, restarts the
server, and repeats an exact query.

The retained Windows x64 qualification report is
`benchmark-results/phase-3-million-equality-query-windows-local.json`:

- 1,000,000 documents, five indexes, zero item errors;
- 5,459 ingested documents/second;
- 10,000,000 randomized oracle operations and 10,001 server queries;
- query latency 803 microseconds p50, 1,991 microseconds p95, 2,341 microseconds p99, and
  3,292 microseconds p99.9;
- approximately 516 MB RSS after ingest and 501 MB after queries;
- mapped restart and validation in 1,000 ms.

These figures describe the recorded host and are not portable service-level guarantees. Native
Windows and Linux CI rerun a smaller public-driver profile on every phase branch and on `main`.

## Phase boundary

Phase 3 provides exact equality and Boolean candidate execution. Sortable range encodings, TTL
cleanup, residual predicates, cursor integrity, and formal deterministic pagination begin in
Phase 4. Full stale-posting removal and generation reclamation remain Phase 6 responsibilities.
