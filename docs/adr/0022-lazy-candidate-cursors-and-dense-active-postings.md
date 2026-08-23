# ADR 0022: Lazy candidate cursors and dense active postings

- Status: Accepted
- Date: 2026-08-23

## Problem and workload

The limit-aware driving-conjunct change avoided some unnecessary `AND` work, but the engine still
materialized a complete request-local `BTreeSet` or `RoaringTreemap` before reading the first
result. Root equality, `OR`, and anchored `NOT` queries therefore decoded tens of thousands of
document IDs even for `LIMIT 1`. The active equality format made this worse: a dense term was a
newest-first mapped posting chain, so producing sorted candidates required traversing, allocating,
sorting, and deduplicating the entire chain.

The target workload is exact string matching over 50,000 documents with dense and sparse terms,
nested `AND`/`OR`/`NOT`, limits 1/10/100/full, mutable and sealed generations, stale postings,
restart, deterministic document-ID ordering, and a hard candidate-work ceiling. Foreground reads
are latency-sensitive; writes remain single-writer and bounded. Secondary data remains rebuildable
from authoritative records.

## Prior art

### Redis Search

Redis Search compiles a query into a tree of read, intersection, union, and negation iterators.
Each node yields one match at a time, and the root feeds a result-processing chain. Its official
design describes lazy, entry-by-entry evaluation with constant intermediate memory.

- <https://redis.io/docs/latest/develop/interact/search-and-query/administration/design/>
- <https://redis.io/docs/latest/develop/ai/search-and-query/administration/overview/>

The fit for Srotara is the pull-based Boolean tree and early stop at the requested result count.
Redis Search's public design does not provide Srotara's mmap corruption, recovery, or deterministic
cross-generation contracts, so those remain local responsibilities.

### Apache Lucene

Lucene's `DocIdSetIterator` provides `advance(target)` and an estimated cost. `ScorerSupplier`
exposes cost before constructing a scorer and receives the expected lead-iterator cost. This lets
conjunctions choose a low-cost lead and seek other clauses forward instead of materializing sets.

- <https://lucene.apache.org/core/10_1_0/core/org/apache/lucene/search/DocIdSetIterator.html>
- <https://lucene.apache.org/core/10_1_0/core/org/apache/lucene/search/ScorerSupplier.html>

Srotara adopts monotonic target seeking and cardinality ordering. It retains authoritative
record/predicate validation as a second phase because its secondary postings intentionally contain
stale replacement history.

### PostgreSQL

PostgreSQL documents its executor as a recursive demand-pull pipeline: each plan-node call returns
one row or exhaustion. Blocking nodes still exist where an operation cannot preserve semantics
incrementally.

- <https://www.postgresql.org/docs/17/executor.html>

This supports an explicit mixed model: Srotara's Boolean tree is lazy, while a leaf whose current
on-disk order cannot support document-ID seeking may remain a bounded blocking source until its
format gains suitable seek metadata.

### Roaring and existing Srotara postings

Roaring's container choice and Srotara ADR 0004 show why dense and sparse postings should not use
one representation. Dense bitmaps provide constant-space word seeking; sparse delta/container
postings avoid universe-sized storage.

- <https://github.com/RoaringBitmap/RoaringFormatSpec>
- <https://arxiv.org/abs/1402.6407>

## Decision

### Pull-based candidate executor

Replace request-wide candidate sets with a monotonic cursor contract:

```text
next_at_or_after(target_document_id) -> candidate or exhausted
```

1. Equality and candidate leaf cursors produce ascending, deduplicated document IDs.
2. `OR` asks every child for its next ID and returns the minimum, naturally deduplicating equal
   child results without building a union set.
3. `AND` orders positive children by cardinality estimate, advances them toward a common maximum,
   and returns only aligned IDs.
4. A directly negated child of an anchored `AND` becomes an exclusion cursor. The executor probes
   it only at positive candidates, so it never constructs the live universe.
5. Standalone sealed `NOT` walks the mapped dense document table lazily. Standalone mutable `NOT`
   originally retained a materialized live-universe fallback; ADR 0023 replaces it with an ordered
   mmap document bitmap cursor.
6. The root interleaves candidate generation with current-record resolution, visibility/TTL
   checks, complete expression evaluation, optional custom predicates, and projection. It stops
   after `limit` valid results, not after `limit` raw postings.
7. Generation roots are merged through the same lazy union. Document ID order and pagination
   remain deterministic across mutable and sealed generations.
8. A request-local work budget charges successful leaf advances and universe probes and fails with
   `ResourceExhausted` above `MAX_QUERY_CANDIDATES`. Root candidates consumed are exposed in
   explain output.

Immutable dense equality postings borrow mapped bitmap words directly and seek by word. Immutable
inline/sparse/Roaring representations use sorted owned leaf cursors. ADR 0023 replaces range owned
leaves with V2 direct-seek block postings and a bounded mutable range cursor. Mutable sparse
equality terms retain their bounded chain decode because their newest-first order cannot provide
ascending seek without an additional structure.

### Dense active-generation equality postings

Promote a mutable chain to a base-relative mapped bitmap when:

- posting additions reach a power of two at or above 4,096; and
- deduplicated IDs have at least 12.5% span density; and
- the preallocated mapping can hold the new block.

The bitmap base is 64-ID aligned, capacity grows geometrically, and growth writes a new complete
block before changing the term slot. Promotion and growth build checksummed words in one bounded
bulk pass. Ordinary inserts validate and replace only the affected checksummed word. Existing chain
or bitmap extents remain valid until seal. Full block details are normative in
`docs/storage-format-v1.md`.

The slot cardinality remains a safe upper bound rather than an exact unique-bit count. Query result
correctness continues to come from current authoritative record resolution and full predicate
validation. On restart, the mutable equality delta is rebuilt from the recovery generation, so an
interrupted derived-index update cannot lose an acknowledged record.

## Correctness and failure behavior

- Every cursor is monotonic. The query advances the next root target to `candidate + 1`, preventing
  duplicate results and guaranteeing termination, including at `u64::MAX`.
- Lazy union is the sorted set union. Alignment of all positive children is the set intersection.
  Rejecting an aligned positive candidate only when an exclusion equals it is set difference.
- Limit-aware driving remains a candidate-superset optimization. The complete expression is still
  evaluated on the current record, so stale postings and deferred conjuncts cannot become results.
- No child posting is truncated to the request limit; early stop happens only after exact record
  validation. Pagination therefore cannot skip a lower valid result.
- All mapped offsets use checked reads. Bitmap headers and every word have CRC32C and reserved-byte
  validation. Corruption fails closed.
- Promotion/growth exhaustion returns budget pressure before mutation. A growth block becomes
  reachable only through the checksummed slot update after the block is complete.

## Alternatives rejected

- **Continue materializing adaptive B-tree/Roaring candidate sets:** preserves set semantics but
  repeats work proportional to complete postings and allocates before the first result.
- **Use a B+ tree per mutable term:** provides ordered seeks but adds pointer/page update and space
  amplification to dense sequential postings. A bitmap is materially smaller and faster for this
  measured density class.
- **Use one mutable bitmap for every term:** sparse and high-span terms would suffer severe space
  amplification. They remain chains until density and cardinality justify promotion.
- **Use a segment tree for equality or candidate execution:** segment trees answer aggregate range
  questions, not ordered membership iteration, and add update/storage cost without helping exact
  string matches.
- **Materialize the full universe for anchored `NOT`:** correct but makes work proportional to the
  collection instead of the positive anchor.
- **Remove checksums or authoritative validation:** can improve a microbenchmark but violates
  corruption, stale-posting, and recovery guarantees.

## Verification

Unit coverage verifies every immutable posting representation through the cursor, Boolean
merge/intersection/exclusion/deduplication, dense mutable promotion, duplicate bits, seeks, a
base-relative high-ID generation, geometric growth in both directions, and normal mapped index
behavior.

The real-server query suite uses the public gRPC/driver surface. A new 4,200-document scenario
forces active bitmap promotion, leaves a stale dense bit through replacement, proves `LIMIT 1`
consumes only the stale ID and first live ID, restarts the process, rebuilds the mutable index, and
proves the same result and explain behavior. Existing public tests cover nested Boolean expressions,
null/arrays, ranges, pagination, TTL, corruption quarantine, replacement, deletion, and restart.

Five fresh-process, release-mode runs used 50,000 deterministic documents, 128 MiB generation
mappings, and the same dense/sparse `AND`/`OR`/`NOT` × 1/10/100/max matrix before and after. Reported
values are medians:

| Workload | Throughput before → after | p50 µs | p95 µs | p99 µs | p99.9 µs |
|---|---:|---:|---:|---:|---:|
| Mutable dense equality, limit 1 | 1,360 → 384,246 (+28,164%) | 720.89 → 2.50 | 840.19 → 2.50 | 932.86 → 2.60 | 1,229.82 → 10.21 |
| Mutable dense equality, limit 10 | 1,318 → 67,935 (+5,055%) | 740.86 → 13.90 | 869.38 → 17.01 | 1,020.41 → 19.01 | 1,282.05 → 36.32 |
| Mutable dense equality, limit 100 | 1,155 → 8,683 (+652%) | 830.98 → 107.52 | 966.14 → 123.52 | 1,128.45 → 148.09 | 1,277.95 → 211.20 |
| Mutable dense equality, max 10,000 | 76 → 78 (+3.6%) | 12,402.69 → 11,935.74 | 13,369.34 → 13,344.77 | 13,369.34 → 13,344.77 | 13,369.34 → 13,344.77 |
| Mutable dense OR, limit 1 | 1,213 → 327,011 (+26,866%) | 808.45 → 2.90 | 979.97 → 3.00 | 1,195.01 → 3.10 | 1,413.12 → 6.10 |
| Mutable selective AND NOT, limit 1 | 430 → 257,513 (+59,820%) | 2,293.76 → 3.60 | 2,762.75 → 4.00 | 3,072.00 → 4.50 | 3,565.57 → 10.30 |
| Sealed dense equality, limit 1 | 1,395 → 404,057 (+28,863%) | 700.93 → 2.30 | 817.15 → 2.50 | 964.61 → 2.50 | 1,511.42 → 28.30 |
| Sealed dense equality, max 10,000 | 71 → 76 (+7.1%) | 13,008.90 → 12,001.28 | 18,333.69 → 17,170.43 | 18,333.69 → 17,170.43 | 18,333.69 → 17,170.43 |
| Sealed dense OR, limit 1 | 1,262 → 295,998 (+23,363%) | 775.17 → 3.10 | 916.99 → 3.30 | 1,160.19 → 3.40 | 1,613.82 → 6.90 |
| Sealed selective AND NOT, limit 1 | 424 → 246,002 (+57,963%) | 2,310.14 → 3.90 | 2,803.71 → 4.00 | 3,061.76 → 4.10 | 3,665.92 → 9.41 |

The dense-write control used seven paired, alternating runs of 50,000 inserts into a 16 MiB mapped
delta. Median throughput changed from 2,734,691 to 2,693,283 inserts/s (-1.5%); p50 was unchanged at
0.3 microseconds, p95 improved from 0.5 to 0.4 microseconds, p99 from 1.0 to 0.9 microseconds, and
p99.9 from 1.8 to 1.2 microseconds. The rare promotion/growth maximum increased from 22.9 to 115.7
microseconds. Used mapped arena bytes fell from 2,248,776 to 1,177,928 (-47.6%); preallocated mapped
bytes remained 16,777,216.

The end-to-end query mapping remained 570,425,344 bytes before and after. Small unrelated controls
that complete in about two microseconds showed substantial run-to-run Windows jitter; their ranges
overlapped and no changed candidate code is called by primary-key reads. The one ten-operation
sparse-full row is diagnostic only; the 1,000-operation sparse limit-100 controls changed by -0.1%
mutable and +2.7% sealed throughput, with improved p99 in both.

These are local warm-mapping diagnostics, not public Redis/Dragonfly/PostgreSQL comparison results
and not release claims. Windows did not provide reliable heap allocation-rate, cold-page-fault, or
I/O attribution for this in-process harness. Linux warm/cold mappings, RSS/heap/allocation rate,
page faults, I/O, concurrent reads/writes, maintenance interference, and larger-than-heap datasets
remain mandatory release-gate runs.

Raw evidence is in `output/candidate-lazy-{before,after}-01..05.json` and
`output/mutable-equality-write-{before,after}-01..07.json`.

## Single-server and cluster impact

The single-server fast path remains a direct local call under one collection-state read. It now
borrows mapped dense words and resolves only candidates demanded by the limit. No coordinator,
network hop, global lock, or heap reconstruction is introduced.

Collection, partition, document, generation, schema, commit, and cursor identities are unchanged.
Document IDs remain partition-local inputs to the cursor tree. Each partition can execute the same
monotonic local plan and stream exact, ordered rows to a future bounded merge/reducer. Retry,
replica freshness, topology epoch, failover, completeness, and CAP contracts are unchanged; the
optimization does not permit stale secondary state to bypass authoritative visibility checks.

The mutable bitmap pointer is a node-local derived offset and is never exposed as a durable
distributed identity. On failover or recovery it is rebuilt from authoritative records. Replicas
must apply the same deterministic document ordering and format version, but need not reproduce
physical offsets.
