# ADR 0004: Phase 3 Equality Dictionaries and Adaptive Postings

- Status: accepted for Phase 3
- Date: 2026-07-25

## Context

Phase 3 needs mmap-native exact-value indexes for scalar fields and array membership, efficient
Boolean set operations, bounded mutable behavior, and validation against the authoritative primary
version. One posting representation is not efficient across singleton, sparse, clustered, and
near-universe terms.

## Prior art

- Apache Lucene separates its term dictionary from postings and uses singleton IDs, delta-encoded
  tails, packed blocks, and skip metadata. That separation permits dictionary lookup without
  decoding unrelated postings.
- Roaring bitmaps split integer space into containers and choose array or bitmap containers by
  local density. Published research shows that this hybrid supports fast intersection, union, and
  difference without forcing dense storage for sparse sets.
- RocksDB’s LSM design keeps recent mutations in a bounded mutable structure and publishes
  immutable sorted files. Srotara applies that generation model without copying immutable indexes
  into a heap-wide map.

Primary references:

- <https://lucene.apache.org/core/4_10_3/core/org/apache/lucene/codecs/lucene41/Lucene41PostingsFormat.html>
- <https://arxiv.org/abs/1402.6407>
- <https://arxiv.org/abs/1709.07821>
- <https://github.com/RoaringBitmap/RoaringFormatSpec>

## Decision

Each sealed generation has two immutable mapped files:

1. a sorted exact-term dictionary keyed by `(field_id, value_type, canonical_value_bytes)`;
2. a postings file addressed by dictionary posting ordinal.

The builder selects one representation reproducibly:

- inline for at most four document IDs;
- unsigned delta-varint for small sparse postings;
- a portable Roaring-style high-48/low-16 container layout for larger sparse or clustered sets;
- a base-relative dense bitmap when span density is at least 12.5%.

Array elements use the scalar canonical encoding and are deduplicated per document before adding a
posting. Null has an explicit term flag and never aliases empty string/bytes/array.

The active recovery generation has a bounded mapped exact dictionary. Its open-addressed slots
verify complete term bytes and point to append-only document-ID posting chains. Replacement and
delete nodes need not edit older chains: a second bounded mapped document-ID table resolves each
candidate directly to the newest recovery reference, and the engine validates the complete
predicate against that record. Stale additions therefore affect work, not correctness. Phase 6
compaction removes them.

Boolean execution orders `AND` children by estimated cardinality, performs sorted intersection,
union, and live-universe difference, and enforces a configured candidate ceiling.

Transient Boolean candidate state is adaptive. Sets below 4,096 document IDs remain a
`BTreeSet<u64>` to preserve selective-query latency. At 4,096 IDs they promote to a bounded
`RoaringTreemap`; intersection results demote when their cardinality falls below the threshold.
The request-state bitmap is never canonical storage, never survives the request, and remains
bounded by the query candidate ceiling. Immutable posting files continue to use Srotara's validated
mmap format rather than a heap serialization owned by a dependency.

## Consequences

- Exact lookup does not scan immutable record segments.
- Selective active-generation lookup does not scan or decode unrelated current records.
- Full-key/value verification prevents hash or prefix collisions.
- Large complements remain proportional to the live universe and are explicitly resource-bounded.
- Large Boolean combinations use bitmap set algebra without penalizing small selective postings.
- The Phase 3 builder uses a bounded heap budget while sealing. Exceeding it applies write
  backpressure instead of allowing unbounded allocation.
- Cluster routing remains above this local index. Posting document IDs are collection-local and
  never encode node ownership.
