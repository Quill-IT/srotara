# ADR 0017: Bounded mapped range scan

- Status: Accepted
- Date: 2026-08-21

## Problem and workload

The V1 immutable range index correctly stores sorted `(field, type, sortable value, document ID)`
entries in mmap files, but its lookup path decoded every visited entry into an owned `RangeEntry`,
verified its per-entry checksum again, allocated a key buffer, and inserted every matching document
ID into a `BTreeSet`. Query execution then copied those IDs into another adaptive candidate set.

On a 50,000-record engine workload with 26-27 sealed generations, the five-run median for a
10,000-entry range was 699 queries/s with 1.864 ms p99 even though only one result document was
requested. A public 100,000-record, 16-client gRPC workload scanning 10,000 candidates and
returning one document achieved 6,231 queries/s with 4.647 ms p99. The workload is read-heavy,
latency-sensitive, and must preserve inclusive/exclusive numeric, date, timestamp, scalar, and
array semantics through updates, expiration, restart, and compaction.

## Prior art

### RocksDB

RocksDB exposes sorted iterators that seek to a lower key and advance until an iterator upper bound.
Its prefix-seek guidance also emphasizes constraining iteration to a known key domain and skipping
irrelevant files when prefix metadata permits it.

- [RocksDB Iterator](https://github.com/facebook/rocksdb/wiki/Iterator)
- [RocksDB Prefix Seek](https://github.com/facebook/rocksdb/wiki/Prefix-Seek)
- [RocksDB iterator bounds](https://github.com/facebook/rocksdb/blob/main/include/rocksdb/options.h)

This pattern fits Srotara's one-dimensional sorted immutable runs: locate both ordinals first, then
scan only the contiguous mapped span. RocksDB's LSM merging iterator is not copied because Srotara
still combines partition-local document candidates through its existing generation and visibility
rules.

### Apache Lucene

Lucene numeric points use a tree whose cells expose minimum and maximum packed values. Range
visitors prune cells outside the query and can bulk-visit document IDs for cells fully inside it.
Lucene also exposes fast point/document-count estimates without enumerating every match.

- [Lucene PointValues](https://lucene.apache.org/core/10_0_0/core/org/apache/lucene/index/PointValues.html)
- [Lucene IntersectVisitor](https://lucene.apache.org/core/10_5_0/core/org/apache/lucene/index/PointValues.IntersectVisitor.html)

Srotara adopts min/max pruning, bulk collection, and allocation-free cardinality estimation. A BKD
tree is deferred because changing the accepted V1 file format is unnecessary for the measured
bottleneck and would add format, recovery, compaction, and write-amplification risk.

### Redis Search

Redis Search documents a multi-level numeric range tree, grouped numeric entries, and lazy
iterator-based query execution. Its design avoids expanding every distinct value or materializing
all intermediate query results when a range can be represented by relevant range nodes.

- [Redis Search internal design](https://redis.io/docs/latest/develop/interact/search-and-query/administration/design/)
- [Redis Search technical overview](https://redis.io/docs/latest/develop/ai/search-and-query/administration/overview/)

The pruning and lazy-consumption principles are relevant. A mutable heap-resident multi-level tree
is rejected because it conflicts with Srotara's mmap-native canonical-index requirement and would
increase update and memory amplification.

## Decision

Keep Storage Format V1 unchanged and optimize the read path as follows:

1. When an immutable range file is opened and fully validated, derive one compact `RangeFieldRun`
   for each `(field ID, value type)` span. Each entry stores only the start/end ordinals and copied
   minimum/maximum keys, whose keys are at most 16 bytes.
2. Find a field run by binary search. Reject disjoint ranges from its min/max keys before touching
   individual mapped entries.
3. Binary-search both lower and upper ordinals using borrowed mapped key slices. Inclusive and
   exclusive bounds are incorporated into the searches, so entries outside the range are never
   decoded or scanned.
4. Read only document IDs from the bounded mapped span into one contiguous vector, sort once, and
   deduplicate once. This preserves array “any element” semantics without per-document tree nodes.
5. Expose the entry-span length as a safe upper-bound cardinality estimate. Boolean planning uses
   it without performing a full lookup and materializing candidates a second time.

The mapped file and every entry are still checksum-, ordering-, offset-, length-, and type-validated
when the immutable mapping opens. Hot lookup uses checked slice arithmetic and contains no unsafe
code. Published files remain read-only and mapping ownership is unchanged.

## Rejected alternatives

- **Retain owned entry decoding and `BTreeSet` insertion:** measured allocation and comparison work
  grows with every matching entry and then repeats in the engine candidate set.
- **Build a heap-resident tree for every mapped entry:** improves lookup but violates the bounded,
  mmap-native startup and heap model.
- **Introduce a BKD/B+tree or multi-resolution range format now:** promising for very large or
  multidimensional ranges, but it changes a foundational format without being required for this
  bottleneck.
- **Skip deduplication for scalar fields:** the range file does not currently carry field
  cardinality metadata, and silently applying this to array indexes would produce duplicates.
- **Return a fully lazy iterator directly to query execution:** potentially reduces memory further,
  but boolean `AND`/`OR`/`NOT`, deterministic document-ID ordering, and cross-generation visibility
  currently require an owned candidate set. This remains a future planner/executor change.

## Verification

- Index unit tests cover inclusive/exclusive bounds, duplicate document IDs from multiple matching
  array-style values, absent fields, disjoint-run pruning, and upper-bound cardinality estimates.
- Existing real-server query integration tests cover integer, float, decimal, date, timestamp,
  arrays, residuals, pagination, TTL, update/delete visibility, restart, and corrupt-range
  quarantine.
- Five fresh-process engine runs improved a 10,000-candidate range from 699 to 1,962 queries/s
  (+180.6%); median p99 fell from 1.864 ms to 0.732 ms (-60.7%). One- and 100-candidate throughput
  improved 11.6% and 17.7% respectively.
- Five fresh-process public gRPC runs over 10,000 candidates returning one document improved from
  6,231 to 23,702 queries/s (+280.4%); median p99 fell from 4.647 ms to 1.411 ms (-69.6%). All ten
  runs completed without an error.
- A 100-candidate public workload returning all 100 documents improved from 32,358 to 33,777
  queries/s (+4.4%); p99 fell from 1.006 ms to 0.952 ms (-5.4%). Response validation and encoding
  dominate that workload after candidate generation.

The Windows measurements are local diagnostics, not release claims. Linux warm/cold mmap runs must
still capture heap, allocation rate, mapped bytes, RSS, page faults, I/O, and mixed foreground
reads/writes/maintenance before establishing a published performance baseline.

## Single-server and cluster impact

The single-server fast path remains a direct local mapped lookup with no coordinator or network
hop beneath the transport. The added heap metadata is bounded by immutable range files times
range-indexed fields, not by documents or range entries. Mapped bytes and persistent encodings are
unchanged.

Collection, partition, document, generation, schema, and commit identities are unchanged. Each
partition performs the same local pruning and candidate generation before the existing cluster
router and reducer merge results. Retries, failover, replica freshness, and CAP behavior are
unchanged; this decision introduces no new distributed identity, ordering, or consistency contract.
