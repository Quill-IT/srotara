# ADR 0019: Contiguous mutable equality posting reduction

- Status: Accepted
- Date: 2026-08-23

## Problem and workload

The V1 mutable equality index maps each exact term to an mmap-backed newest-first posting chain.
Lookup validated every node and inserted every document ID into a heap `BTreeSet`, even though the
result immediately became another candidate representation in the engine. Dense terms therefore
paid one allocation and pointer-tree update per posting plus a final copy.

On a 50,000-record active generation with no sealed files, a term shared by every document achieved
a five-process median of 474 queries/s with 2.728 ms p99 while returning only one projected result.
A 50-document term achieved 189,764 queries/s, showing that dictionary lookup was not the dense
term bottleneck. The change must preserve duplicate posting tolerance, out-of-order document IDs,
checksum and cycle validation, restart recovery, bounded memory, and Storage Format V1.

## Prior art

### Redis Search

Redis Search describes inverted indexes as compact, delta-encoded lists of incrementing internal
document IDs. Its query engine consumes posting iterators lazily, and its skip/top-result indexes
avoid general-purpose tree materialization for each lookup.

- [Redis Search technical overview](https://redis.io/docs/latest/develop/ai/search-and-query/administration/overview/)
- [Redis Search internal design](https://redis.io/docs/latest/develop/interact/search-and-query/administration/design/)

Srotara adopts compact contiguous candidate processing and takes advantage of normally increasing
collection-local document IDs. It retains exact current-primary validation because mutable chains
may contain stale duplicates after replacement.

### Apache Lucene

Lucene exposes term postings through `PostingsEnum`, a `DocIdSetIterator` that advances in document
order and can fill document-ID buffers without constructing a comparison-tree node per hit.

- [Lucene PostingsEnum](https://lucene.apache.org/core/10_4_0/core/org/apache/lucene/index/PostingsEnum.html)
- [Lucene TermsEnum](https://lucene.apache.org/core/9_8_0/core/org/apache/lucene/index/TermsEnum.html)

The relevant pattern is ordered, buffered posting consumption. Srotara's V1 mutable chain is
newest-first rather than an immutable sorted posting, so it detects the common reverse-sorted case
and retains a sort fallback for arbitrary replacement histories.

## Decision

Keep the V1 mapped dictionary, slot, and posting-node format unchanged and replace `BTreeSet`
materialization as follows:

1. Read the checksummed posting count from the dictionary slot, reject zero or globally impossible
   counts, and reserve one contiguous `Vec<u64>` of that exact upper bound.
2. Traverse and checksum-validate the mapped chain as before, while validating that the chain ends
   at exactly the declared posting count.
3. Detect whether newest-first IDs are non-increasing. This is the normal ingest case because stable
   document IDs increase and each new node becomes the chain head.
4. Reverse that common case in linear time. If replacement/recovery history is not monotonic, use
   `sort_unstable` as a deterministic fallback.
5. Deduplicate adjacent IDs once and return sorted candidates for the existing primary-visibility
   validation path.

This removes heap allocation per posting and strengthens corruption detection without changing
file bytes, lookup semantics, write behavior, identities, or recovery.

## Rejected alternatives

- **Retain `BTreeSet`:** its ordering guarantee is useful, but per-posting nodes and comparisons are
  unnecessary when one bounded contiguous buffer can be ordered once.
- **Always sort:** correct, but misses the common newest-first reverse ordering that can be restored
  in linear time.
- **Assume document IDs are always monotonic:** bulk restore, retries, or replacement histories can
  produce another order; the checked sort fallback is required.
- **Maintain a mutable Roaring bitmap per term:** attractive for dense terms, but update/removal,
  mapped allocation, recovery, and sparse-term amplification require a separate versioned design.
  Immutable sealing already chooses inline, sparse-delta, Roaring, or dense representations.
- **Stop after the requested result limit:** unsafe at this layer because Boolean intersection,
  union, negation, cursor ordering, and stale-primary validation consume complete candidate
  semantics. Limit-aware execution is the next query-engine decision.

## Verification

- Mutable-index unit tests cover repeated IDs, monotonically assigned IDs, deliberately
  non-monotonic histories, sorted output, deduplication, and flush.
- Engine tests cover put, replace, delete, capacity sealing, immutable publication, and restart.
- The public equality integration test covers scalar and array equality, nulls, Boolean
  expressions, stale postings, shutdown, and recovery.
- The concurrent public query-batch suite passes its admission, deadline, cancellation, response
  correlation, and metrics cases.
- Five fresh-process runs over a 50,000-document term improved median throughput from 474 to 1,411
  queries/s (+197.4%); p50 fell from 2.138 to 0.688 ms (-67.8%), p95 from 2.443 to 0.833 ms
  (-65.9%), p99 from 2.728 to 0.991 ms (-63.7%), and p99.9 from 3.011 to 1.103 ms (-63.4%).
- A 50-document term improved from 189,764 to 243,380 queries/s (+28.2%); p99 changed from 5.5 to
  5.3 microseconds. Its short 1,000-operation p99.9 sample varied from 35.7 to 38.6 microseconds,
  which is scheduler-scale noise rather than a material absolute regression.
- Engine-reported mapped bytes remained 570,425,344. Sampled median peak working set changed by
  only 8 KiB.

These Windows measurements are local warm-mapping diagnostics, not release claims. Linux
warm/cold, allocator, page-fault, I/O, and mixed read/write/maintenance measurements remain release
requirements. Limit-one dense terms still expand the complete candidate posting; lazy Boolean and
visibility execution is the next planned optimization.

## Single-server and cluster impact

The single-server path remains a direct local dictionary probe and mapped posting-chain traversal.
It introduces no global lock, asynchronous work, or network hop. Working memory is one bounded
contiguous vector sized by the checksummed posting count.

Collection, partition, document, generation, schema, and commit identities are unchanged. Sorted
partition-local candidates continue into the existing cluster reducer, so routing, deduplication,
retries, replica freshness, failover, completeness, and CAP behavior are unchanged.
