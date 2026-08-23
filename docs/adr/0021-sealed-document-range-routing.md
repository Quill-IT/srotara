# ADR 0021: Sealed document range routing

- Status: Accepted
- Date: 2026-08-23

## Problem and workload

Secondary postings contain stable document IDs and must resolve through the newest authoritative
record reference. After checking the active document delta, Srotara previously called every sealed
generation's dense document-ID table from newest to oldest until one returned an entry. Although
each table rejects an out-of-range ID cheaply, a query returning many documents multiplied this
work by the sealed-generation count.

With 26–27 immutable generations, a 50-result equality query performed a five-process median of 666
sealed document-table probes per request. It achieved 20,471 queries/s with 59.3 microseconds p99.
The change must preserve latest-version selection when later generations contain replacements,
tombstones, or overlapping ID ranges and must not construct a heap map entry for every document.

## Prior art

### RocksDB

RocksDB distinguishes overlapping L0 files from non-overlapping sorted files in lower levels. L0
point lookup checks files in reverse chronological order, while non-overlapping levels use file
smallest/largest metadata and binary search to select the one possible file.

- [RocksDB indexing SST files for lookup](https://github.com/facebook/rocksdb/wiki/Indexing-SST-Files-for-Better-Lookup-Performance)
- [RocksDB leveled compaction](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction)
- [RocksDB MultiGet performance](https://github.com/facebook/rocksdb/wiki/MultiGet-Performance)

Srotara adopts the same split: binary route non-overlapping generation ranges, but preserve
newest-first probing for overlapping ranges where replacements can exist in several files.

### Apache Lucene

Lucene's `ReaderUtil.subIndex` maps a global document ID to the leaf reader whose document-start
range contains it. This avoids probing every segment when document ranges are disjoint.

- [Lucene ReaderUtil](https://lucene.apache.org/core/10_1_0/core/org/apache/lucene/index/ReaderUtil.html)

Srotara uses the same range-to-segment routing principle, while retaining an overlap fallback
because Srotara document IDs remain stable across replacement generations rather than being
segment-local immutable IDs.

## Decision

Build bounded runtime routing metadata from already validated document-table headers:

1. At collection open, seal publication, and compaction publication, inspect each sealed table's
   minimum and maximum document ID.
2. If generation ranges are strictly ordered and disjoint, store one upper bound per generation.
   Resolve a document ID with `partition_point`, verify the selected generation's lower bound, and
   perform at most one mapped table lookup.
3. If any ranges overlap, retain newest-first generation order but reject ranges in heap metadata
   before calling their mapped document tables. This preserves the newest replacement/tombstone.
4. Count only actual document-table lookups as `primary_generation_probes`; range metadata checks
   are not mapped primary probes.
5. Continue validating the selected record's document ID, version, schema, tombstone flag, record
   offset/length, and checksum through the existing storage boundary.

The router stores at most one `u64` upper bound per disjoint sealed generation. It is derived from
mapped headers, rebuilt only when the published generation set changes, and never becomes a
canonical identity or persistence source.

## Rejected alternatives

- **Keep probing every generation:** correct but measured work grows with returned documents times
  sealed generations.
- **Build a heap `document_id -> generation` map:** gives constant lookup but scales with every
  document, violates the mmap-native bounded-metadata model, and duplicates canonical tables.
- **Always binary-search range bounds:** unsafe when replacements cause later generation ranges to
  overlap older ranges; newest visibility must win.
- **Route from posting-generation identity alone:** a posting can be stale after replacement, so its
  source generation is not authoritative for current visibility.
- **Persist a new router file:** unnecessary for one word per generation and would add format,
  manifest, checksum, recovery, and compaction complexity.

## Verification

- A focused engine test covers exact disjoint routing, gaps, end-of-range misses, and overlap-mode
  selection.
- Engine recovery tests cover replacements, tombstones, multiple seals, compaction, and restart.
- Existing public equality/range tests validate stale postings against current records through
  mutation, deletion, TTL, shutdown, recovery, and compaction.
- Five fresh-process runs with 26–27 sealed generations reduced median mapped document-table probes
  from 666 to 50 per 50-result request (-92.5%). Every query still validated exactly 50 records.
- Median throughput improved from 20,471 to 22,943 queries/s (+12.1%); p50 fell from 44.9 to 39.3
  microseconds (-12.5%), p95 from 50.5 to 48.0 microseconds (-4.9%), p99 from 59.3 to 57.3
  microseconds (-3.4%), and p99.9 from 116.4 to 109.2 microseconds (-6.1%).

The Windows peak-working-set ranges overlapped (40.1–43.4 MiB before and 40.6–43.1 MiB after).
The derived router itself was below 1 KiB in this workload; process-level residency variation came
from generation/page-cache timing and is not attributed as a memory improvement or regression.
Linux warm/cold, page-fault, allocator, I/O, and mixed maintenance measurements remain required for
a release claim.

## Single-server and cluster impact

The single-server fast path performs one active-document lookup followed by either a binary
generation route or range-pruned newest-first fallback. It adds no global lock, network hop, or
canonical heap structure.

Document, collection, partition, generation, schema, and commit identities are unchanged. Each
partition routes only within its local immutable generation set before returning exact rows to the
cluster reducer. Retries, replica freshness, failover, completeness, deduplication, and CAP
contracts are unchanged.
