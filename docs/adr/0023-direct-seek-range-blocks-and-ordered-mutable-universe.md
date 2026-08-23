# ADR 0023: Direct-seek range blocks and ordered mutable universe

- Status: Accepted
- Date: 2026-08-23
- Supersedes: the remaining range-leaf and mutable-universe fallbacks in ADR 0022

## Problem and workload

ADR 0022 made Boolean candidate combination pull-based, but two leaf sources still blocked before
their first result:

1. Immutable and mutable range lookup collected every matching document ID, sorted, deduplicated,
   and then wrapped the complete vector in a cursor. A range matching 10,000 entries therefore did
   the same candidate work for limits 1, 10, 100, and 10,000.
2. Standalone `NOT` needed the mutable document universe. The current-document table is an mmap
   open-addressed hash table, so the fallback scanned every slot, collected visible IDs, sorted,
   and deduplicated before returning the first candidate. Even an empty active table after sealing
   scanned its complete preallocated slot array.

The measured workload contains 50,000 deterministic documents, mutable and sealed generations,
one/100/10,000-entry numeric ranges, standalone negation, limits 1/10/100/max, replacement,
deletion, arrays, restart, and public-API validation. Foreground reads require deterministic
`document_id ASC`, bounded query work, and stable tail latency. Writes and immutable publication
may not become unbounded, and all canonical structures must remain mmap-native.

## Prior art

### Apache Lucene points and bit sets

Lucene's `PointValues` uses a point tree for numeric values. An `IntersectVisitor` compares a
cell's min/max bounds, prunes outside cells, and visits document IDs without decoding unrelated
points. Lucene also exposes `FixedBitSet.nextSetBit`-style ordered seeking, and segment readers use
published live-document bits.

- <https://lucene.apache.org/core/10_3_0/core/org/apache/lucene/index/PointValues.html>
- <https://lucene.apache.org/core/10_5_0/core/org/apache/lucene/index/PointValues.IntersectVisitor.html>
- <https://lucene.apache.org/core/10_5_0/core/org/apache/lucene/util/FixedBitSet.html>
- <https://lucene.apache.org/core/10_3_1/core/org/apache/lucene/index/SegmentReader.html>

Srotara adopts bounded value cells, full-cell document-ID visitation, and ordered bit seeking. It
does not adopt a multidimensional BKD tree: the accepted requirement is a one-dimensional sorted
`(sortable_value, document_id)` run, and rebuilding that format as a tree would add more format,
compaction, and cold-page complexity than needed for this workload.

### RocksDB partitioned indexes

RocksDB partitions a large SST index into smaller first-level blocks and adds a compact top-level
index. A query loads or seeks only the partitions it needs. RocksDB documents the extra top-level
space and possible extra I/O as the tradeoff for smaller demand-loaded units and more stable cache
behavior.

- <https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters>
- <https://github.com/facebook/rocksdb/wiki/Index-Block-Format>

Srotara adopts fixed value partitions and a mapped directory. Unlike an SST key-to-data-block
index, each fully covered Srotara partition contains a document-ID-sorted posting because the
Boolean executor's seek key is document ID rather than sortable value.

### PostgreSQL BRIN

PostgreSQL BRIN summarizes consecutive physical page ranges and returns a lossy candidate bitmap
for ranges whose summaries overlap the predicate. Heap rechecks establish exact truth.

- <https://www.postgresql.org/docs/current/brin.html>

This remains the closest mutable-log pattern. Srotara retains the 512-entry min/max summaries from
ADR 0018, scans only overlapping blocks, treats mutable additions as a safe superset, and relies on
the already mandatory current-record/full-predicate validation for exact replacement and removal
semantics.

### Roaring portable format

Roaring divides an integer set into ordered containers with an offset directory so serialized
containers can be accessed without reconstructing a complete heap bitmap.

- <https://github.com/RoaringBitmap/RoaringFormatSpec>

Srotara uses the same mmap and ordered-container principles, but a dense base-relative bitmap is
smaller and simpler for the one active document universe. Immutable range-block postings use an
adaptive absolute-`u64` or base-plus-`u32`-delta representation to retain binary seek while
avoiding a mandatory eight bytes per entry.

## Decision

### Immutable direct-seek range blocks

New range publication writes `SRTRRNG2` while readers continue to accept `SRTRRNG1`:

1. Preserve the canonical sorted 40-byte entry section and its bound-seek semantics.
2. Partition each `(field_id, value_type)` run into consecutive blocks of at most 512 entries.
3. Store a 48-byte mapped directory entry and a sorted, deduplicated document-ID posting per
   block. Use base-plus-`u32` deltas when the block span permits it, otherwise absolute `u64` IDs.
4. Checksum every directory record and posting. At open, validate exact entry coverage, field/type
   identity, offsets, lengths, posting order, and equivalence to the canonical block entries.
5. A range query still binary-seeks its exact value ordinals. It copies at most two partial
   boundary fragments (fewer than 1,024 entry IDs) and directly seeks mapped postings for fully
   covered blocks.
6. Up to 4,096 relevant blocks use a bounded k-way min-heap. A larger range uses constant-memory
   block probing and charges every block probe to the query work budget.
7. When a large requested result limit is at least half the candidate estimate, the planner may
   use the faster eager collection path. The crossover is admitted only from 4,096 estimated
   entries upward, bounding owned IDs to at most twice the already bounded requested limit.

`SRTRRNG1` remains readable through its owned compatibility cursor. Compaction and sealing always
publish V2, so normal operation migrates old runs without an in-place rewrite.

### Bounded lazy mutable range cursor

The mutable `SRTRRDL1` format is unchanged:

1. Reuse its 512-entry runtime min/max summaries to select mapped append blocks.
2. On demand, keep only the smallest requested candidate batch in one contiguous binary heap,
   capped at 4,096 IDs. Sort/deduplicate that batch once and refill above the last target only if
   selected entries overflowed it.
3. Yield matching `ADD` identities as a safe superset. Do not reconstruct a candidate-sized
   newest-operation table; current record resolution, tombstone/TTL checks, and complete predicate
   evaluation reject stale additions and removals.
4. Charge every mapped entry inspected during refill to the query candidate-work budget.
5. Cache exhaustion so an empty active generation or a completely consumed small range does not
   allocate or rescan on the root's final exhaustion probe.
6. Use the same bounded eager crossover for a large near-full result request.

### Ordered mmap mutable-document universe

Extend the rebuildable `SRTRDDL1` role with an append-arena pointer to a checksummed base-relative
bitmap:

1. Set one bit for every occupied current-document slot, including tombstones. This is a safe
   universe superset; authoritative validation still decides visibility and predicate truth.
2. The first insert appends at least 4,096 bits. Out-of-span IDs geometrically grow through a
   complete copy-on-write mapped block, then publish its pointer through the checksummed header.
3. Replacements keep the existing bit and do not change cardinality.
4. Cursor seek reads checked words and uses trailing-zero selection to return the first set bit at
   or above a target. It allocates no candidate vector.
5. Bounded runtime metadata caches the current base/capacity and at most one word value, while the
   mapped word remains immediately updated and authoritative to live cursors.
6. Restart recreates the table and bitmap from the authoritative recovery log. Physical offsets
   never leave the process or become distributed identities.

## Correctness and failure behavior

- All three cursors are monotonic and produce candidate supersets in document-ID order. The root
  advances to `candidate + 1`, resolves the newest primary reference, applies visibility/TTL, and
  evaluates the complete expression before returning a document.
- Immutable block postings exactly equal the sorted unique IDs of their covered canonical entries.
  Boundary fragments cover every matching entry not covered by a complete block. Their union is
  therefore exactly the original immutable range candidate set.
- Mutable stale additions and universe tombstone bits may add work but cannot add a result because
  authoritative validation is unchanged.
- Checked arithmetic, mapping reads, CRC32C, reserved-byte validation, directory coverage, and
  posting order fail closed. No unsafe code or raw pointer escapes are introduced.
- Query heap is bounded by 4,096 mutable IDs, 4,096 immutable block states, fewer than 1,024
  boundary IDs, AST limits, and the existing result/query-work limits.
- A crash during a derived mutable bitmap write cannot lose an acknowledged mutation; recovery
  replay reconstructs a valid prefix. Published immutable mappings remain read-only.

## Alternatives rejected

- **B+ tree/B+TreeMap for every numeric or timestamp value:** provides ordered value traversal but
  not document-ID order across a value range. It also adds page pointers, mutable split/merge work,
  and cold random reads. Value blocks retain the required sorted run and add only the order needed
  by the candidate executor.
- **Timehash for timestamps:** good for time-bucket lookup, but bucket granularity creates false
  positives and special-case semantics. Sort-preserving timestamp bytes already give exact
  chronological bounds through the same range format.
- **Segment tree for numeric ranges:** designed for range aggregates or interval stabbing, not for
  enumerating sorted document identities. It duplicates values across nodes and increases update
  and storage amplification without improving exact candidate validation.
- **Heap-resident document tree or full mapped-index reconstruction:** violates mmap-native startup
  and heap bounds.
- **One persistent sorted mutable range sidecar:** can improve randomized active generations, but
  requires a second mutable publication/recovery protocol. The bounded summary cursor is lower
  risk and measured first.
- **Always lazy, including full extraction:** saves memory but measured worse for a near-complete
  10,000-result range. The bounded crossover preserves early-stop gains and the faster full path.
- **Always eager:** repeats the original candidate-sized allocation and first-result latency.
- **Remove checksums or current-record validation:** violates corruption and stale-posting laws.

## Verification

Unit tests cover direct-seek merging across full blocks and partial boundaries, exact equivalence to
the owned range oracle, mutable batches smaller than the result, removal supersets, empty/disjoint
blocks, document bitmap growth in both ID directions, replacements without duplicate bits, and
bitmap-word corruption failure.

The real-server public gRPC suite covers standalone `NOT`, nested Boolean expressions, range
scalars/arrays, integer/float/decimal/date/timestamp bounds, replacement, delete, pagination,
cursor integrity, TTL, clean restart/recovery rebuild, sealed V2 mapping, and corrupt-range
quarantine. Explain proves standalone mutable negation performs zero hash-record scans.

Five fresh-process release runs used 50,000 deterministic documents, 128 MiB generation mappings,
and the same mutable/sealed range and standalone-`NOT` matrix at limits 1/10/100/max before and
after. Median results are recorded in `output/range-not-lazy-summary.json`; raw reports are
`output/range-not-lazy-{before,after}-01..05.json`.

The table reports median-of-five latency percentiles in microseconds:

| Workload | p50 before -> after | p95 before -> after | p99 before -> after | p99.9 before -> after |
|---|---:|---:|---:|---:|
| Mutable standalone `NOT`, limit 1 | 2,564.095 -> 3.301 | 2,971.647 -> 3.401 | 3,178.495 -> 3.501 | 3,532.799 -> 7.203 |
| Sealed standalone `NOT`, limit 1 | 2,353.151 -> 3.001 | 2,807.807 -> 3.301 | 3,037.183 -> 3.601 | 3,344.383 -> 8.103 |
| Mutable 10,000-value range, limit 1 | 323.583 -> 296.703 | 374.015 -> 338.175 | 431.103 -> 390.911 | 537.087 -> 462.335 |
| Sealed 10,000-value range, limit 1 | 319.231 -> 296.959 | 371.967 -> 336.639 | 465.151 -> 403.967 | 652.287 -> 502.271 |
| Mutable 10,000-value range, max result | 11,829.247 -> 11,943.935 | 12,763.135 -> 12,754.943 | 12,763.135 -> 12,754.943 | 12,763.135 -> 12,754.943 |
| Sealed 10,000-value range, max result | 11,698.175 -> 11,755.519 | 13,475.839 -> 13,844.479 | 13,475.839 -> 13,844.479 | 13,475.839 -> 13,844.479 |

Bounded standalone `NOT` p50 improves by 776.76x for mutable data and 784.12x for sealed data.
The selective 10,000-value range p50 improves by 8.3% for mutable data and 7.0% for sealed data;
its p99.9 improves by 13.9% and 23.0%, respectively. The adaptive eager crossover keeps the
mutable full-result range within -1.0% at p50 with slightly better tails. The sealed full-result
range is within -0.5% at p50 but regresses 2.7% at p95/p99/p99.9; this small-run result remains a
release benchmark watch item rather than being hidden by the selective-query improvement.

Focused five-run controls record the costs:

- `output/mutable-document-write-{before,after}-01..05.json` measures 50,000 direct mapped current-
  document inserts in a 32 MiB delta.
- `output/range-publish-{before,after}-01..05.json` measures ten independent 50,000-entry range
  builds/publications per process and exact published bytes.

The ordered mutable-document bitmap reduces direct-upsert throughput from 3.124 million to 2.664
million operations/second (-14.7%). Its p50 rises from 100 ns to 200 ns, p95 is unchanged at 1,600
ns, p99 rises from 1,800 ns to 1,900 ns, and p99.9 rises from 2,501 ns to 3,001 ns. Used mapped
bytes increase by 31,904 bytes (+0.15%) while the 32 MiB mapping is unchanged. Immutable range
publication p50 rises from 28.508 ms to 32.932 ms (+15.5%) and p99 from 40.665 ms to 46.563 ms
(+14.5%). The adaptive delta encoding limits the published range file increase to 2,000,112 ->
2,205,240 bytes (+10.3%). Range-tree construction itself does not regress at p50 in this sample;
the publication overhead comes from block posting generation, checksums, validation, and I/O.

The local Windows runs are warm-mapping diagnostics, not public Redis, Dragonfly, PostgreSQL, or
release-comparison claims. Reliable heap allocation rate, RSS, cold page faults, page-cache I/O,
concurrent reads/writes, maintenance interference, and larger-than-heap evidence require the Linux
nightly/release runner.

## Single-server and cluster impact

The single-server fast path remains a direct local call under one collection-state read. Selective
queries now touch only bounded boundary data, relevant mapped block postings, or bitmap words. No
coordinator, network hop, or global lock is introduced.

Collection, partition, document, generation, schema, commit, query, and cursor identities are
unchanged. Document IDs remain partition-local; each future partition can run the same monotonic
cursor and stream ordered exact rows to the bounded distributed reducer. Physical range-posting
and mutable-bitmap offsets are node-local derived metadata and never cross replication or routing
interfaces.

Retries and failover rebuild or reopen the same deterministic logical structures. Replica
freshness, topology epochs, completeness, partial-result policy, and CAP behavior are unchanged:
strong reads never degrade to stale reads, and this optimization does not authorize split-brain
writes or bypass authoritative visibility.
