# Range-index bounded-scan diagnostic

- Date: 2026-08-21
- Platform: Windows x64, 16 logical CPUs
- Authority: local diagnostic only
- Errors: zero in every recorded before/after run

## Change under test

The control range lookup decoded owned entries, allocated each key, inserted matching document IDs
into a `BTreeSet`, and then converted the result into the engine candidate set. The optimized path
derives bounded per-field min/max metadata at mapping open, prunes disjoint immutable generations,
binary-searches both bounds using borrowed mmap bytes, bulk-collects document IDs, and performs one
contiguous sort/dedup. Storage Format V1 and all persistent files are unchanged.

## Engine-only method and results

Each of five fresh processes created 50,000 deterministic scalar integer records with a 4 MiB
generation size, producing 26-27 immutable generations. Each range returned at most one projected
document so candidate generation dominated the measurement. Each workload ran 1,000 timed queries.
The table reports the median of the five process-level results.

| Matching entries | Before queries/s | After queries/s | Change | Before p99 | After p99 | p99 change |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 9,828 | 10,970 | +11.6% | 144.8 us | 139.6 us | -3.5% |
| 100 | 8,997 | 10,587 | +17.7% | 144.6 us | 132.6 us | -8.3% |
| 10,000 | 699 | 1,962 | +180.6% | 1,863.7 us | 731.6 us | -60.7% |

Selective timing varied with the immutable-generation layout, but the broad-range result was stable
across all repetitions.

## Public gRPC broad-candidate method and results

The public workload used the same sealed immutable 100,000-record SCM files for both variants. It
issued typed numeric range queries spanning 10,000 entries, returned one document, used 16 workers
over 16 persistent channels in closed-loop mode, warmed for one second, and measured for three
seconds. Each of the five repetitions used a fresh server process. The control executable SHA-256
was `2AF27DE0F5691C1962AF4C5F6ED74F56ED5BEF3347E4285FA784941E8C667C1C`.

| Variant | Median queries/s | p50 | p95 | p99 | p99.9 | Errors |
|---|---:|---:|---:|---:|---:|---:|
| Control | 6,231 | 2,433 us | 3,411 us | 4,647 us | 6,695 us | 0 |
| Bounded mapped scan | 23,702 | 632 us | 996 us | 1,411 us | 2,529 us | 0 |

Median throughput increased 280.4%. Median p50, p95, p99, and p99.9 fell 74.0%, 70.8%, 69.6%,
and 62.2% respectively.

## Public gRPC 100-result method and results

The SCM comparison workload used the same files and fresh-process method, but each range matched and
returned 100 documents. Sixteen clients ran for three seconds after a one-second warmup.

| Variant | Median queries/s | p50 | p95 | p99 | p99.9 | Errors |
|---|---:|---:|---:|---:|---:|---:|
| Control | 32,358 | 463 us | 726 us | 1,006 us | 1,703 us | 0 |
| Bounded mapped scan | 33,777 | 444 us | 697 us | 952 us | 1,551 us | 0 |

Median throughput increased 4.4% and p99 fell 5.4%. Candidate generation is a smaller portion of
this workload because current-record validation and encoding 100 response documents dominate.

## Resource and follow-up notes

- Persistent bytes and mapped bytes are unchanged.
- The matched SCM data contained two immutable range files totaling 4,041,984 bytes in both
  variants. Their three field runs add well under 1 KiB of derived heap metadata.
- Heap growth is bounded to one compact field-run entry per range-indexed field per immutable file;
  each entry owns two keys of at most 16 bytes plus ordinals and field/type identity.
- Query working memory changes from per-entry tree nodes plus a second candidate structure to one
  contiguous document-ID vector followed by the existing candidate structure.
- The Windows run did not capture allocator rate, reliable mapped-versus-resident bytes, page faults,
  or disk I/O. These remain required on the Linux performance runner for warm and cold mappings.
- Mixed writes, mutable-delta-heavy ranges, compaction, expiration cleanup, and maintenance load need
  a separate concurrency comparison. The mutable range delta remains a linear mapped-log scan and
  is the next range-index bottleneck when the active generation is large.
