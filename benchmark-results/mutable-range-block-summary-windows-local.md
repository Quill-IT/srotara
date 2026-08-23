# Mutable-range block-summary diagnostic

- Date: 2026-08-23
- Platform: Windows 11 Home 10.0.26200, NTFS, x86_64-pc-windows-msvc
- CPU: Intel Core i5-13400F, 16 logical processors
- Memory: 34,163,847,168 bytes
- Rust: 1.88.0
- Source commit: `6e9a4a72440a311c3fed82046ddef33f131d7629` plus the documented worktree changes
- Authority: local warm-mapping diagnostic only
- Errors: zero in all recorded runs

## Change under test

The control mutable lookup decoded all pending range entries and accumulated matching operations in
a `BTreeMap`. The optimized path uses compact min/max summaries for 512-entry physical blocks,
borrows keys from mmap, scans only overlapping blocks, and resolves latest operations with one
contiguous sort. Storage Format V1 is unchanged.

## Method

Each fresh process loaded 50,000 deterministic records in ascending score order into a 128 MiB
active generation. Validation required `sealed_generations = 0` before timing. The engine reported
570,425,344 mapped bytes in every before and after run. Each workload executed 1,000 queries,
projected only the primary key, requested one result document, and ran five fresh-process
repetitions. The table reports the median process result.

| Matching values | Before queries/s | After queries/s | Change | Before p50 | After p50 | Before p95 | After p95 | Before p99 | After p99 | Before p99.9 | After p99.9 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 388 | 52,280 | +13,376.0% | 2,506.8 us | 18.5 us | 2,945.0 us | 21.7 us | 3,352.6 us | 26.3 us | 4,016.1 us | 71.2 us |
| 100 | 382 | 47,254 | +12,268.1% | 2,531.3 us | 20.6 us | 2,979.8 us | 23.5 us | 3,328.0 us | 27.1 us | 3,719.2 us | 69.1 us |
| 10,000 | 311 | 2,134 | +586.3% | 3,143.7 us | 462.8 us | 3,610.6 us | 548.9 us | 4,034.6 us | 648.7 us | 4,870.1 us | 788.0 us |

The one-value optimized throughput ranged from 47,049 to 52,915 queries/s across repetitions; the
10,000-value result ranged from 1,993 to 2,154 queries/s. The broad range still processes roughly
the selected candidate span, so its gain is smaller than the highly selective cases.

## Resource observations

- Engine-reported mapped bytes were identical before and after: 570,425,344.
- Externally sampled median peak working set was 139,563,008 bytes before and 139,599,872 bytes
  after, a 36,864-byte difference (less than 0.1%).
- Median whole-process user CPU across load and all benchmark workloads fell from 17.281 seconds to
  1.750 seconds because the repeated full-delta scans were removed.
- Summary heap is bounded by active blocks and range-indexed fields. Query working memory changed
  from per-document tree nodes to contiguous operation/document vectors.
- This local Windows run did not reliably capture allocator rate, page faults, or disk I/O. Linux
  warm/cold and mixed read/write/maintenance measurements remain required before a release claim.
- Ascending score order favors min/max block pruning. A deterministic randomized-load benchmark is
  required to decide whether a versioned mapped sorted sidecar is justified for low-locality active
  generations.
