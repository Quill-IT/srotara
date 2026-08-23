# Mutable-equality contiguous-reduction diagnostic

- Date: 2026-08-23
- Platform: Windows 11 Home 10.0.26200, NTFS, x86_64-pc-windows-msvc
- CPU: Intel Core i5-13400F, 16 logical processors
- Memory: 34,163,847,168 bytes
- Rust: 1.88.0
- Source commit: `6e9a4a72440a311c3fed82046ddef33f131d7629` plus the documented worktree changes
- Authority: local warm-mapping diagnostic only
- Errors: zero in all recorded runs

## Change under test

The control lookup inserted every mapped posting node into a `BTreeSet`. The optimized lookup
reserves one contiguous document-ID vector from the checksummed slot count, reverses the common
newest-first monotonic chain, falls back to sort for non-monotonic histories, and deduplicates once.
Storage Format V1 and the mapped write path are unchanged.

## Method

Each fresh process loaded 50,000 deterministic documents into one 128 MiB active generation.
Every document carried a unique key, one of 1,000 category strings, and a shared `cohort = "all"`
term. Validation required zero sealed generations. Each workload ran 1,000 queries, projected only
the primary key, requested one result document, and was repeated in five fresh processes. The table
reports the median process result.

| Posting entries | Before queries/s | After queries/s | Change | Before p50 | After p50 | Before p95 | After p95 | Before p99 | After p99 | Before p99.9 | After p99.9 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 189,764 | 243,380 | +28.2% | 5.1 us | 4.0 us | 5.3 us | 4.3 us | 5.5 us | 5.3 us | 35.7 us | 38.6 us |
| 50,000 | 474 | 1,411 | +197.4% | 2,138.1 us | 688.1 us | 2,443.3 us | 833.0 us | 2,727.9 us | 991.2 us | 3,010.6 us | 1,102.8 us |

Optimized dense-term throughput ranged from 1,353 to 1,451 queries/s across repetitions, versus
466 to 502 queries/s before. The short-posting p99.9 value represents roughly one observation per
run and is not a stable release-tail estimate; p50 through p99 and throughput all improved.

## Resource observations

- Engine-reported mapped bytes were identical before and after: 570,425,344.
- Externally sampled median peak working set was 139,595,776 bytes before and 139,603,968 bytes
  after, an 8 KiB difference.
- Median whole-process user CPU across load and all workloads fell from 3.891 to 2.688 seconds.
- Query working memory changed from one allocation/tree node per distinct posting plus output to one
  exactly reserved contiguous posting vector plus the existing engine candidate representation.
- This local Windows run did not reliably capture allocator rate, page faults, or disk I/O. Linux
  warm/cold and mixed read/write/maintenance measurements remain required before a release claim.
- A limit-one query still decodes the complete 50,000-document posting. Limit-aware lazy candidate
  execution is intentionally the next optimization rather than weakening Boolean correctness here.
