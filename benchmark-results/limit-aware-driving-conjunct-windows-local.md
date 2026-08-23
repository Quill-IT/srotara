# Limit-aware driving-conjunct diagnostic

- Date: 2026-08-23
- Platform: Windows 11 Home 10.0.26200, NTFS, x86_64-pc-windows-msvc
- CPU: Intel Core i5-13400F, 16 logical processors
- Memory: 34,163,847,168 bytes
- Rust: 1.88.0
- Source commit: `6e9a4a72440a311c3fed82046ddef33f131d7629` plus the documented worktree changes
- Authority: local warm-mapping diagnostic only
- Errors: zero in all recorded runs

## Method

Each fresh process loaded 50,000 deterministic active-generation documents. The measured `AND`
combined a 50-document category term with the 50,000-document `cohort = "all"` term. All runs had
zero sealed generations and 570,425,344 engine-reported mapped bytes. Each workload executed 1,000
queries and was repeated in five fresh processes.

The limit-one control materialized and intersected both terms. The optimized path used the
50-document term as the driving superset and evaluated the complete `AND` against current records.

| Plan | Queries/s | p50 | p95 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| Full Boolean intersection, limit 1 | 1,379 | 707.6 us | 848.4 us | 1,055.7 us | 1,289.2 us |
| Limit-aware driving conjunct, limit 1 | 214,009 | 4.6 us | 4.8 us | 5.1 us | 9.7 us |

Median throughput increased 15,425%. Median p50, p95, p99, and p99.9 fell 99.3%, 99.4%, 99.5%,
and 99.2%, respectively. Optimized throughput ranged from 199,112 to 214,156 queries/s across the
five repetitions.

## Full-result guardrail

A second workload requested all 50 matching documents. The production threshold retained exact
candidate intersection. A control build with driving disabled and the production build were each
run five times.

| Plan | Queries/s | p50 | p95 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| Driving disabled | 1,170 | 849.9 us | 950.3 us | 1,026.0 us | 1,175.6 us |
| Production threshold | 1,252 | 796.2 us | 876.5 us | 973.3 us | 1,148.9 us |

No guardrail regression was observed: median throughput improved 7.0% and p99 improved 5.1%.

## Resource observations

- Persistent and mapped formats were unchanged.
- Sampled median peak working set for the paired limit-one runs was 139,603,968 bytes before and
  139,587,584 bytes after, a difference below 0.1%.
- Median whole-process user CPU across load and all original workloads fell from 3.438 to 2.734
  seconds.
- The small-limit plan avoids decoding the dense non-driving posting and constructing its candidate
  set. It still fully orders the selected driving posting before cursor and record validation.
- This local Windows run did not reliably capture allocator rate, page faults, or disk I/O. Linux
  warm/cold and mixed read/write/maintenance measurements remain required before a release claim.
