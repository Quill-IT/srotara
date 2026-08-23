# Sealed document-range routing diagnostic

- Date: 2026-08-23
- Platform: Windows 11 Home 10.0.26200, NTFS, x86_64-pc-windows-msvc
- CPU: Intel Core i5-13400F, 16 logical processors
- Memory: 34,163,847,168 bytes
- Rust: 1.88.0
- Source commit: `6e9a4a72440a311c3fed82046ddef33f131d7629` plus the documented worktree changes
- Authority: local warm-mapping diagnostic only
- Errors: zero in all recorded runs

## Method

Each fresh process loaded 50,000 deterministic documents with a 4 MiB generation budget, producing
26 or 27 sealed generations. The measured category equality query returned all 50 matching
documents and ran 1,000 times. The benchmark accumulated exact `primary_generation_probes` and
`validated_documents` from query explain output. Five fresh-process repetitions were recorded for
each variant.

| Variant | Queries/s | p50 | p95 | p99 | p99.9 | Table probes/query | Validated/query |
|---|---:|---:|---:|---:|---:|---:|---:|
| Newest-first all-generation loop | 20,471 | 44.9 us | 50.5 us | 59.3 us | 116.4 us | 666 | 50 |
| Binary/range-pruned routing | 22,943 | 39.3 us | 48.0 us | 57.3 us | 109.2 us | 50 | 50 |

Mapped document-table probes fell 92.5%. Throughput improved 12.1%; p50, p95, p99, and p99.9
improved 12.5%, 4.9%, 3.4%, and 6.1%, respectively. The difference between probe and latency gains
shows that posting decode, current-record validation, projection, and response construction now
dominate this 50-result workload.

## Resource observations

- Persistent files and mapped formats were unchanged. Total mapped bytes varied with whether a run
  produced 26 or 27 generations, not with the router representation.
- The router stores one eight-byte upper bound per disjoint generation; it used roughly 208–216
  payload bytes plus one vector allocation in this workload.
- Sampled peak-working-set ranges overlapped: 40.1–43.4 MiB before and 40.6–43.1 MiB after. The
  process-level variation is consistent with generation/page-cache timing and is much larger than
  the router metadata itself.
- This local Windows run did not reliably capture allocator rate, page faults, or disk I/O. Linux
  warm/cold and mixed read/write/compaction measurements remain required before a release claim.
