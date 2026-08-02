# Native SCM typed fast path - 100,000 warm items

**Run date:** August 1, 2026
**Status:** Complete; five repetitions; zero timed errors
**New raw result:** `artifacts/scm-attribute/native-results-typed-v1.json`
**Preserved JSON baseline:** `artifacts/scm-attribute/native-results-json-legacy.json`

## Method

- The workload, 100,000-item dataset, deterministic keys, four-core/16-GB Srotara process limit,
  sixteen Srotara channels, sixteen PostgreSQL connections, two-second warmup, five-second measured
  interval, five alternating repetitions, and 256-key planning screen match the prior native run.
- Srotara key, batch-key, and query calls requested typed Protobuf projections and decoded/checked
  every `item_id` inside the timed interval. No Srotara response used JSON.
- Srotara batch reads compiled the projection once and held one collection read view for the bounded
  batch. Metadata was omitted and nested batch documents did not repeat the outer request ID.
- PostgreSQL retained its host-default resource configuration. This Windows run is diagnostic, not
  an equal-resource or Linux-authoritative product claim.
- The server binary was built from the current uncommitted working tree. The recorded Git commit is
  the common base commit, not a claim that the typed changes were committed.

## Median results

| Workload/path | Operations/s | Logical item lookups/s | p50 | p95 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|---:|
| Item key - Srotara typed | 43,943 | 43,943 | 323 us | 660 us | 968 us | 2,547 us |
| Item key - PostgreSQL | 113,967 | 113,967 | 138 us | 200 us | 236 us | 307 us |
| Item string index - Srotara typed | 40,850 | 40,850 | 336 us | 742 us | 1,136 us | 3,735 us |
| Item string index - PostgreSQL | 97,088 | 97,088 | 160 us | 238 us | 285 us | 368 us |
| Item range, 100 rows - Srotara typed | 15,833 | 15,833 | 897 us | 1,457 us | 2,415 us | 25,871 us |
| Item range, 100 rows - PostgreSQL | 62,726 | 62,726 | 236 us | 384 us | 493 us | 727 us |
| 256-item screen - Srotara typed batch | 8,817 | 2,257,101 | 1,613 us | 2,705 us | 6,019 us | 26,015 us |
| 256-item screen - PostgreSQL sequential | 417 | 106,701 | 38,527 us | 39,807 us | 40,479 us | 41,151 us |
| 256-item screen - PostgreSQL set-based | 56,944 | 14,577,664 | 263 us | 410 us | 545 us | 803 us |

## Change from the preserved JSON baseline

| Srotara workload | Old operations/s | New operations/s | Throughput change | Old p99 | New p99 | p99 change |
|---|---:|---:|---:|---:|---:|---:|
| Item key | 45,063 | 43,943 | -2.5% | 922 us | 968 us | +5.0% |
| String index | 39,334 | 40,850 | +3.9% | 1,156 us | 1,136 us | -1.7% |
| Range index, 100 rows | 15,356 | 15,833 | +3.1% | 2,671 us | 2,415 us | -9.6% |
| 256-item batch | 5,544 | 8,817 | **+59.0%** | 8,423 us | 6,019 us | **-28.5%** |

The PostgreSQL paths improved by 6.8-12.1% in the same rerun, indicating that small changes between
runs include machine/environment variance. The 59% Srotara batch gain is much larger than that
variance and aligns with the intended projection/read-view/JSON amortization. The unary key median
did not improve, so JSON was not its dominant bottleneck.

## Conclusion and next gate

The typed fast path is valuable for the intended multi-item application call: it now resolves about
2.26 million logical keys/second and is approximately 21.2 times faster than 256 sequential
PostgreSQL calls at the application screen level. PostgreSQL's set-based `ANY(bigint[])` control is
still about 6.5 times faster in screens/second with much lower p99.

The next key-read work must target costs still paid by the typed path: Tonic/HTTP2 request dispatch,
executor handoff, collection/state synchronization, owned string/byte decoding, per-field Protobuf
objects, and one unary response per key. The next benchmark should add an existence/key-only reply,
direct checked fixed-width field encoding, open-loop rates, allocation profiles, and a matched Linux
4-core/16-GB run.
