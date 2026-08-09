# Bounded point-read dispatcher and pipeline sweep

Date: 2026-08-09  
Environment: Docker Desktop Linux VM on Windows, `linux/amd64`, 4 CPUs, 12 GiB  
Dataset: deterministic SCM reference, 100,000 integer keys  
Method: 16 long-lived bidirectional gRPC streams, one server load, 2 s warmup, 3 s timed
measurement, three repetitions per depth, every response decoded and correlated

This is a controlled local diagnostic rather than a dedicated bare-metal release benchmark. The
dataset ingestion and verification phase is excluded from the timed interval.

| Pipeline depth per stream | Median ops/s | Median p99 | Errors | Interpretation |
|---:|---:|---:|---:|---|
| 1 | 59,868 | 647 us | 0 | Lowest tail; 68.7% faster than the former streaming path |
| 4 | 128,502 | 1,653 us | 0 | Recommended balance |
| 8 | 154,218 | 4,307 us | 0 | Higher throughput, visibly worse tail |
| 16 | 188,429 | 54,687 us | 0 | Rejected as a default; queueing dominates p99 |
| 32 | 266,441 | 62,783 us | 0 | Throughput-only mode; unacceptable default tail |

The historical PostgreSQL 18 result at 16 clients was separately executed against one million
records and is not an apples-to-apples comparison with this 100k sweep. The later matched 1M result
is recorded in `point-read-1m-postgresql-matched-linux-local.md`.

The detailed depth-32 report records 2,747,516 dispatched items in 322,640 worker batches, a largest
batch of 32, and zero admission rejections. The raw depth-32 report is in
`linux-point-read-dispatcher/depth-32.json`; the normalized sweep is in
`linux-point-read-dispatcher/sweep-summary.json`.

## Matched gRPC versus RESP3 transport result

A second optimized run used the same 100k-key server, dispatcher, 16 clients, key sequence, warmup,
duration, repetitions, correctness checks, and 4-CPU/12-GiB envelope for both transports.

| Depth | Transport | Median ops/s | p50 | p95 | p99 | p99.9 | Errors |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | gRPC stream | 61,405 | 243 us | 501 us | 623 us | 795 us | 0 |
| 1 | RESP3 | 68,242 | 212 us | 455 us | 591 us | 774 us | 0 |
| 4 | gRPC stream | 137,649 | 307 us | 902 us | 1,512 us | 20,863 us | 0 |
| 4 | RESP3 | 98,132 | 608 us | 1,231 us | 1,536 us | 1,963 us | 0 |
| 8 | gRPC stream | 191,897 | 333 us | 1,174 us | 2,467 us | 37,919 us | 0 |
| 8 | RESP3 | 124,187 | 900 us | 1,930 us | 3,311 us | 9,879 us | 0 |

RESP3 wins the one-outstanding case by 11.1% and has the best tails. It does not replace gRPC:
gRPC is 40.3% faster at depth 4 and 54.5% faster at depth 8. The raw matched transport reports are
`linux-point-read-dispatcher/transport-{1,4,8}.json`. PostgreSQL is intentionally excluded from
this 100k transport table because it was not executed in the same run.
