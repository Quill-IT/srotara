# INT64 single-field fast path — Linux container diagnostic

Date: 2026-08-09  
Host: Docker Desktop Linux VM on Windows; `linux/amd64`, 4 CPU limit, 12 GiB limit  
Dataset: deterministic SCM reference, 100k and 1M records  
Method: closed loop, one outstanding unary RPC per worker, 3 s warmup, 5 s measurement,
five repetitions, correctness checked for every response, zero measured errors

This is a controlled local Linux diagnostic, not a dedicated native-host release benchmark. Docker
Desktop virtual-disk ingestion numbers are not representative and are excluded. Both read paths in
each cell used the same running server and loaded dataset.

| Keys | Workers | Path | Median ops/s | p50 µs | p95 µs | p99 µs | p99.9 µs |
|---:|---:|---|---:|---:|---:|---:|---:|
| 100k | 1 | existing typed document | 5,507.0 | 167 | 249 | 369 | 740 |
| 100k | 1 | INT64 one-field | 5,674.8 | 163 | 248 | 356 | 689 |
| 100k | 16 | existing typed document | 21,616.4 | 517 | 1,149 | 2,253 | 24,495 |
| 100k | 16 | INT64 one-field | 22,748.2 | 506 | 1,076 | 1,960 | 22,639 |
| 100k | 32 | existing typed document | 22,119.0 | 1,055 | 2,281 | 22,735 | 25,231 |
| 100k | 32 | INT64 one-field | 23,726.2 | 1,019 | 1,982 | 21,135 | 24,303 |
| 1M | 1 | existing typed document | 5,459.6 | 168 | 256 | 363 | 656 |
| 1M | 1 | INT64 one-field | 5,723.0 | 163 | 242 | 334 | 620 |
| 1M | 16 | existing typed document | 22,406.0 | 508 | 1,042 | 1,738 | 24,079 |
| 1M | 16 | INT64 one-field | 22,448.2 | 510 | 1,112 | 2,071 | 23,055 |
| 1M | 32 | existing typed document | 21,429.0 | 1,055 | 2,467 | 23,151 | 25,679 |
| 1M | 32 | INT64 one-field | 23,015.8 | 1,027 | 2,119 | 21,631 | 24,159 |

| Keys | Workers | Throughput change | p50 change | p99 change | p99.9 change |
|---:|---:|---:|---:|---:|---:|
| 100k | 1 | +3.05% | -2.40% | -3.52% | -6.89% |
| 100k | 16 | +5.24% | -2.13% | -13.00% | -7.58% |
| 100k | 32 | +7.27% | -3.41% | -7.04% | -3.68% |
| 1M | 1 | +4.82% | -2.98% | -7.99% | -5.49% |
| 1M | 16 | +0.19% | +0.39% | +19.16% | -4.25% |
| 1M | 32 | +7.40% | -2.65% | -6.57% | -5.92% |

## Decision

Retain `GetInt64Field`: it provides a repeatable throughput gain at low and saturated concurrency,
keeps p50 lower in five of six cells, and reduces p99 in five of six cells. Do not claim a universal
tail-latency improvement; the 1M/16-reader p99 exception requires confirmation on a dedicated Linux
host. The response-construction optimization does not remove the four-CPU saturation knee.

The preceding sampled profile measured primary lookup at roughly 1.3 µs and state-lock wait at
roughly 0.09–0.16 µs, while one-reader end-to-end p50 was 166–168 µs. Therefore replacing the mmap
hash index with a B-tree or introducing epoch/lock-free publication is not justified by this result.
The next high-value experiment is amortizing unary gRPC initiation while retaining bounded routing
and backpressure.

Raw reports are in `benchmark-results/linux-int64-primary-profile-current/fastpath-*.json`.
