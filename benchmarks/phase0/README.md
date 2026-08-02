# Phase 0 load client

`open-loop-load` is the native Rust gRPC load client for single-server saturation and rate-limited
performance tests. It drives the real public API, creates every configured channel before warm-up,
keeps concurrency bounded, and writes a versioned JSON report with p50, p95, p99, and p99.9.

Build it with:

```text
cargo build --release -p srotara-benchmarks --bin open-loop-load
```

## Connection-style saturation

Closed-loop mode keeps one unary request outstanding per worker. Setting `workers` and `channels`
to 120 is the closest gRPC analogue to a memtier run with 120 non-pipelined connections:

```text
open-loop-load \
  --endpoint http://127.0.0.1:7777 \
  --collection SCMItemMember \
  --operation key-hit \
  --load-model closed-loop \
  --duration-seconds 60 \
  --warmup-seconds 10 \
  --workers 120 \
  --channels 120 \
  --queue-per-worker 1 \
  --records 100000 \
  --key-type int64 \
  --int64-key-start 1 \
  --fields item_id \
  --resource-profile linux-4cpu-16gb \
  --server-commit <exact-commit> \
  --output benchmark-results/item-key-120-channel.json
```

Closed-loop mode discovers maximum completed throughput, but it can exhibit coordinated omission.
Use it to locate the approximate saturation region, then verify the latency knee with open-loop mode.

## Rate-limited open loop

Open-loop mode schedules arrivals independently of completions. Every worker has a bounded queue;
arrivals are rejected and counted when the server/client combination cannot keep up.

```text
open-loop-load \
  --endpoint http://127.0.0.1:7777 \
  --collection SCMItemMember \
  --operation key-hit \
  --load-model open-loop \
  --target-rps 40000 \
  --duration-seconds 300 \
  --warmup-seconds 60 \
  --workers 32 \
  --channels 8 \
  --queue-per-worker 256 \
  --records 100000 \
  --key-type int64 \
  --int64-key-start 1 \
  --fields item_id \
  --resource-profile linux-4cpu-16gb \
  --server-commit <exact-commit> \
  --output benchmark-results/item-key-open-loop-40000.json
```

Run the target-RPS ladder defined in `workloads.yaml` until rejection rate, errors, CPU, or p99
latency reaches the declared gate. Linux is the performance authority; Windows results are
functional and diagnostic. Peer comparisons must use the same server/client hardware, data,
payload, projection, warm/cold state, duration, durability, and concurrency.
