# Operations, capacity, and troubleshooting

## Capacity starting point

Budget mapped storage for live record bytes, primary/index overhead, mutable recovery/delta files,
immutable generations during compaction, and the configured disk reserves. Keep
`minimum_free_disk_bytes` above the largest expected compaction output plus operational headroom.
`emergency_reserve_bytes` must not exceed it.

Start query concurrency near available physical cores. Increase only after p99/p99.9, CPU, mapped
bytes, open files, and response-channel pressure remain bounded. A batch's parallelism is also
limited globally, so `batch size × clients` cannot create unbounded tasks.

Each process owns one data directory and one exclusive lock. Scale independent collections across
processes before increasing one process beyond the host's mapping, disk-bandwidth, or tail-latency
budget.

## Health and degraded state

The anonymous standard gRPC health service is for liveness/readiness only. Authenticated
administration calls expose:

- visible and durable sequences and their lag;
- degraded reason;
- disk-pressure read-only state;
- secondary-index quarantine;
- pending mmap reclamation;
- compactions and reclaimed bytes;
- query batches, failures, and in-flight items.

`clients/python/metrics_exporter.py` converts those calls into Prometheus metrics without weakening
the administration listener. Put the bearer token in a mode-restricted file, use mTLS arguments,
and bind the exporter to a protected monitoring network. Import
`operations/grafana/srotara-overview.json` and
`operations/prometheus/srotara-alerts.yml`.

## Troubleshooting

| Symptom | Check | Response |
|---|---|---|
| Production exits before readiness | TLS files, separate admin address, admin principal, directory ownership | Correct configuration; do not fall back to plaintext |
| `UNAUTHENTICATED` | certificate trust/SAN, token source, configured digest | Rotate or correct credentials; never log the token |
| `PERMISSION_DENIED` | principal role and listener plane | Use least-privilege role or the admin endpoint |
| `RESOURCE_EXHAUSTED` | per-principal rate, batch/bulk/message bounds, disk pressure | Reduce load or raise one measured bound carefully |
| durable lag grows | disk latency, flush failures, mutable capacity | preserve reads, investigate storage, repopulate if needed |
| secondary quarantined | collection status and integrity events | primary reads remain available; request secondary rebuild |
| pending reclamation grows | long readers, antivirus/backup file handles, filesystem errors | release external handles; maintenance retries safely |
| restart fails storage validation | V1 compatibility, checksums, interrupted copy | fail closed; restore/repopulate rather than edit mmap files |

## Benchmarking

Use the checked-in deterministic generators and Python driver workloads. Record hardware, OS,
filesystem, server commit, configuration, dataset seed, warmup, duration, errors, p50/p95/p99/p99.9,
RSS, mapped bytes, and security controls. Published production numbers must keep TLS,
authentication, authorization, quotas, and checksums enabled.
