"""Phase 2 public-gRPC bulk-ingest and primary-key load gate."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

import grpc
import psutil

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--reads", type=int, default=100_000)
    parser.add_argument("--read-workers", type=int, default=16)
    parser.add_argument("--gate-reads", type=int, default=10_000)
    parser.add_argument("--stream-items", type=int, default=10_000)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=60.0)
    return parser.parse_args()


def percentile(values: list[float], quantile: float) -> int:
    if not values:
        return 0
    values.sort()
    return int(values[min(len(values) - 1, int((len(values) - 1) * quantile))])


def wait_ready(
    process: subprocess.Popen[bytes], ready_file: Path, timeout: float
) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness: {process.returncode}")
        if ready_file.exists():
            state = json.loads(ready_file.read_text(encoding="utf-8"))
            return str(state["grpc_address"])
        time.sleep(0.025)
    raise TimeoutError("server readiness deadline elapsed")


def document_item(index: int) -> srotara_pb2.PutDocumentItem:
    encoded = json.dumps(
        {
            "id": f"record-{index:012}",
            "category": f"category-{index % 1000:04}",
            "score": index,
            "tags": [f"tag-{index % 32:02}", f"tag-{(index + 7) % 32:02}"],
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"i{index}",
        collection="Documents",
        document=srotara_pb2.DocumentInput(json=encoded),
    )


def read_worker(endpoint: str, records: int, reads: int, worker: int) -> list[float]:
    latencies: list[float] = []
    with grpc.insecure_channel(endpoint) as channel:
        client = srotara_pb2_grpc.DocumentServiceStub(channel)
        for operation in range(reads):
            index = (operation * 104_729 + worker * 7_919) % records
            started = time.perf_counter_ns()
            client.GetDocument(
                srotara_pb2.GetDocumentRequest(
                    collection="Documents",
                    key=srotara_pb2.PrimaryKey(
                        string_value=f"record-{index:012}"
                    ),
                    fields=["id"],
                    include_metadata=False,
                ),
                timeout=10,
            )
            latencies.append((time.perf_counter_ns() - started) / 1_000)
    return latencies


def main() -> int:
    args = arguments()
    if (
        args.records < 1
        or args.reads < 1
        or args.read_workers < 1
        or args.gate_reads < 1
        or args.stream_items < 1
    ):
        raise ValueError(
            "records, reads, gate-reads, workers, and stream-items must be positive"
        )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="srotara-document-load-") as temporary:
        root = Path(temporary)
        ready = root / "ready.json"
        config = root / "server.yaml"
        configuration = {
            "config_version": 1,
            "mode": "development",
            "node_id": "phase2-document-load",
            "data_dir": (root / "data").as_posix(),
            "grpc": {
                "listen": "127.0.0.1:0",
                "max_decoding_message_bytes": 8 * 1024 * 1024,
                "max_encoding_message_bytes": 8 * 1024 * 1024,
                "max_concurrent_requests": 2048,
                "request_timeout_ms": 300_000,
                "tls": {"enabled": False},
            },
            "storage": {
                "recovery_log_bytes": 256 * 1024 * 1024,
                "primary_delta_bytes": 256 * 1024 * 1024,
                "flush_interval_ms": 5_000,
            },
            "shutdown_grace_ms": 30_000,
            "log": {"filter": "warn", "json": True},
            "ready_file": ready.as_posix(),
            "collections": [
                {
                    "name": "Documents",
                    "schema_version": 1,
                    "fields": [
                        {
                            "name": "id",
                            "value_type": "STRING",
                            "cardinality": "SCALAR",
                            "key": True,
                            "nullable": False,
                        },
                        {
                            "name": "category",
                            "value_type": "STRING",
                            "cardinality": "SCALAR",
                            "key": False,
                            "nullable": False,
                        },
                        {
                            "name": "score",
                            "value_type": "INT64",
                            "cardinality": "SCALAR",
                            "key": False,
                            "nullable": False,
                        },
                        {
                            "name": "tags",
                            "value_type": "STRING",
                            "cardinality": "ARRAY",
                            "key": False,
                            "nullable": False,
                        },
                    ],
                }
            ],
        }
        config.write_text(json.dumps(configuration), encoding="utf-8")
        with (
            (root / "stdout.log").open("wb") as stdout,
            (root / "stderr.log").open("wb") as stderr,
        ):
            process = subprocess.Popen(
                [str(args.server), "--config", str(config)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
            )
            try:
                endpoint = wait_ready(process, ready, args.startup_timeout_seconds)
                observed = psutil.Process(process.pid)
                rss_before = observed.memory_info().rss
                ingest_started = time.monotonic()
                errors = 0
                response_latencies: list[float] = []
                prior_response = time.perf_counter_ns()
                with grpc.insecure_channel(endpoint) as channel:
                    client = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for start in range(0, args.records, args.stream_items):
                        end = min(args.records, start + args.stream_items)
                        for result in client.PutDocuments(
                            (document_item(index) for index in range(start, end)),
                            timeout=300,
                        ):
                            now = time.perf_counter_ns()
                            response_latencies.append(
                                (now - prior_response) / 1_000
                            )
                            prior_response = now
                            if result.HasField("error"):
                                errors += 1
                        print(
                            f"ingested {end}/{args.records} documents",
                            flush=True,
                        )
                ingest_seconds = max(time.monotonic() - ingest_started, 1e-9)
                rss_after_ingest = observed.memory_info().rss

                durability_started = time.monotonic()
                with grpc.insecure_channel(endpoint) as channel:
                    collection = srotara_pb2_grpc.CollectionServiceStub(channel)
                    status = collection.GetCollectionStatus(
                        srotara_pb2.GetCollectionStatusRequest(name="Documents"),
                        timeout=30,
                    )
                    initial_durable_lag = (
                        status.visible_sequence - status.durable_sequence
                    )
                    durability_deadline = time.monotonic() + 60
                    while (
                        status.durable_sequence < status.visible_sequence
                        and time.monotonic() < durability_deadline
                    ):
                        time.sleep(0.05)
                        status = collection.GetCollectionStatus(
                            srotara_pb2.GetCollectionStatusRequest(
                                name="Documents"
                            ),
                            timeout=30,
                        )
                    if status.durable_sequence < status.visible_sequence:
                        raise TimeoutError("durable sequence did not catch visible")
                durability_catchup_milliseconds = (
                    time.monotonic() - durability_started
                ) * 1_000
                # Warm exactly the deterministic key set used by the single-client latency gate.
                read_worker(endpoint, args.records, args.gate_reads, 0)
                gate_started = time.monotonic()
                gate_latencies = read_worker(
                    endpoint, args.records, args.gate_reads, 0
                )
                gate_seconds = max(time.monotonic() - gate_started, 1e-9)

                reads_per_worker = max(1, args.reads // args.read_workers)
                read_started = time.monotonic()
                with ThreadPoolExecutor(max_workers=args.read_workers) as executor:
                    latencies = [
                        latency
                        for future in [
                            executor.submit(
                                read_worker,
                                endpoint,
                                args.records,
                                reads_per_worker,
                                worker,
                            )
                            for worker in range(args.read_workers)
                        ]
                        for latency in future.result()
                    ]
                read_seconds = max(time.monotonic() - read_started, 1e-9)
                rss_after_reads = observed.memory_info().rss
                with grpc.insecure_channel(endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase2-document-load-complete"
                        ),
                        timeout=30,
                    )
                process.wait(timeout=45)
                if process.returncode != 0 or errors:
                    raise RuntimeError(
                        f"server={process.returncode}, item_errors={errors}"
                    )
                ready.unlink(missing_ok=True)
                restart_started = time.monotonic()
                process = subprocess.Popen(
                    [str(args.server), "--config", str(config)],
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=stderr,
                )
                restarted_endpoint = wait_ready(
                    process, ready, args.startup_timeout_seconds
                )
                restart_milliseconds = (
                    time.monotonic() - restart_started
                ) * 1_000
                with grpc.insecure_channel(restarted_endpoint) as channel:
                    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for index in [0, args.records // 2, args.records - 1]:
                        documents.GetDocument(
                            srotara_pb2.GetDocumentRequest(
                                collection="Documents",
                                key=srotara_pb2.PrimaryKey(
                                    string_value=f"record-{index:012}"
                                ),
                                fields=["id"],
                            ),
                            timeout=30,
                        )
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase2-document-load-restart-complete"
                        ),
                        timeout=30,
                    )
                process.wait(timeout=45)
                if process.returncode != 0:
                    raise RuntimeError(
                        f"restarted server returned {process.returncode}"
                    )
                report = {
                    "benchmark": "srotara-phase2-document-load-v1",
                    "generated_at_epoch_seconds": int(time.time()),
                    "system": {
                        "platform": platform.platform(),
                        "machine": platform.machine(),
                        "processor": platform.processor(),
                        "logical_cpus": os.cpu_count(),
                        "python": platform.python_version(),
                    },
                    "configuration": {
                        "stream_items": args.stream_items,
                        "read_workers": args.read_workers,
                        "gate_reads": args.gate_reads,
                        "flush_interval_ms": 5_000,
                        "recovery_log_bytes": 256 * 1024 * 1024,
                        "primary_delta_bytes": 256 * 1024 * 1024,
                        "build_profile": "release",
                    },
                    "records": args.records,
                    "ingest_documents_per_second": args.records / ingest_seconds,
                    "ingest_response_interval_microseconds": {
                        "p50": percentile(response_latencies, 0.50),
                        "p95": percentile(response_latencies, 0.95),
                        "p99": percentile(response_latencies, 0.99),
                        "p999": percentile(response_latencies, 0.999),
                    },
                    "warm_primary_reads": len(gate_latencies),
                    "warm_primary_reads_per_second": (
                        len(gate_latencies) / gate_seconds
                    ),
                    "warm_primary_read_latency_microseconds": {
                        "p50": percentile(gate_latencies, 0.50),
                        "p95": percentile(gate_latencies, 0.95),
                        "p99": percentile(gate_latencies, 0.99),
                        "p999": percentile(gate_latencies, 0.999),
                    },
                    "concurrent_primary_reads": len(latencies),
                    "concurrent_primary_reads_per_second": (
                        len(latencies) / read_seconds
                    ),
                    "concurrent_primary_read_latency_microseconds": {
                        "p50": percentile(latencies, 0.50),
                        "p95": percentile(latencies, 0.95),
                        "p99": percentile(latencies, 0.99),
                        "p999": percentile(latencies, 0.999),
                    },
                    "rss_bytes": {
                        "before": rss_before,
                        "after_ingest": rss_after_ingest,
                        "after_reads": rss_after_reads,
                    },
                    "visible_sequence": status.visible_sequence,
                    "durable_sequence": status.durable_sequence,
                    "initial_durable_lag": initial_durable_lag,
                    "durable_lag_after_catchup": (
                        status.visible_sequence - status.durable_sequence
                    ),
                    "durability_catchup_milliseconds": (
                        durability_catchup_milliseconds
                    ),
                    "restart_milliseconds": restart_milliseconds,
                    "restart_probe_count": 3,
                    "item_errors": errors,
                }
                args.output.write_text(
                    json.dumps(report, indent=2), encoding="utf-8"
                )
                if (
                    report["warm_primary_read_latency_microseconds"]["p99"]
                    >= 2_000
                ):
                    raise AssertionError(f"warm primary p99 gate failed: {report}")
                return 0
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


if __name__ == "__main__":
    raise SystemExit(main())
