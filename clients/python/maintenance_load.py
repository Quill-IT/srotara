"""Phase 6 mixed foreground/compaction load, oracle, and restart gate."""

from __future__ import annotations

import argparse
from collections import deque
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import threading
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
    parser.add_argument("--mutation-operations", type=int, default=10_000_000)
    parser.add_argument("--query-workers", type=int, default=4)
    parser.add_argument("--stream-items", type=int, default=10_000)
    parser.add_argument("--io-bytes-per-second", type=int, default=0)
    parser.add_argument("--soak-seconds", type=int, default=0)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=90.0)
    return parser.parse_args()


def percentile(values: list[float], quantile: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    return int(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * quantile))])


def wait_ready(process: subprocess.Popen[bytes], ready_file: Path, timeout: float) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness: {process.returncode}")
        if ready_file.exists():
            return str(json.loads(ready_file.read_text(encoding="utf-8"))["grpc_address"])
        time.sleep(0.025)
    raise TimeoutError("server readiness deadline elapsed")


def document(index: int, group: str) -> srotara_pb2.DocumentInput:
    encoded = json.dumps(
        {
            "id": f"record-{index:012}",
            "group": group,
            "score": index,
            "payload": "x" * 512,
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.DocumentInput(json=encoded)


def put_item(index: int, group: str) -> srotara_pb2.PutDocumentItem:
    return srotara_pb2.PutDocumentItem(
        item_id=f"i{index}",
        collection="Maintenance",
        document=document(index, group),
    )


def group_expression(group: str) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        equals=srotara_pb2.EqualityPredicate(
            field="group",
            value=srotara_pb2.FieldValue(string_value=group),
        )
    )


def query_group(query: object, group: str) -> tuple[int, float]:
    started = time.perf_counter_ns()
    result = query.ExecuteQuery(
        srotara_pb2.ExecuteQueryRequest(
            collection="Maintenance",
            expression=group_expression(group),
            fields=["id"],
            limit=10_000,
        ),
        timeout=60,
    )
    return len(result.documents), (time.perf_counter_ns() - started) / 1_000


def main() -> int:
    args = arguments()
    if min(args.records, args.mutation_operations, args.query_workers, args.stream_items) < 1:
        raise ValueError("load dimensions must be positive")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="srotara-maintenance-load-") as temporary:
        root = Path(temporary)
        ready = root / "ready.json"
        config = root / "server.yaml"
        configuration = {
            "config_version": 1,
            "mode": "development",
            "node_id": "phase6-maintenance-load",
            "data_dir": (root / "data").as_posix(),
            "grpc": {
                "listen": "127.0.0.1:0",
                "max_decoding_message_bytes": 8 * 1024 * 1024,
                "max_encoding_message_bytes": 16 * 1024 * 1024,
                "max_concurrent_requests": 2048,
                "request_timeout_ms": 300_000,
                "tls": {"enabled": False},
            },
            "storage": {
                "recovery_log_bytes": 8 * 1024 * 1024,
                "primary_delta_bytes": 8 * 1024 * 1024,
                "flush_interval_ms": 30_000,
                "compaction_generation_trigger": 64,
                "compaction_max_input_bytes": 16 * 1024 * 1024 * 1024,
                "compaction_memory_budget_bytes": 256 * 1024 * 1024,
                "compaction_io_bytes_per_second": args.io_bytes_per_second,
                "compaction_cpu_yield_documents": 4096,
                "minimum_free_disk_bytes": 0,
                "emergency_reserve_bytes": 0,
            },
            "shutdown_grace_ms": 30_000,
            "log": {"filter": "warn", "json": True},
            "ready_file": ready.as_posix(),
            "collections": [
                {
                    "name": "Maintenance",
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
                            "name": "group",
                            "value_type": "STRING",
                            "cardinality": "SCALAR",
                            "key": False,
                            "index": {"type": "STRING"},
                            "nullable": False,
                        },
                        {
                            "name": "score",
                            "value_type": "INT64",
                            "cardinality": "SCALAR",
                            "key": False,
                            "index": {"type": "NUMERIC"},
                            "nullable": False,
                        },
                        {
                            "name": "payload",
                            "value_type": "STRING",
                            "cardinality": "SCALAR",
                            "key": False,
                            "nullable": False,
                        },
                    ],
                }
            ],
        }
        config.write_text(json.dumps(configuration), encoding="utf-8")
        stdout_path = root / "stdout.log"
        stderr_path = root / "stderr.log"
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                [str(args.server), "--config", str(config)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
            )
            try:
                endpoint = wait_ready(process, ready, args.startup_timeout_seconds)
                observed = psutil.Process(process.pid)
                model = {index: f"group-{index % 16:02}" for index in range(args.records)}
                item_errors = 0
                with grpc.insecure_channel(endpoint) as channel:
                    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for start in range(0, args.records, args.stream_items):
                        end = min(args.records, start + args.stream_items)
                        for result in documents.PutDocuments(
                            (
                                put_item(index, model[index])
                                for index in range(start, end)
                            ),
                            timeout=300,
                        ):
                            item_errors += int(result.HasField("error"))
                        print(f"ingested {end}/{args.records}", flush=True)

                    for operation in range(args.mutation_operations):
                        index = operation % args.records
                        key = srotara_pb2.PrimaryKey(
                            string_value=f"record-{index:012}"
                        )
                        if operation % 5 == 0:
                            documents.DeleteDocument(
                                srotara_pb2.DeleteDocumentRequest(
                                    collection="Maintenance", key=key
                                ),
                                timeout=60,
                            )
                            model.pop(index, None)
                        else:
                            group = f"mutated-{operation % 2}"
                            documents.PutDocument(
                                srotara_pb2.PutDocumentRequest(
                                    collection="Maintenance",
                                    document=document(index, group),
                                ),
                                timeout=60,
                            )
                            model[index] = group

                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    expected_mutated = sum(
                        value == "mutated-1" for value in model.values()
                    )
                    actual_mutated, _ = query_group(queries, "mutated-1")
                    if actual_mutated != min(10_000, expected_mutated):
                        raise AssertionError(
                            f"mutation oracle expected={expected_mutated} "
                            f"actual={actual_mutated}"
                        )
                    for _ in range(20):
                        query_group(queries, "group-00")

                stop = threading.Event()
                compaction_active = threading.Event()
                concurrent_baseline: deque[float] = deque(maxlen=100_000)
                active_latencies: deque[float] = deque(maxlen=1_000_000)
                worker_errors: list[str] = []
                writer_success = 0
                writer_lock = threading.Lock()

                def query_worker() -> None:
                    try:
                        with grpc.insecure_channel(endpoint) as worker_channel:
                            query = srotara_pb2_grpc.QueryServiceStub(worker_channel)
                            while not stop.is_set():
                                _, latency = query_group(query, "group-00")
                                with writer_lock:
                                    if compaction_active.is_set():
                                        active_latencies.append(latency)
                                    else:
                                        concurrent_baseline.append(latency)
                    except Exception as error:  # pragma: no cover - diagnostic path
                        worker_errors.append(repr(error))
                        stop.set()

                def writer() -> None:
                    nonlocal writer_success
                    try:
                        with grpc.insecure_channel(endpoint) as writer_channel:
                            documents = srotara_pb2_grpc.DocumentServiceStub(writer_channel)
                            while not stop.is_set():
                                with writer_lock:
                                    index = args.records + (writer_success % 5_000)
                                documents.PutDocument(
                                    srotara_pb2.PutDocumentRequest(
                                        collection="Maintenance",
                                        document=document(index, "during-compaction"),
                                    ),
                                    timeout=300,
                                )
                                with writer_lock:
                                    writer_success += 1
                                index += 1
                    except Exception as error:  # pragma: no cover - diagnostic path
                        worker_errors.append(repr(error))
                        stop.set()

                workers = [
                    threading.Thread(target=query_worker, daemon=True)
                    for _ in range(args.query_workers)
                ]
                for worker in workers:
                    worker.start()
                baseline_deadline = time.monotonic() + 30
                baseline_target = max(200, args.query_workers * 50)
                while len(concurrent_baseline) < baseline_target:
                    if time.monotonic() >= baseline_deadline:
                        raise TimeoutError("concurrent baseline did not complete")
                    time.sleep(0.01)
                writer_thread = threading.Thread(target=writer, daemon=True)
                workers.append(writer_thread)
                compaction_active.set()
                writer_thread.start()

                with grpc.insecure_channel(endpoint) as channel:
                    collections = srotara_pb2_grpc.CollectionServiceStub(channel)
                    soak_deadline = time.monotonic() + args.soak_seconds
                    maintenance_operations = 0
                    total_reclaimed = 0
                    peak_rss = observed.memory_info().rss
                    while maintenance_operations == 0 or time.monotonic() < soak_deadline:
                        accepted = collections.StartStorageMaintenance(
                            srotara_pb2.StartStorageMaintenanceRequest(
                                collection="Maintenance",
                                kind=srotara_pb2.STORAGE_MAINTENANCE_KIND_COMPACT,
                            ),
                            timeout=30,
                        )
                        while True:
                            operation = collections.GetStorageMaintenance(
                                srotara_pb2.GetStorageMaintenanceRequest(
                                    operation_id=accepted.operation_id
                                ),
                                timeout=30,
                            )
                            if operation.state == srotara_pb2.OPERATION_STATE_COMPLETED:
                                break
                            if operation.state == srotara_pb2.OPERATION_STATE_FAILED:
                                raise RuntimeError(operation.message)
                            time.sleep(0.01)
                        maintenance_operations += 1
                        total_reclaimed += operation.bytes_reclaimed
                        peak_rss = max(peak_rss, observed.memory_info().rss)
                        if args.soak_seconds == 0:
                            break
                    stop.set()
                    for worker in workers:
                        worker.join(timeout=310)
                    if any(worker.is_alive() for worker in workers):
                        raise TimeoutError("foreground worker did not terminate")
                    if worker_errors:
                        raise RuntimeError("; ".join(worker_errors))
                    status = collections.GetCollectionStatus(
                        srotara_pb2.GetCollectionStatusRequest(name="Maintenance"),
                        timeout=30,
                    )
                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    hot, _ = query_group(queries, "during-compaction")
                    expected_hot = min(writer_success, 5_000)
                    if hot != expected_hot:
                        raise AssertionError(
                            f"concurrent-write oracle expected={expected_hot} actual={hot}"
                        )
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(reason="phase6-restart"),
                        timeout=30,
                    )
                process.wait(timeout=45)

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
                recovery_ms = (time.monotonic() - restart_started) * 1_000
                with grpc.insecure_channel(restarted_endpoint) as channel:
                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    hot_after_restart, _ = query_group(
                        queries, "during-compaction"
                    )
                    if hot_after_restart != min(writer_success, 5_000):
                        raise AssertionError("restart oracle drift")
                    srotara_pb2_grpc.LifecycleServiceStub(channel).Shutdown(
                        srotara_pb2.ShutdownRequest(reason="phase6-complete"),
                        timeout=30,
                    )
                process.wait(timeout=45)

                baseline_p99 = percentile(list(concurrent_baseline), 0.99)
                active_latency_sample = list(active_latencies)
                active_p99 = percentile(active_latency_sample, 0.99)
                regression = (
                    (active_p99 / baseline_p99) - 1.0 if baseline_p99 else 0.0
                )
                review_limit = max(int(baseline_p99 * 1.25), baseline_p99 + 5_000)
                review_passed = active_p99 <= review_limit
                report = {
                    "benchmark": "srotara-phase6-maintenance-load-v1",
                    "generated_at_epoch_seconds": int(time.time()),
                    "system": {
                        "platform": platform.platform(),
                        "machine": platform.machine(),
                        "processor": platform.processor(),
                        "logical_cpus": os.cpu_count(),
                        "python": platform.python_version(),
                    },
                    "records": args.records,
                    "randomized_mutations": args.mutation_operations,
                    "concurrent_writes": writer_success,
                    "concurrent_query_sample": len(active_latency_sample),
                    "soak_seconds": args.soak_seconds,
                    "item_errors": item_errors,
                    "foreground_latency_microseconds": {
                        "baseline_p99": baseline_p99,
                        "compaction_p99": active_p99,
                        "compaction_p999": percentile(active_latency_sample, 0.999),
                        "regression_fraction": regression,
                        "review_threshold_fraction": 0.25,
                        "measurement_noise_allowance_microseconds": 5_000,
                        "review_passed": review_passed,
                    },
                    "maintenance": {
                        "input_generations": operation.input_generations,
                        "output_generations": operation.output_generations,
                        "input_bytes": operation.input_bytes,
                        "output_bytes": operation.output_bytes,
                        "bytes_reclaimed": operation.bytes_reclaimed,
                        "total_bytes_reclaimed": total_reclaimed,
                        "operations": maintenance_operations,
                        "manifest_generation": operation.manifest_generation,
                        "pending_reclamation": status.pending_reclamation,
                    },
                    "peak_rss_bytes": peak_rss,
                    "data_bytes": sum(
                        path.stat().st_size
                        for path in (root / "data").rglob("*")
                        if path.is_file()
                    ),
                    "mapped_file_count": sum(
                        1
                        for path in (root / "data").rglob("*.srt")
                        if path.is_file()
                    ),
                    "recovery_milliseconds": recovery_ms,
                }
                if item_errors or status.pending_reclamation:
                    raise RuntimeError("load completed with storage errors")
                args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
                if not review_passed:
                    raise AssertionError(
                        f"foreground p99 regression exceeds review gate: "
                        f"baseline={baseline_p99}us active={active_p99}us"
                    )
                return 0
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


if __name__ == "__main__":
    raise SystemExit(main())
