"""Single-request cache comparison load for key and indexed retrieval."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
import tempfile
import time
from typing import Callable

import grpc
import psutil

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402

COLLECTION = "CacheComparison"
STRING_CARDINALITY = 1_000
TIMESTAMP_CARDINALITY = 1_440
RANGE_RESULTS = 100
TIMESTAMP_RANGE_VALUES = 2
QUERY_LIMIT = 100
SEED = 20260726


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--records", type=int, default=5_000_000)
    parser.add_argument("--operations", type=int, default=100_000)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--warmup-operations", type=int, default=2_000)
    parser.add_argument("--stream-items", type=int, default=10_000)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=180.0)
    return parser.parse_args()


def percentile(values: list[float], quantile: float) -> int:
    if not values:
        return 0
    values.sort()
    position = min(len(values) - 1, int((len(values) - 1) * quantile))
    return int(values[position])


def wait_ready(
    process: subprocess.Popen[bytes], ready_file: Path, timeout: float
) -> str:
    deadline = time.monotonic() + timeout
    backoff = 0.01
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness: {process.returncode}")
        if ready_file.exists():
            state = json.loads(ready_file.read_text(encoding="utf-8"))
            return str(state["grpc_address"])
        time.sleep(backoff)
        backoff = min(backoff * 2, 0.25)
    raise TimeoutError("server readiness deadline elapsed")


def timestamp_values(cardinality: int) -> list[str]:
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    return [
        (base + timedelta(seconds=index)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for index in range(cardinality)
    ]


def document_item(
    index: int, timestamps: list[str], string_cardinality: int
) -> srotara_pb2.PutDocumentItem:
    encoded = json.dumps(
        {
            "id": f"record-{index:012}",
            "category": f"category-{index % string_cardinality:05}",
            "score": index,
            "created": timestamps[index % len(timestamps)],
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"i{index}",
        collection=COLLECTION,
        document=srotara_pb2.DocumentInput(json=encoded),
    )


def equality(field: str, **value: object) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        equals=srotara_pb2.EqualityPredicate(
            field=field,
            value=srotara_pb2.FieldValue(**value),
        )
    )


def indexed_range(
    field: str,
    lower: srotara_pb2.FieldValue,
    upper: srotara_pb2.FieldValue,
) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        range=srotara_pb2.RangePredicate(
            field=field,
            lower=srotara_pb2.QueryBound(value=lower, inclusive=True),
            upper=srotara_pb2.QueryBound(value=upper, inclusive=True),
        )
    )


def expected_modulo(records: int, cardinality: int, residue: int) -> int:
    if residue >= records:
        return 0
    return 1 + (records - 1 - residue) // cardinality


def execute_query(
    client: srotara_pb2_grpc.QueryServiceStub,
    expression: srotara_pb2.QueryExpression,
    limit: int,
) -> int:
    response = client.ExecuteQuery(
        srotara_pb2.ExecuteQueryRequest(
            collection=COLLECTION,
            expression=expression,
            fields=["id"],
            limit=limit,
        ),
        timeout=30,
    )
    return len(response.documents)


Operation = Callable[
    [
        int,
        random.Random,
        srotara_pb2_grpc.DocumentServiceStub,
        srotara_pb2_grpc.QueryServiceStub,
    ],
    None,
]


def operation_worker(
    endpoint: str,
    worker: int,
    operations: int,
    operation: Operation,
) -> list[float]:
    rng = random.Random(SEED + worker)
    latencies: list[float] = []
    with grpc.insecure_channel(endpoint) as channel:
        documents = srotara_pb2_grpc.DocumentServiceStub(channel)
        queries = srotara_pb2_grpc.QueryServiceStub(channel)
        for _ in range(operations):
            started = time.perf_counter_ns()
            operation(worker, rng, documents, queries)
            latencies.append((time.perf_counter_ns() - started) / 1_000)
    return latencies


def run_operation(
    endpoint: str,
    workers: int,
    operations: int,
    operation: Operation,
) -> tuple[list[float], float]:
    base = operations // workers
    remainder = operations % workers
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        latencies = [
            latency
            for future in [
                executor.submit(
                    operation_worker,
                    endpoint,
                    worker,
                    base + int(worker < remainder),
                    operation,
                )
                for worker in range(workers)
            ]
            for latency in future.result()
        ]
    return latencies, max(time.perf_counter() - started, 1e-9)


def result(
    latencies: list[float], seconds: float, returned_documents: int
) -> dict[str, object]:
    return {
        "operations": len(latencies),
        "operations_per_second": len(latencies) / seconds,
        "returned_documents_per_operation": returned_documents,
        "latency_microseconds": {
            "p50": percentile(latencies, 0.50),
            "p95": percentile(latencies, 0.95),
            "p99": percentile(latencies, 0.99),
            "p999": percentile(latencies, 0.999),
        },
    }


def configuration(root: Path, ready_file: Path) -> dict[str, object]:
    return {
        "config_version": 1,
        "mode": "development",
        "node_id": "five-million-cache-comparison",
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
            "recovery_log_bytes": 64 * 1024 * 1024,
            "primary_delta_bytes": 64 * 1024 * 1024,
            "flush_interval_ms": 5_000,
        },
        "shutdown_grace_ms": 30_000,
        "log": {"filter": "warn", "json": True},
        "ready_file": ready_file.as_posix(),
        "collections": [
            {
                "name": COLLECTION,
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
                        "name": "created",
                        "value_type": "TIMESTAMP",
                        "cardinality": "SCALAR",
                        "key": False,
                        "index": {"type": "TIMESTAMP"},
                        "nullable": False,
                    },
                ],
            }
        ],
    }


def shutdown(endpoint: str) -> None:
    with grpc.insecure_channel(endpoint) as channel:
        lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
        lifecycle.Shutdown(
            srotara_pb2.ShutdownRequest(reason="cache-comparison-load"),
            timeout=30,
        )


def main() -> int:
    args = arguments()
    if min(
        args.records,
        args.operations,
        args.workers,
        args.warmup_operations,
        args.stream_items,
    ) < 1:
        raise ValueError("all load dimensions must be positive")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    string_cardinality = min(STRING_CARDINALITY, args.records)
    timestamp_cardinality = min(TIMESTAMP_CARDINALITY, args.records)
    timestamps = timestamp_values(timestamp_cardinality)
    numeric_width = min(RANGE_RESULTS, args.records)
    timestamp_width = min(TIMESTAMP_RANGE_VALUES, timestamp_cardinality)
    with tempfile.TemporaryDirectory(prefix="srotara-cache-comparison-") as temporary:
        root = Path(temporary)
        ready_file = root / "ready.json"
        config_file = root / "server.yaml"
        config_file.write_text(
            json.dumps(configuration(root, ready_file)),
            encoding="utf-8",
        )
        stdout_path = root / "stdout.log"
        stderr_path = root / "stderr.log"
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                [str(args.server), "--config", str(config_file)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
            )
            try:
                endpoint = wait_ready(
                    process,
                    ready_file,
                    args.startup_timeout_seconds,
                )
                observed = psutil.Process(process.pid)
                rss_before = observed.memory_info().rss
                ingest_started = time.monotonic()
                errors = 0
                with grpc.insecure_channel(endpoint) as channel:
                    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for start in range(0, args.records, args.stream_items):
                        end = min(args.records, start + args.stream_items)
                        for response in documents.PutDocuments(
                            (
                                document_item(
                                    index,
                                    timestamps,
                                    string_cardinality,
                                )
                                for index in range(start, end)
                            ),
                            timeout=600,
                        ):
                            errors += int(response.HasField("error"))
                        print(f"ingested {end}/{args.records}", flush=True)
                ingest_seconds = max(time.monotonic() - ingest_started, 1e-9)
                rss_after_ingest = observed.memory_info().rss
                if errors:
                    args.output.write_text(
                        json.dumps(
                            {
                                "benchmark": (
                                    "srotara-five-million-cache-comparison-v1"
                                ),
                                "status": "failed",
                                "generated_at_epoch_seconds": int(time.time()),
                                "system": {
                                    "platform": platform.platform(),
                                    "machine": platform.machine(),
                                    "processor": platform.processor(),
                                    "logical_cpus": os.cpu_count(),
                                    "physical_memory_bytes": (
                                        psutil.virtual_memory().total
                                    ),
                                    "python": platform.python_version(),
                                },
                                "configuration": {
                                    "records_attempted": args.records,
                                    "workers": args.workers,
                                    "stream_items": args.stream_items,
                                    "string_cardinality": string_cardinality,
                                    "timestamp_cardinality": timestamp_cardinality,
                                    "numeric_range_width": numeric_width,
                                    "query_limit": QUERY_LIMIT,
                                    "build_profile": "release",
                                },
                                "ingest": {
                                    "seconds": ingest_seconds,
                                    "accepted_documents": (
                                        args.records - errors
                                    ),
                                    "rejected_documents": errors,
                                },
                                "failure": {
                                    "reason": (
                                        "mutable storage capacity exhausted"
                                    ),
                                    "queries_run": False,
                                    "comparison_eligible": False,
                                },
                                "rss_bytes": {
                                    "before_ingest": rss_before,
                                    "after_ingest": rss_after_ingest,
                                },
                            },
                            indent=2,
                        ),
                        encoding="utf-8",
                    )
                    raise RuntimeError(f"bulk ingestion returned {errors} errors")

                with grpc.insecure_channel(endpoint) as channel:
                    collections = srotara_pb2_grpc.CollectionServiceStub(channel)
                    deadline = time.monotonic() + 300
                    while True:
                        status = collections.GetCollectionStatus(
                            srotara_pb2.GetCollectionStatusRequest(name=COLLECTION),
                            timeout=30,
                        )
                        if status.durable_sequence == status.visible_sequence:
                            break
                        if time.monotonic() >= deadline:
                            raise TimeoutError("durability catch-up deadline elapsed")
                        time.sleep(0.05)

                shutdown(endpoint)
                process.wait(timeout=60)
                ready_file.unlink(missing_ok=True)
                restart_started = time.monotonic()
                process = subprocess.Popen(
                    [str(args.server), "--config", str(config_file)],
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=stderr,
                )
                endpoint = wait_ready(
                    process,
                    ready_file,
                    args.startup_timeout_seconds,
                )
                restart_milliseconds = (
                    time.monotonic() - restart_started
                ) * 1_000
                observed = psutil.Process(process.pid)

                def key_operation(
                    _worker: int,
                    rng: random.Random,
                    documents: srotara_pb2_grpc.DocumentServiceStub,
                    _queries: srotara_pb2_grpc.QueryServiceStub,
                ) -> None:
                    index = rng.randrange(args.records)
                    response = documents.GetDocument(
                        srotara_pb2.GetDocumentRequest(
                            collection=COLLECTION,
                            key=srotara_pb2.PrimaryKey(
                                string_value=f"record-{index:012}"
                            ),
                            fields=["id"],
                        ),
                        timeout=10,
                    )
                    if not response.document_json:
                        raise AssertionError("key retrieval returned no document")

                def string_operation(
                    _worker: int,
                    rng: random.Random,
                    _documents: srotara_pb2_grpc.DocumentServiceStub,
                    queries: srotara_pb2_grpc.QueryServiceStub,
                ) -> None:
                    residue = rng.randrange(string_cardinality)
                    expected = expected_modulo(
                        args.records,
                        string_cardinality,
                        residue,
                    )
                    actual = execute_query(
                        queries,
                        equality(
                            "category",
                            string_value=f"category-{residue:05}",
                        ),
                        QUERY_LIMIT,
                    )
                    if actual != min(expected, QUERY_LIMIT):
                        raise AssertionError(
                            f"string query expected={expected} actual={actual}"
                        )

                def numeric_operation(
                    _worker: int,
                    rng: random.Random,
                    _documents: srotara_pb2_grpc.DocumentServiceStub,
                    queries: srotara_pb2_grpc.QueryServiceStub,
                ) -> None:
                    lower = rng.randrange(args.records - numeric_width + 1)
                    upper = lower + numeric_width - 1
                    actual = execute_query(
                        queries,
                        indexed_range(
                            "score",
                            srotara_pb2.FieldValue(int64_value=lower),
                            srotara_pb2.FieldValue(int64_value=upper),
                        ),
                        QUERY_LIMIT,
                    )
                    if actual != min(numeric_width, QUERY_LIMIT):
                        raise AssertionError(
                            f"numeric query expected={numeric_width} actual={actual}"
                        )

                def timestamp_operation(
                    _worker: int,
                    rng: random.Random,
                    _documents: srotara_pb2_grpc.DocumentServiceStub,
                    queries: srotara_pb2_grpc.QueryServiceStub,
                ) -> None:
                    lower = rng.randrange(timestamp_cardinality - timestamp_width + 1)
                    upper = lower + timestamp_width - 1
                    expected = sum(
                        expected_modulo(
                            args.records,
                            timestamp_cardinality,
                            residue,
                        )
                        for residue in range(lower, upper + 1)
                    )
                    actual = execute_query(
                        queries,
                        indexed_range(
                            "created",
                            srotara_pb2.FieldValue(
                                timestamp_value=timestamps[lower]
                            ),
                            srotara_pb2.FieldValue(
                                timestamp_value=timestamps[upper]
                            ),
                        ),
                        QUERY_LIMIT,
                    )
                    if actual != min(expected, QUERY_LIMIT):
                        raise AssertionError(
                            f"timestamp query expected={expected} actual={actual}"
                        )

                operations = {
                    "key_retrieval": (key_operation, 1),
                    "string_equality": (
                        string_operation,
                        min(
                            expected_modulo(
                                args.records,
                                string_cardinality,
                                0,
                            ),
                            QUERY_LIMIT,
                        ),
                    ),
                    "numeric_range": (
                        numeric_operation,
                        min(numeric_width, QUERY_LIMIT),
                    ),
                    "timestamp_range": (
                        timestamp_operation,
                        min(
                            sum(
                                expected_modulo(
                                    args.records,
                                    timestamp_cardinality,
                                    residue,
                                )
                                for residue in range(timestamp_width)
                            ),
                            QUERY_LIMIT,
                        ),
                    ),
                }
                results: dict[str, object] = {}
                for name, (operation, returned_documents) in operations.items():
                    run_operation(
                        endpoint,
                        args.workers,
                        args.warmup_operations,
                        operation,
                    )
                    latencies, seconds = run_operation(
                        endpoint,
                        args.workers,
                        args.operations,
                        operation,
                    )
                    results[name] = result(
                        latencies,
                        seconds,
                        returned_documents,
                    )
                    print(
                        f"{name}: {results[name]['operations_per_second']:.2f} ops/s",
                        flush=True,
                    )

                rss_after_queries = observed.memory_info().rss
                report = {
                    "benchmark": "srotara-five-million-cache-comparison-v1",
                    "generated_at_epoch_seconds": int(time.time()),
                    "system": {
                        "platform": platform.platform(),
                        "machine": platform.machine(),
                        "processor": platform.processor(),
                        "logical_cpus": os.cpu_count(),
                        "physical_memory_bytes": psutil.virtual_memory().total,
                        "python": platform.python_version(),
                    },
                    "configuration": {
                        "records": args.records,
                        "workers": args.workers,
                        "operations_per_workload": args.operations,
                        "warmup_operations_per_workload": args.warmup_operations,
                        "stream_items": args.stream_items,
                        "batching": False,
                        "projection": ["id"],
                        "string_cardinality": string_cardinality,
                        "numeric_range_width": numeric_width,
                        "timestamp_cardinality": timestamp_cardinality,
                        "timestamp_range_values": timestamp_width,
                        "query_limit": QUERY_LIMIT,
                        "build_profile": "release",
                        "transport": "plaintext gRPC over TCP loopback",
                    },
                    "ingest": {
                        "documents_per_second": args.records / ingest_seconds,
                        "seconds": ingest_seconds,
                        "item_errors": errors,
                    },
                    "restart_milliseconds": restart_milliseconds,
                    "rss_bytes": {
                        "before_ingest": rss_before,
                        "after_ingest": rss_after_ingest,
                        "after_restart_and_queries": rss_after_queries,
                    },
                    "workloads": results,
                }
                args.output.write_text(
                    json.dumps(report, indent=2),
                    encoding="utf-8",
                )
                shutdown(endpoint)
                process.wait(timeout=60)
                if process.returncode != 0:
                    raise RuntimeError(
                        f"server returned {process.returncode} after shutdown"
                    )
                return 0
            except Exception:
                stdout.flush()
                stderr.flush()
                print(
                    f"server_exit_code={process.poll()}",
                    file=sys.stderr,
                )
                print(
                    stdout_path.read_text(
                        encoding="utf-8",
                        errors="replace",
                    ),
                    file=sys.stderr,
                )
                print(
                    stderr_path.read_text(encoding="utf-8", errors="replace"),
                    file=sys.stderr,
                )
                raise
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


if __name__ == "__main__":
    raise SystemExit(main())
