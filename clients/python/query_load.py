"""Phase 4 public-gRPC equality/range/pagination load and randomized oracle gate."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import random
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
    parser.add_argument("--randomized-operations", type=int, default=10_000_000)
    parser.add_argument("--server-query-stride", type=int, default=1_000)
    parser.add_argument("--stream-items", type=int, default=10_000)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=90.0)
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
            return str(json.loads(ready_file.read_text(encoding="utf-8"))["grpc_address"])
        time.sleep(0.025)
    raise TimeoutError("server readiness deadline elapsed")


def document_item(index: int) -> srotara_pb2.PutDocumentItem:
    encoded = json.dumps(
        {
            "id": f"record-{index:012}",
            "category": f"category-{index % 1000:04}",
            "score": index,
            "score_samples": [index, index + 1],
            "bucket": index % 100,
            "day": f"2026-{1 + (index % 12):02}-{1 + (index % 28):02}",
            "created": f"2026-01-01T{index % 24:02}:{index % 60:02}:00Z",
            "tags": [f"tag-{index % 32:02}", f"tag-{(index + 7) % 32:02}"],
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"i{index}",
        collection="Searchable",
        document=srotara_pb2.DocumentInput(json=encoded),
    )


def equality(field: str, **value: object) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        equals=srotara_pb2.EqualityPredicate(
            field=field, value=srotara_pb2.FieldValue(**value)
        )
    )

def int64_range(
    field: str, lower: int, upper: int
) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        range=srotara_pb2.RangePredicate(
            field=field,
            lower=srotara_pb2.QueryBound(
                value=srotara_pb2.FieldValue(int64_value=lower),
                inclusive=True,
            ),
            upper=srotara_pb2.QueryBound(
                value=srotara_pb2.FieldValue(int64_value=upper),
                inclusive=True,
            ),
        )
    )


def expected_modulo(records: int, modulo: int, residue: int) -> int:
    if residue >= records:
        return 0
    return 1 + (records - 1 - residue) // modulo


def execute(
    client: srotara_pb2_grpc.QueryServiceStub,
    expression: srotara_pb2.QueryExpression,
    limit: int = 10_000,
) -> tuple[int, float]:
    started = time.perf_counter_ns()
    result = client.ExecuteQuery(
        srotara_pb2.ExecuteQueryRequest(
            collection="Searchable",
            expression=expression,
            fields=["id"],
            limit=limit,
            explain=True,
        ),
        timeout=60,
    )
    return len(result.documents), (time.perf_counter_ns() - started) / 1_000


def main() -> int:
    args = arguments()
    if (
        args.records < 1
        or args.randomized_operations < 1
        or args.server_query_stride < 1
        or args.stream_items < 1
    ):
        raise ValueError("all load dimensions must be positive")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="srotara-query-load-") as temporary:
        root = Path(temporary)
        ready = root / "ready.json"
        config = root / "server.yaml"
        configuration = {
            "config_version": 1,
            "mode": "development",
            "node_id": "phase3-query-load",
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
            "ready_file": ready.as_posix(),
            "collections": [
                {
                    "name": "Searchable",
                    "schema_version": 1,
                    "fields": [
                        {
                            "name": "id",
                            "value_type": "STRING",
                            "cardinality": "SCALAR",
                            "key": True,
                            "nullable": False,
                        },
                        *[
                            {
                                "name": name,
                                "value_type": value_type,
                                "cardinality": cardinality,
                                "key": False,
                                "index": {"type": index_type},
                                "nullable": False,
                            }
                            for name, value_type, cardinality, index_type in [
                                ("category", "STRING", "SCALAR", "STRING"),
                                ("score", "INT64", "SCALAR", "NUMERIC"),
                                ("score_samples", "INT64", "ARRAY", "NUMERIC"),
                                ("bucket", "INT64", "SCALAR", "NUMERIC"),
                                ("day", "DATE", "SCALAR", "DATE"),
                                ("created", "TIMESTAMP", "SCALAR", "TIMESTAMP"),
                                ("tags", "STRING", "ARRAY", "STRING"),
                            ]
                        ],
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
                errors = 0
                ingest_started = time.monotonic()
                with grpc.insecure_channel(endpoint) as channel:
                    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for start in range(0, args.records, args.stream_items):
                        end = min(args.records, start + args.stream_items)
                        for result in documents.PutDocuments(
                            (document_item(index) for index in range(start, end)),
                            timeout=300,
                        ):
                            errors += int(result.HasField("error"))
                        print(f"ingested {end}/{args.records} documents", flush=True)
                ingest_seconds = max(time.monotonic() - ingest_started, 1e-9)
                rss_after_ingest = observed.memory_info().rss

                latencies: list[float] = []
                rng = random.Random(20260725)
                server_queries = 0
                oracle_started = time.monotonic()
                with grpc.insecure_channel(endpoint) as channel:
                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    for operation in range(args.randomized_operations):
                        query_kind = rng.randrange(3)
                        if query_kind == 0:
                            value = rng.randrange(args.records)
                            expression = equality("score", int64_value=value)
                            expected = 1
                        elif query_kind == 1:
                            value = rng.randrange(1000)
                            expression = equality(
                                "category",
                                string_value=f"category-{value:04}",
                            )
                            expected = min(
                                10_000,
                                expected_modulo(args.records, 1000, value),
                            )
                        else:
                            lower = rng.randrange(args.records)
                            upper = min(args.records - 1, lower + rng.randrange(1, 101))
                            expression = int64_range("score", lower, upper)
                            expected = upper - lower + 1
                        if operation % args.server_query_stride == 0:
                            actual, latency = execute(queries, expression)
                            if actual != expected:
                                raise AssertionError(
                                    f"oracle mismatch operation={operation} "
                                    f"expected={expected} actual={actual}"
                                )
                            latencies.append(latency)
                            server_queries += 1
                    tag_actual, tag_latency = execute(
                        queries,
                        equality("tags", string_value="tag-00"),
                    )
                    tag_expected = min(
                        10_000,
                        expected_modulo(args.records, 32, 0)
                        + expected_modulo(args.records, 32, 25),
                    )
                    if tag_actual != tag_expected:
                        raise AssertionError(
                            f"array membership expected={tag_expected} actual={tag_actual}"
                        )
                    latencies.append(tag_latency)
                    array_actual, array_latency = execute(
                        queries,
                        int64_range(
                            "score_samples",
                            min(args.records - 1, 500),
                            min(args.records - 1, 500),
                        ),
                    )
                    array_expected = 1 if args.records == 1 else 2
                    if array_actual != array_expected:
                        raise AssertionError(
                            f"range array expected={array_expected} actual={array_actual}"
                        )
                    latencies.append(array_latency)
                    page_cursor = ""
                    paged = 0
                    while True:
                        page = queries.ExecuteQuery(
                            srotara_pb2.ExecuteQueryRequest(
                                collection="Searchable",
                                expression=int64_range(
                                    "score", 0, min(args.records - 1, 999)
                                ),
                                fields=["id"],
                                limit=113,
                                cursor=page_cursor,
                            ),
                            timeout=60,
                        )
                        paged += len(page.documents)
                        page_cursor = page.next_cursor
                        if not page_cursor:
                            break
                    if paged != min(args.records, 1000):
                        raise AssertionError(
                            f"pagination expected={min(args.records, 1000)} actual={paged}"
                        )
                oracle_seconds = max(time.monotonic() - oracle_started, 1e-9)
                rss_after_queries = observed.memory_info().rss

                with grpc.insecure_channel(endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase3-query-load-complete"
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
                restart_milliseconds = (time.monotonic() - restart_started) * 1_000
                with grpc.insecure_channel(restarted_endpoint) as channel:
                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    actual, _ = execute(
                        queries,
                        equality(
                            "category",
                            string_value="category-0000",
                        ),
                    )
                    expected = min(10_000, expected_modulo(args.records, 1000, 0))
                    if actual != expected:
                        raise AssertionError("restart query mismatch")
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase3-query-load-restart-complete"
                        ),
                        timeout=30,
                    )
                process.wait(timeout=45)
                report = {
                    "benchmark": "srotara-phase4-range-query-load-v1",
                    "generated_at_epoch_seconds": int(time.time()),
                    "system": {
                        "platform": platform.platform(),
                        "machine": platform.machine(),
                        "processor": platform.processor(),
                        "logical_cpus": os.cpu_count(),
                        "python": platform.python_version(),
                    },
                    "records": args.records,
                    "indexed_fields": 7,
                    "ingest_documents_per_second": args.records / ingest_seconds,
                    "randomized_oracle_operations": args.randomized_operations,
                    "server_queries": server_queries + 1,
                    "range_width_maximum": 101,
                    "pagination_documents": min(args.records, 1000),
                    "oracle_operations_per_second": (
                        args.randomized_operations / oracle_seconds
                    ),
                    "query_latency_microseconds": {
                        "p50": percentile(latencies, 0.50),
                        "p95": percentile(latencies, 0.95),
                        "p99": percentile(latencies, 0.99),
                        "p999": percentile(latencies, 0.999),
                    },
                    "rss_bytes": {
                        "before": rss_before,
                        "after_ingest": rss_after_ingest,
                        "after_queries": rss_after_queries,
                    },
                    "restart_milliseconds": restart_milliseconds,
                    "item_errors": errors,
                }
                args.output.write_text(
                    json.dumps(report, indent=2), encoding="utf-8"
                )
                return 0
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


if __name__ == "__main__":
    raise SystemExit(main())
