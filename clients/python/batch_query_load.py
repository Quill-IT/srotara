"""Phase 5 public-gRPC correlated query-batch load gate."""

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

from batch_driver import execute_query_batch_map  # noqa: E402
from query_load import percentile, wait_ready  # noqa: E402
from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--batches", type=int, default=1_000)
    parser.add_argument("--queries-per-batch", type=int, default=32)
    parser.add_argument("--compare-independent-every", type=int, default=0)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=90.0)
    return parser.parse_args()


def put_item(index: int) -> srotara_pb2.PutDocumentItem:
    document = json.dumps(
        {
            "id": f"record-{index:012}",
            "group": f"group-{index % 100:03}",
            "score": index,
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"item-{index}",
        collection="BatchSearch",
        document=srotara_pb2.DocumentInput(json=document),
    )


def equality(value: int) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        equals=srotara_pb2.EqualityPredicate(
            field="score",
            value=srotara_pb2.FieldValue(int64_value=value),
        )
    )


def score_range(lower: int, upper: int) -> srotara_pb2.QueryExpression:
    return srotara_pb2.QueryExpression(
        range=srotara_pb2.RangePredicate(
            field="score",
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


def query_item(
    batch: int,
    ordinal: int,
    expression: srotara_pb2.QueryExpression,
) -> srotara_pb2.QueryBatchItem:
    return srotara_pb2.QueryBatchItem(
        query_id=f"q-{batch}-{ordinal}",
        deduplication_key=f"retry-{batch}-{ordinal}",
        timeout_ms=60_000,
        query=srotara_pb2.ExecuteQueryRequest(
            collection="BatchSearch",
            expression=expression,
            fields=["id"],
            limit=10_000,
        ),
    )


def main() -> int:
    args = arguments()
    if (
        args.records < 1
        or args.batches < 1
        or not 1 <= args.queries_per_batch <= 256
        or args.compare_independent_every < 0
    ):
        raise ValueError("invalid load dimensions")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="srotara-batch-load-") as temporary:
        root = Path(temporary)
        ready = root / "ready.json"
        config = root / "server.yaml"
        config.write_text(
            json.dumps(
                {
                    "config_version": 1,
                    "mode": "development",
                    "node_id": "phase5-batch-load",
                    "data_dir": (root / "data").as_posix(),
                    "grpc": {
                        "listen": "127.0.0.1:0",
                        "max_decoding_message_bytes": 64 * 1024 * 1024,
                        "max_encoding_message_bytes": 64 * 1024 * 1024,
                        "max_concurrent_requests": 2048,
                        "request_timeout_ms": 300_000,
                        "tls": {"enabled": False},
                    },
                    "storage": {
                        "recovery_log_bytes": 256 * 1024 * 1024,
                        "primary_delta_bytes": 256 * 1024 * 1024,
                        "flush_interval_ms": 5_000,
                    },
                    "query": {
                        "max_batch_queries": 256,
                        "max_batch_parallelism": 32,
                        "global_batch_parallelism": 64,
                        "response_chunk_documents": 256,
                        "response_channel_capacity": 32,
                        "default_item_timeout_ms": 60_000,
                    },
                    "shutdown_grace_ms": 30_000,
                    "log": {"filter": "warn", "json": True},
                    "ready_file": ready.as_posix(),
                    "collections": [
                        {
                            "name": "BatchSearch",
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
                            ],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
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
                item_errors = 0
                with grpc.insecure_channel(endpoint) as channel:
                    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                    for start in range(0, args.records, 10_000):
                        end = min(args.records, start + 10_000)
                        for result in documents.PutDocuments(
                            (put_item(index) for index in range(start, end)),
                            timeout=300,
                        ):
                            item_errors += int(result.HasField("error"))
                        print(f"ingested {end}/{args.records} documents", flush=True)

                rng = random.Random(20260725)
                latencies: list[float] = []
                independent_latencies: list[float] = []
                independent_queries = 0
                query_errors = 0
                started = time.monotonic()
                with grpc.insecure_channel(endpoint) as channel:
                    queries = srotara_pb2_grpc.QueryServiceStub(channel)
                    for batch in range(args.batches):
                        expected: dict[str, int] = {}
                        items = []
                        for ordinal in range(args.queries_per_batch):
                            if ordinal == 0:
                                value = rng.randrange(args.records)
                                expression = equality(value)
                                count = 1
                            else:
                                lower = rng.randrange(args.records)
                                upper = min(
                                    args.records - 1,
                                    lower + rng.randrange(1, 101),
                                )
                                expression = score_range(lower, upper)
                                count = upper - lower + 1
                            current = query_item(batch, ordinal, expression)
                            expected[current.query_id] = count
                            items.append(current)
                        request = srotara_pb2.ExecuteQueryBatchRequest(
                            batch_id=f"batch-{batch}",
                            queries=items,
                            max_parallelism=min(16, args.queries_per_batch),
                        )
                        batch_started = time.perf_counter_ns()
                        outcomes = execute_query_batch_map(
                            queries, request, timeout=120
                        )
                        latencies.append(
                            (time.perf_counter_ns() - batch_started) / 1_000
                        )
                        for query_id, outcome in outcomes.items():
                            query_errors += int(outcome.error is not None)
                            if len(outcome.documents) != expected[query_id]:
                                raise AssertionError(
                                    f"{query_id}: expected={expected[query_id]} "
                                    f"actual={len(outcome.documents)}"
                                )
                        if (
                            args.compare_independent_every
                            and batch % args.compare_independent_every == 0
                        ):
                            independent_started = time.perf_counter_ns()
                            for current in items:
                                unary = queries.ExecuteQuery(current.query, timeout=120)
                                independent_queries += 1
                                if len(unary.documents) != expected[current.query_id]:
                                    raise AssertionError(
                                        f"unary {current.query_id}: "
                                        f"expected={expected[current.query_id]} "
                                        f"actual={len(unary.documents)}"
                                    )
                            independent_latencies.append(
                                (time.perf_counter_ns() - independent_started)
                                / 1_000
                            )
                elapsed = max(time.monotonic() - started, 1e-9)
                rss_after = observed.memory_info().rss
                with grpc.insecure_channel(endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase5-batch-load-complete"
                        ),
                        timeout=30,
                    )
                process.wait(timeout=45)
                if process.returncode != 0 or item_errors or query_errors:
                    raise RuntimeError(
                        f"server={process.returncode} item_errors={item_errors} "
                        f"query_errors={query_errors}"
                    )
                report = {
                    "benchmark": "srotara-phase5-correlated-query-batch-v1",
                    "generated_at_epoch_seconds": int(time.time()),
                    "system": {
                        "platform": platform.platform(),
                        "machine": platform.machine(),
                        "logical_cpus": os.cpu_count(),
                        "python": platform.python_version(),
                    },
                    "records": args.records,
                    "batches": args.batches,
                    "queries_per_batch": args.queries_per_batch,
                    "queries": args.batches * args.queries_per_batch,
                    "queries_per_second": (
                        args.batches * args.queries_per_batch / elapsed
                    ),
                    "batch_latency_microseconds": {
                        "p50": percentile(latencies, 0.50),
                        "p95": percentile(latencies, 0.95),
                        "p99": percentile(latencies, 0.99),
                        "p999": percentile(latencies, 0.999),
                    },
                    "independent_comparison": {
                        "queries": independent_queries,
                        "group_latency_microseconds_p50": (
                            percentile(independent_latencies, 0.50)
                            if independent_latencies
                            else 0
                        ),
                        "group_latency_microseconds_p99": (
                            percentile(independent_latencies, 0.99)
                            if independent_latencies
                            else 0
                        ),
                    },
                    "rss_bytes_after": rss_after,
                    "item_errors": item_errors,
                    "query_errors": query_errors,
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
