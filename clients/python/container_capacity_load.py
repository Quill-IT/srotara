"""Capacity and active-user load test against an externally managed server."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sys
import time

import grpc

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402

COLLECTION = "CacheComparison"
STRING_CARDINALITY = 1_000
TIMESTAMP_CARDINALITY = 1_440
QUERY_LIMIT = 100
RANGE_RESULTS = 100
SEED = 20260726


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="127.0.0.1:17777")
    parser.add_argument("--output", type=Path, required=True)
    subparsers = parser.add_subparsers(dest="phase", required=True)

    ingest = subparsers.add_parser("ingest")
    ingest.add_argument("--start-record", type=int, default=0)
    ingest.add_argument("--records", type=int, default=5_000_000)
    ingest.add_argument("--stream-items", type=int, default=10_000)
    ingest.add_argument("--stop-after-fully-rejected-streams", type=int, default=5)

    query = subparsers.add_parser("query")
    query.add_argument("--records", type=int, required=True)
    query.add_argument("--operations", type=int, default=5_000)
    query.add_argument("--warmup-operations", type=int, default=500)
    query.add_argument("--workers", default="1,2,4,8,16,32")
    query.add_argument(
        "--workloads",
        default="key_retrieval,string_equality,numeric_range,timestamp_range",
    )
    return parser.parse_args()


def timestamp_values() -> list[str]:
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    return [
        (base + timedelta(seconds=index)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for index in range(TIMESTAMP_CARDINALITY)
    ]


def document_item(index: int, timestamps: list[str]) -> srotara_pb2.PutDocumentItem:
    encoded = json.dumps(
        {
            "id": f"record-{index:012}",
            "category": f"category-{index % STRING_CARDINALITY:05}",
            "score": index,
            "created": timestamps[index % TIMESTAMP_CARDINALITY],
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"i{index}",
        collection=COLLECTION,
        document=srotara_pb2.DocumentInput(json=encoded),
    )


def write_report(path: Path, report: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f"{path.suffix}.tmp")
    temporary.write_text(json.dumps(report, indent=2), encoding="utf-8")
    temporary.replace(path)


def wait_ready(endpoint: str, timeout_seconds: float = 180.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    backoff = 0.05
    with grpc.insecure_channel(endpoint) as channel:
        collections = srotara_pb2_grpc.CollectionServiceStub(channel)
        while time.monotonic() < deadline:
            try:
                collections.GetCollectionStatus(
                    srotara_pb2.GetCollectionStatusRequest(name=COLLECTION),
                    timeout=2,
                )
                return
            except grpc.RpcError:
                time.sleep(backoff)
                backoff = min(backoff * 2, 1.0)
    raise TimeoutError(f"server at {endpoint} did not become ready")


def ingest(args: argparse.Namespace) -> int:
    if min(
        args.records,
        args.stream_items,
        args.stop_after_fully_rejected_streams,
    ) < 1:
        raise ValueError("ingest dimensions must be positive")
    if args.start_record < 0:
        raise ValueError("start record must not be negative")

    wait_ready(args.endpoint)
    timestamps = timestamp_values()
    accepted = 0
    rejected = 0
    contiguous_prefix = args.start_record
    fully_rejected_streams = 0
    first_error: dict[str, object] | None = None
    started = time.monotonic()
    stopped_early = False

    with grpc.insecure_channel(args.endpoint) as channel:
        documents = srotara_pb2_grpc.DocumentServiceStub(channel)
        final_record = args.start_record + args.records
        for start in range(
            args.start_record,
            final_record,
            args.stream_items,
        ):
            end = min(final_record, start + args.stream_items)
            stream_accepted = 0
            stream_rejected = 0
            try:
                responses = documents.PutDocuments(
                    (
                        document_item(index, timestamps)
                        for index in range(start, end)
                    ),
                    timeout=600,
                )
                for response in responses:
                    index = int(response.item_id[1:])
                    if response.HasField("error"):
                        rejected += 1
                        stream_rejected += 1
                        if first_error is None:
                            first_error = {
                                "record_index": index,
                                "code": int(response.error.code),
                                "reason": response.error.reason,
                                "retryable": response.error.retryable,
                            }
                    else:
                        accepted += 1
                        stream_accepted += 1
                        if index == contiguous_prefix:
                            contiguous_prefix += 1
            except grpc.RpcError as error:
                first_error = first_error or {
                    "grpc_code": error.code().name,
                    "reason": error.details(),
                }
                stopped_early = True

            fully_rejected_streams = (
                fully_rejected_streams + 1 if stream_accepted == 0 else 0
            )
            report = {
                "benchmark": "srotara-container-capacity-v1",
                "phase": "ingest",
                "status": "running",
                "endpoint": args.endpoint,
                "maximum_records_attempted": args.records,
                "start_record": args.start_record,
                "records_sent": end - args.start_record,
                "total_records_sent_through": end,
                "accepted_records": accepted,
                "total_accepted_records": args.start_record + accepted,
                "rejected_records": rejected,
                "contiguous_accepted_prefix": contiguous_prefix,
                "elapsed_seconds": time.monotonic() - started,
                "first_error": first_error,
            }
            write_report(args.output, report)
            print(
                f"sent={end} accepted={accepted} rejected={rejected}",
                flush=True,
            )
            if stopped_early or (
                fully_rejected_streams
                >= args.stop_after_fully_rejected_streams
            ):
                stopped_early = True
                break

    elapsed = max(time.monotonic() - started, 1e-9)
    report.update(
        {
            "status": "capacity_reached" if rejected or stopped_early else "complete",
            "stopped_early": stopped_early,
            "ingest_documents_per_second": accepted / elapsed,
            "elapsed_seconds": elapsed,
        }
    )
    write_report(args.output, report)
    return 0


def percentile(values: list[float], quantile: float) -> int:
    values.sort()
    position = min(len(values) - 1, int((len(values) - 1) * quantile))
    return int(values[position])


Operation = Callable[
    [
        random.Random,
        srotara_pb2_grpc.DocumentServiceStub,
        srotara_pb2_grpc.QueryServiceStub,
    ],
    None,
]


def execute_query(
    queries: srotara_pb2_grpc.QueryServiceStub,
    expression: srotara_pb2.QueryExpression,
) -> int:
    response = queries.ExecuteQuery(
        srotara_pb2.ExecuteQueryRequest(
            collection=COLLECTION,
            expression=expression,
            fields=["id"],
            limit=QUERY_LIMIT,
        ),
        timeout=30,
    )
    return len(response.documents)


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


def operation_worker(
    endpoint: str,
    worker: int,
    operations: int,
    operation: Operation,
) -> list[float]:
    random_source = random.Random(SEED + worker)
    latencies: list[float] = []
    with grpc.insecure_channel(endpoint) as channel:
        documents = srotara_pb2_grpc.DocumentServiceStub(channel)
        queries = srotara_pb2_grpc.QueryServiceStub(channel)
        for _ in range(operations):
            started = time.perf_counter_ns()
            operation(random_source, documents, queries)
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
        futures = [
            executor.submit(
                operation_worker,
                endpoint,
                worker,
                base + int(worker < remainder),
                operation,
            )
            for worker in range(workers)
        ]
        latencies = [
            latency for future in futures for latency in future.result()
        ]
    return latencies, max(time.perf_counter() - started, 1e-9)


def measurement(latencies: list[float], seconds: float) -> dict[str, object]:
    return {
        "operations": len(latencies),
        "operations_per_second": len(latencies) / seconds,
        "latency_microseconds": {
            "p50": percentile(latencies, 0.50),
            "p95": percentile(latencies, 0.95),
            "p99": percentile(latencies, 0.99),
            "p999": percentile(latencies, 0.999),
        },
    }


def query(args: argparse.Namespace) -> int:
    if min(args.records, args.operations, args.warmup_operations) < 1:
        raise ValueError("query dimensions must be positive")
    workers = [int(value) for value in args.workers.split(",")]
    if not workers or min(workers) < 1:
        raise ValueError("workers must be positive")

    wait_ready(args.endpoint)
    timestamps = timestamp_values()

    def key_operation(
        random_source: random.Random,
        documents: srotara_pb2_grpc.DocumentServiceStub,
        _queries: srotara_pb2_grpc.QueryServiceStub,
    ) -> None:
        index = random_source.randrange(args.records)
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
        random_source: random.Random,
        _documents: srotara_pb2_grpc.DocumentServiceStub,
        queries: srotara_pb2_grpc.QueryServiceStub,
    ) -> None:
        residue = random_source.randrange(STRING_CARDINALITY)
        actual = execute_query(
            queries,
            equality(
                "category",
                string_value=f"category-{residue:05}",
            ),
        )
        if actual != QUERY_LIMIT:
            raise AssertionError(f"string query returned {actual}")

    def numeric_operation(
        random_source: random.Random,
        _documents: srotara_pb2_grpc.DocumentServiceStub,
        queries: srotara_pb2_grpc.QueryServiceStub,
    ) -> None:
        lower = random_source.randrange(args.records - RANGE_RESULTS + 1)
        upper = lower + RANGE_RESULTS - 1
        actual = execute_query(
            queries,
            indexed_range(
                "score",
                srotara_pb2.FieldValue(int64_value=lower),
                srotara_pb2.FieldValue(int64_value=upper),
            ),
        )
        if actual != RANGE_RESULTS:
            raise AssertionError(f"numeric query returned {actual}")

    def timestamp_operation(
        random_source: random.Random,
        _documents: srotara_pb2_grpc.DocumentServiceStub,
        queries: srotara_pb2_grpc.QueryServiceStub,
    ) -> None:
        lower = random_source.randrange(TIMESTAMP_CARDINALITY - 1)
        actual = execute_query(
            queries,
            indexed_range(
                "created",
                srotara_pb2.FieldValue(timestamp_value=timestamps[lower]),
                srotara_pb2.FieldValue(timestamp_value=timestamps[lower + 1]),
            ),
        )
        if actual != QUERY_LIMIT:
            raise AssertionError(f"timestamp query returned {actual}")

    def mixed_operation(
        random_source: random.Random,
        documents: srotara_pb2_grpc.DocumentServiceStub,
        queries: srotara_pb2_grpc.QueryServiceStub,
    ) -> None:
        operation = (
            key_operation,
            string_operation,
            numeric_operation,
            timestamp_operation,
        )[random_source.randrange(4)]
        operation(random_source, documents, queries)

    available_operations = {
        "key_retrieval": key_operation,
        "string_equality": string_operation,
        "numeric_range": numeric_operation,
        "timestamp_range": timestamp_operation,
        "mixed_balanced": mixed_operation,
    }
    workload_names = args.workloads.split(",")
    unknown = set(workload_names) - available_operations.keys()
    if unknown:
        raise ValueError(f"unknown workloads: {sorted(unknown)}")
    operations = {
        name: available_operations[name]
        for name in workload_names
    }
    report: dict[str, object] = {
        "benchmark": "srotara-container-capacity-v1",
        "phase": "query",
        "status": "running",
        "endpoint": args.endpoint,
        "records_in_contiguous_prefix": args.records,
        "single_request_rpcs": True,
        "query_limit": QUERY_LIMIT,
        "active_user_levels": workers,
        "results": {},
    }

    for worker_count in workers:
        level: dict[str, object] = {}
        for name, operation in operations.items():
            run_operation(
                args.endpoint,
                worker_count,
                args.warmup_operations,
                operation,
            )
            latencies, seconds = run_operation(
                args.endpoint,
                worker_count,
                args.operations,
                operation,
            )
            level[name] = measurement(latencies, seconds)
            print(
                f"users={worker_count} workload={name} "
                f"ops={level[name]['operations_per_second']:.2f}/s",
                flush=True,
            )
        report["results"][str(worker_count)] = level
        write_report(args.output, report)

    report["status"] = "complete"
    write_report(args.output, report)
    return 0


def main() -> int:
    args = arguments()
    return ingest(args) if args.phase == "ingest" else query(args)


if __name__ == "__main__":
    raise SystemExit(main())
