"""Real-server Phase 1 catalog load, restart, pagination, and churn workload."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import grpc
import psutil

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--collections", type=int, default=10_000)
    parser.add_argument("--page-size", type=int, default=250)
    parser.add_argument("--churn-operations", type=int, default=100)
    parser.add_argument("--reader-workers", type=int, default=8)
    parser.add_argument("--reader-operations", type=int, default=1_000)
    parser.add_argument("--startup-timeout-seconds", type=float, default=600.0)
    parser.add_argument("--output", type=Path)
    return parser.parse_args()


def field_definition() -> dict[str, object]:
    return {
        "name": "id",
        "value_type": "STRING",
        "cardinality": "SCALAR",
        "key": True,
        "nullable": False,
    }


def protobuf_definition(name: str) -> srotara_pb2.CollectionDefinition:
    return srotara_pb2.CollectionDefinition(
        name=name,
        schema_version=1,
        fields=[
            srotara_pb2.FieldDefinition(
                name="id",
                value_type=srotara_pb2.VALUE_TYPE_STRING,
                cardinality=srotara_pb2.CARDINALITY_SCALAR,
                key=True,
                nullable=False,
            )
        ],
    )


def percentile(values: list[float], quantile: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * quantile))
    return int(ordered[index])


def process_handles(process: psutil.Process) -> int:
    if hasattr(process, "num_handles"):
        return int(process.num_handles())
    return int(process.num_fds())


def wait_ready(
    process: subprocess.Popen[bytes], ready_file: Path, timeout: float
) -> tuple[str, float]:
    started = time.monotonic()
    deadline = started + timeout
    while time.monotonic() < deadline:
        status = process.poll()
        if status is not None:
            raise RuntimeError(f"server exited before readiness with status {status}")
        if ready_file.exists():
            state = json.loads(ready_file.read_text(encoding="utf-8"))
            endpoint = state["grpc_address"]
            try:
                with grpc.insecure_channel(endpoint) as channel:
                    client = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    if client.Readiness(
                        srotara_pb2.HealthRequest(), timeout=2
                    ).serving:
                        return endpoint, (time.monotonic() - started) * 1000
            except grpc.RpcError:
                pass
        time.sleep(0.025)
    raise TimeoutError("server readiness deadline elapsed")


def reader_work(
    endpoint: str, collection_count: int, operations: int, worker: int
) -> list[float]:
    latencies: list[float] = []
    with grpc.insecure_channel(endpoint) as channel:
        client = srotara_pb2_grpc.CollectionServiceStub(channel)
        for operation in range(operations):
            index = (operation * 104_729 + worker * 7_919) % collection_count
            started = time.perf_counter_ns()
            response = client.GetCollection(
                srotara_pb2.GetCollectionRequest(name=f"Collection{index:08}"),
                timeout=10,
            )
            if not response.collection.collection_id:
                raise RuntimeError("catalog reader returned an empty identity")
            latencies.append((time.perf_counter_ns() - started) / 1_000)
    return latencies


def churn_work(endpoint: str, operations: int) -> None:
    with grpc.insecure_channel(endpoint) as channel:
        writer = srotara_pb2_grpc.CollectionServiceStub(channel)
        for operation in range(operations):
            name = f"TestChurn{operation:08}"
            created = writer.CreateCollection(
                srotara_pb2.CreateCollectionRequest(
                    collection=protobuf_definition(name),
                    idempotency_key=f"catalog-load-create-{operation}",
                ),
                timeout=30,
            )
            if not created.collection.collection_id:
                raise RuntimeError("churn create returned no identity")
            writer.DeleteCollection(
                srotara_pb2.DeleteCollectionRequest(
                    name=name,
                    idempotency_key=f"catalog-load-delete-{operation}",
                ),
                timeout=30,
            )


def main() -> int:
    args = parse_args()
    if args.collections < 1 or not 1 <= args.page_size <= 1_000:
        raise ValueError("collections must be positive and page-size must be 1..1000")

    with tempfile.TemporaryDirectory(prefix="srotara-catalog-load-") as temporary:
        root = Path(temporary)
        data_dir = root / "data"
        ready_file = root / "ready.json"
        config = root / "server.yaml"
        stdout_path = root / "server.stdout.log"
        stderr_path = root / "server.stderr.log"
        configuration = {
            "config_version": 1,
            "mode": "development",
            "node_id": "phase1-catalog-load",
            "data_dir": data_dir.as_posix(),
            "grpc": {
                "listen": "127.0.0.1:0",
                "max_decoding_message_bytes": 8 * 1024 * 1024,
                "max_encoding_message_bytes": 8 * 1024 * 1024,
                "max_concurrent_requests": 1024,
                "request_timeout_ms": 300_000,
                "tls": {"enabled": False},
            },
            "shutdown_grace_ms": 10_000,
            "log": {"filter": "info", "json": True},
            "ready_file": ready_file.as_posix(),
            "collections": [
                {
                    "name": f"Collection{index:08}",
                    "schema_version": 1,
                    "fields": [field_definition()],
                }
                for index in range(args.collections)
            ],
        }
        config.write_text(json.dumps(configuration), encoding="utf-8")

        with (
            stdout_path.open("wb") as stdout,
            stderr_path.open("wb") as stderr,
        ):
            process = subprocess.Popen(
                [str(args.server), "--config", str(config)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
            )
            try:
                endpoint, initial_startup_ms = wait_ready(
                    process, ready_file, args.startup_timeout_seconds
                )
                with grpc.insecure_channel(endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="catalog-load-restart-boundary"
                        ),
                        timeout=10,
                    )
                process.wait(timeout=20)
                if process.returncode != 0:
                    raise RuntimeError(
                        f"bootstrap server returned non-zero status {process.returncode}"
                    )
                ready_file.unlink(missing_ok=True)
                process = subprocess.Popen(
                    [str(args.server), "--config", str(config)],
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=stderr,
                )
                endpoint, restart_ms = wait_ready(
                    process, ready_file, args.startup_timeout_seconds
                )
                observed = psutil.Process(process.pid)
                rss_after_start = observed.memory_info().rss
                handles_after_start = process_handles(observed)

                list_started = time.monotonic()
                listed = 0
                page_count = 0
                token = ""
                with grpc.insecure_channel(endpoint) as channel:
                    client = srotara_pb2_grpc.CollectionServiceStub(channel)
                    while True:
                        page = client.ListCollections(
                            srotara_pb2.ListCollectionsRequest(
                                page_size=args.page_size, page_token=token
                            ),
                            timeout=30,
                        )
                        listed += len(page.collections)
                        page_count += 1
                        token = page.next_page_token
                        if not token:
                            break
                    if listed != args.collections:
                        raise RuntimeError(
                            f"expected {args.collections} collections, listed {listed}"
                        )
                    storage = client.GetStorageStatus(
                        srotara_pb2.GetStorageStatusRequest(), timeout=30
                    )
                list_ms = (time.monotonic() - list_started) * 1000

                reader_started = time.monotonic()
                with ThreadPoolExecutor(max_workers=args.reader_workers + 1) as executor:
                    writer_future = executor.submit(
                        churn_work, endpoint, args.churn_operations
                    )
                    reader_futures = [
                        executor.submit(
                            reader_work,
                            endpoint,
                            args.collections,
                            args.reader_operations,
                            worker,
                        )
                        for worker in range(args.reader_workers)
                    ]
                    reader_latencies = [
                        latency
                        for future in reader_futures
                        for latency in future.result()
                    ]
                    reader_seconds = max(
                        time.monotonic() - reader_started, sys.float_info.epsilon
                    )
                    writer_future.result()

                # Allow closed client transports to leave the server's connection set before
                # checking for handle growth; this measures steady state rather than teardown.
                time.sleep(1)
                rss_after_load = observed.memory_info().rss
                handles_after_load = process_handles(observed)
                with grpc.insecure_channel(endpoint) as channel:
                    collection = srotara_pb2_grpc.CollectionServiceStub(channel)
                    storage = collection.GetStorageStatus(
                        srotara_pb2.GetStorageStatusRequest(), timeout=30
                    )
                    for probe in range(min(args.collections, 100)):
                        collection.GetCollection(
                            srotara_pb2.GetCollectionRequest(
                                name=f"Collection{probe:08}"
                            ),
                            timeout=10,
                        )
                time.sleep(1)
                rss_after_steady_probe = observed.memory_info().rss
                handles_after_steady_probe = process_handles(observed)
                with grpc.insecure_channel(endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(reason="catalog-load-complete"),
                        timeout=10,
                    )
                process.wait(timeout=20)
                if process.returncode != 0:
                    raise RuntimeError(
                        f"server returned non-zero status {process.returncode}"
                    )

                report = {
                    "benchmark": "srotara-catalog-grpc-load-v1",
                    "collections": args.collections,
                    "page_size": args.page_size,
                    "initial_bootstrap_milliseconds": initial_startup_ms,
                    "restart_milliseconds": restart_ms,
                    "list_milliseconds": list_ms,
                    "list_pages": page_count,
                    "reader_workers": args.reader_workers,
                    "reader_operations": len(reader_latencies),
                    "reader_operations_per_second": len(reader_latencies)
                    / reader_seconds,
                    "get_latency_microseconds": {
                        "p50": percentile(reader_latencies, 0.50),
                        "p95": percentile(reader_latencies, 0.95),
                        "p99": percentile(reader_latencies, 0.99),
                        "p999": percentile(reader_latencies, 0.999),
                        "maximum": int(max(reader_latencies, default=0)),
                    },
                    "churn_operations": args.churn_operations,
                    "rss_after_start_bytes": rss_after_start,
                    "rss_after_load_bytes": rss_after_load,
                    "rss_growth_bytes": rss_after_load - rss_after_start,
                    "handles_after_start": handles_after_start,
                    "handles_after_load": handles_after_load,
                    "handle_growth": handles_after_load - handles_after_start,
                    "handles_after_steady_probe": handles_after_steady_probe,
                    "steady_probe_handle_growth": handles_after_steady_probe
                    - handles_after_load,
                    "rss_after_steady_probe_bytes": rss_after_steady_probe,
                    "steady_probe_rss_growth_bytes": rss_after_steady_probe
                    - rss_after_load,
                    "mapped_bytes": storage.mapped_bytes,
                    "mapped_file_count": storage.mapped_file_count,
                    "active_manifest_file_bytes": storage.active_manifest_file_bytes,
                    "catalog_generation": storage.catalog_generation,
                }
                encoded = json.dumps(report, indent=2, sort_keys=True)
                if args.output:
                    args.output.parent.mkdir(parents=True, exist_ok=True)
                    args.output.write_text(encoded + "\n", encoding="utf-8")
                else:
                    print(encoded)
                return 0
            except Exception:
                process.kill()
                process.wait(timeout=10)
                print(stdout_path.read_text(encoding="utf-8", errors="replace"), file=sys.stderr)
                print(stderr_path.read_text(encoding="utf-8", errors="replace"), file=sys.stderr)
                raise


if __name__ == "__main__":
    raise SystemExit(main())
