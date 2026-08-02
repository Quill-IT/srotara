"""Build and compare the SCM reference-data paths in PostgreSQL and Srotara."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
from dataclasses import dataclass
from datetime import date, timedelta
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import threading
import time
from typing import Any, Callable

import grpc
import psutil
import psycopg


SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parents[1]
GENERATED = ROOT / "clients" / "python" / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


TIME_COLLECTION = "SCMTimeMember"
ITEM_COLLECTION = "SCMItemMember"
DATASET_VERSION = "scm-reference-v4-warm-unique-string"
SEED = 20260801
QUERY_LIMIT = 100
SCREEN_QUERIES = 256
GIB = 1024**3


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command",
        choices=("setup-postgres", "ingest-srotara", "benchmark", "native", "all"),
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get(
            "SROTARA_SCM_POSTGRES_DSN",
            "postgresql://postgres@127.0.0.1:5432/postgres",
        ),
    )
    parser.add_argument(
        "--server",
        type=Path,
        default=ROOT / "target" / "release" / "srotara-server.exe",
    )
    parser.add_argument(
        "--artifacts",
        type=Path,
        default=ROOT / "artifacts" / "scm-attribute",
    )
    parser.add_argument("--items", type=int, default=100_000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--operations", type=int, default=2_000)
    parser.add_argument("--warmup-operations", type=int, default=200)
    parser.add_argument("--native-duration-seconds", type=int, default=5)
    parser.add_argument("--native-warmup-seconds", type=int, default=2)
    parser.add_argument("--native-repetitions", type=int, default=5)
    parser.add_argument("--ingest-workers", type=int, default=4)
    parser.add_argument("--stream-items", type=int, default=10_000)
    parser.add_argument("--startup-timeout-seconds", type=float, default=300.0)
    parser.add_argument("--reset", action="store_true")
    return parser.parse_args()


def validate_arguments(args: argparse.Namespace) -> None:
    dimensions = (
        args.items,
        args.workers,
        args.operations,
        args.warmup_operations,
        args.ingest_workers,
        args.stream_items,
        args.native_duration_seconds,
        args.native_repetitions,
    )
    if min(dimensions) < 1:
        raise ValueError("all benchmark dimensions must be positive")
    if args.items < SCREEN_QUERIES:
        raise ValueError(f"items must be at least {SCREEN_QUERIES}")
    if args.workers > 64 or args.ingest_workers > 16:
        raise ValueError("worker counts exceed the benchmark safety bound")


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2), encoding="utf-8")
    temporary.replace(path)


def percentile(values: list[float], quantile: float) -> int:
    ordered = sorted(values)
    position = min(len(ordered) - 1, int((len(ordered) - 1) * quantile))
    return int(ordered[position])


def measurement(latencies: list[float], seconds: float) -> dict[str, Any]:
    return {
        "operations": len(latencies),
        "operations_per_second": len(latencies) / max(seconds, 1e-9),
        "latency_microseconds": {
            "p50": percentile(latencies, 0.50),
            "p95": percentile(latencies, 0.95),
            "p99": percentile(latencies, 0.99),
            "p999": percentile(latencies, 0.999),
        },
        "errors": 0,
    }


def weekly_rows() -> list[tuple[str, str, date, date]]:
    rows: list[tuple[str, str, date, date]] = []
    current = date(2020, 1, 6)
    while current <= date(2029, 12, 31):
        iso_year, iso_week, _ = current.isocalendar()
        rows.append(
            (
                f"WEEK-{iso_year:04}-{iso_week:02}",
                f"FY-{current.year:04}",
                current,
                current + timedelta(days=6),
            )
        )
        current += timedelta(days=7)
    return rows


def setup_postgres(args: argparse.Namespace) -> dict[str, Any]:
    started = time.monotonic()
    with psycopg.connect(args.postgres_dsn, autocommit=True) as connection:
        connection.execute("SET application_name = 'srotara-scm-setup'")
        if args.reset:
            connection.execute("DROP SCHEMA IF EXISTS srotara_scm CASCADE")
        connection.execute((SCRIPT_DIR / "postgres_setup.sql").read_text("utf-8"))
        item_count = connection.execute(
            "SELECT count(*) FROM srotara_scm.item_member"
        ).fetchone()[0]
        if item_count not in (0, args.items):
            raise RuntimeError(
                "item_member contains a partial or differently sized dataset "
                f"({item_count} rows); rerun with --reset"
            )
        if item_count == 0:
            load_sql = (SCRIPT_DIR / "postgres_item_load.sql").read_text("utf-8")
            connection.execute(load_sql.replace("%s", str(args.items), 1))
        connection.execute((SCRIPT_DIR / "postgres_indexes.sql").read_text("utf-8"))
        counts = connection.execute(
            """
            SELECT
                (SELECT count(*) FROM srotara_scm.time_member),
                (SELECT count(*) FROM srotara_scm.item_member)
            """
        ).fetchone()
        if counts != (len(weekly_rows()), args.items):
            raise AssertionError(
                f"PostgreSQL counts do not match: expected "
                f"{(len(weekly_rows()), args.items)}, observed {counts}"
            )
        return {
            "time_rows": counts[0],
            "item_rows": counts[1],
            "elapsed_seconds": time.monotonic() - started,
            "version": connection.execute("SELECT version()").fetchone()[0],
        }


def collection_configuration() -> list[dict[str, Any]]:
    scalar = "SCALAR"
    return [
        {
            "name": TIME_COLLECTION,
            "schema_version": 1,
            "fields": [
                {
                    "name": "week_id",
                    "value_type": "STRING",
                    "cardinality": scalar,
                    "key": True,
                    "nullable": False,
                },
                {
                    "name": "fiscal_year_code",
                    "value_type": "STRING",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "STRING"},
                },
                {
                    "name": "start_date",
                    "value_type": "DATE",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "DATE"},
                },
                {
                    "name": "end_date",
                    "value_type": "DATE",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "DATE"},
                },
            ],
        },
        {
            "name": ITEM_COLLECTION,
            "schema_version": 1,
            "fields": [
                {
                    "name": "item_id",
                    "value_type": "INT64",
                    "cardinality": scalar,
                    "key": True,
                    "nullable": False,
                },
                {
                    "name": "item_code",
                    "value_type": "STRING",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "STRING"},
                },
                {
                    "name": "class_code",
                    "value_type": "STRING",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "STRING"},
                },
                {
                    "name": "assortment_rank",
                    "value_type": "INT64",
                    "cardinality": scalar,
                    "key": False,
                    "nullable": False,
                    "index": {"type": "NUMERIC"},
                },
            ],
        },
    ]


def write_srotara_configuration(args: argparse.Namespace) -> tuple[Path, Path]:
    args.artifacts.mkdir(parents=True, exist_ok=True)
    ready_file = args.artifacts / "ready.json"
    config_file = args.artifacts / "srotara.json"
    configuration = {
        "config_version": 1,
        "mode": "development",
        "node_id": "scm-benchmark-4core-16gb",
        "data_dir": (args.artifacts / "srotara-data").resolve().as_posix(),
        "grpc": {
            "listen": "127.0.0.1:0",
            "max_decoding_message_bytes": 8 * 1024 * 1024,
            "max_encoding_message_bytes": 16 * 1024 * 1024,
            "max_concurrent_requests": 2048,
            "request_timeout_ms": 300_000,
            "tls": {"enabled": False},
        },
        "storage": {
            "recovery_log_bytes": 512 * 1024 * 1024,
            "primary_delta_bytes": 512 * 1024 * 1024,
            "flush_interval_ms": 5_000,
            "compaction_generation_trigger": 64,
            "compaction_max_input_bytes": 16 * GIB,
            "compaction_memory_budget_bytes": 512 * 1024 * 1024,
            "compaction_io_bytes_per_second": 0,
            "compaction_cpu_yield_documents": 4096,
            "minimum_free_disk_bytes": 0,
            "emergency_reserve_bytes": 0,
        },
        "query": {
            "max_batch_queries": SCREEN_QUERIES,
            "max_batch_parallelism": 4,
            "global_batch_parallelism": 16,
            "response_chunk_documents": 256,
            "response_channel_capacity": 32,
            "default_item_timeout_ms": 30_000,
        },
        "performance": {"sample_rate": 0},
        "shutdown_grace_ms": 30_000,
        "log": {"filter": "warn", "json": True},
        "ready_file": ready_file.resolve().as_posix(),
        "collections": collection_configuration(),
    }
    atomic_json(config_file, configuration)
    return config_file, ready_file


if os.name == "nt":
    from ctypes import wintypes

    class IoCounters(ctypes.Structure):
        _fields_ = [
            ("read_operations", ctypes.c_ulonglong),
            ("write_operations", ctypes.c_ulonglong),
            ("other_operations", ctypes.c_ulonglong),
            ("read_bytes", ctypes.c_ulonglong),
            ("write_bytes", ctypes.c_ulonglong),
            ("other_bytes", ctypes.c_ulonglong),
        ]

    class BasicLimitInformation(ctypes.Structure):
        _fields_ = [
            ("per_process_user_time_limit", ctypes.c_longlong),
            ("per_job_user_time_limit", ctypes.c_longlong),
            ("limit_flags", wintypes.DWORD),
            ("minimum_working_set_size", ctypes.c_size_t),
            ("maximum_working_set_size", ctypes.c_size_t),
            ("active_process_limit", wintypes.DWORD),
            ("affinity", ctypes.c_size_t),
            ("priority_class", wintypes.DWORD),
            ("scheduling_class", wintypes.DWORD),
        ]

    class ExtendedLimitInformation(ctypes.Structure):
        _fields_ = [
            ("basic", BasicLimitInformation),
            ("io", IoCounters),
            ("process_memory_limit", ctypes.c_size_t),
            ("job_memory_limit", ctypes.c_size_t),
            ("peak_process_memory_used", ctypes.c_size_t),
            ("peak_job_memory_used", ctypes.c_size_t),
        ]


class WindowsMemoryJob:
    def __init__(self, process_handle: int, memory_bytes: int) -> None:
        self.handle: int | None = None
        if os.name != "nt":
            return
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        kernel32.AssignProcessToJobObject.argtypes = [
            wintypes.HANDLE,
            wintypes.HANDLE,
        ]
        handle = kernel32.CreateJobObjectW(None, None)
        if not handle:
            raise ctypes.WinError(ctypes.get_last_error())
        limits = ExtendedLimitInformation()
        limits.basic.limit_flags = 0x100 | 0x2000
        limits.process_memory_limit = memory_bytes
        if not kernel32.SetInformationJobObject(
            handle,
            9,
            ctypes.byref(limits),
            ctypes.sizeof(limits),
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        if not kernel32.AssignProcessToJobObject(handle, process_handle):
            raise ctypes.WinError(ctypes.get_last_error())
        self.handle = int(handle)

    def close(self) -> None:
        if self.handle is not None and os.name == "nt":
            ctypes.WinDLL("kernel32").CloseHandle(self.handle)
            self.handle = None


class SrotaraServer:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.config_file, self.ready_file = write_srotara_configuration(args)
        self.process: subprocess.Popen[bytes] | None = None
        self.output = None
        self.job: WindowsMemoryJob | None = None
        self.endpoint = ""

    def start(self) -> None:
        if not self.args.server.is_file():
            raise FileNotFoundError(f"Srotara server not found: {self.args.server}")
        self.ready_file.unlink(missing_ok=True)
        log_path = self.args.artifacts / "srotara-server.log"
        self.output = log_path.open("ab")
        environment = os.environ.copy()
        environment["TOKIO_WORKER_THREADS"] = "4"
        self.process = subprocess.Popen(
            [str(self.args.server), "--config", str(self.config_file)],
            stdin=subprocess.DEVNULL,
            stdout=self.output,
            stderr=subprocess.STDOUT,
            env=environment,
        )
        observed = psutil.Process(self.process.pid)
        observed.cpu_affinity(list(range(4)))
        process_handle = int(getattr(self.process, "_handle", 0))
        self.job = WindowsMemoryJob(process_handle, 16 * GIB)
        self.endpoint = self._wait_ready()

    def _wait_ready(self) -> str:
        assert self.process is not None
        deadline = time.monotonic() + self.args.startup_timeout_seconds
        backoff = 0.02
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(
                    f"Srotara exited before readiness: {self.process.returncode}"
                )
            if self.ready_file.exists():
                state = json.loads(self.ready_file.read_text("utf-8"))
                endpoint = str(state["grpc_address"])
                with grpc.insecure_channel(endpoint) as channel:
                    collections = srotara_pb2_grpc.CollectionServiceStub(channel)
                    try:
                        for name in (TIME_COLLECTION, ITEM_COLLECTION):
                            status = collections.GetCollectionStatus(
                                srotara_pb2.GetCollectionStatusRequest(name=name),
                                timeout=3,
                            )
                            if not status.ready:
                                raise RuntimeError(f"{name} is not ready")
                        return endpoint
                    except grpc.RpcError:
                        pass
            time.sleep(backoff)
            backoff = min(backoff * 2, 0.5)
        raise TimeoutError("Srotara readiness deadline elapsed")

    def stop(self) -> None:
        if self.process is None:
            return
        if self.process.poll() is None and self.endpoint:
            try:
                with grpc.insecure_channel(self.endpoint) as channel:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(reason="scm-benchmark"),
                        timeout=30,
                    )
            except grpc.RpcError:
                pass
        try:
            self.process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=30)
        self.ready_file.unlink(missing_ok=True)
        if self.job is not None:
            self.job.close()
        if self.output is not None:
            self.output.close()
        self.process = None
        self.output = None
        self.job = None
        self.endpoint = ""


def time_document(row: tuple[str, str, date, date]) -> srotara_pb2.PutDocumentItem:
    week_id, fiscal_year, start, end = row
    document = json.dumps(
        {
            "week_id": week_id,
            "fiscal_year_code": fiscal_year,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
        },
        separators=(",", ":"),
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=week_id,
        collection=TIME_COLLECTION,
        document=srotara_pb2.DocumentInput(json=document),
    )


def item_document(item_id: int) -> srotara_pb2.PutDocumentItem:
    offset = item_id - 1
    document = (
        f'{{"item_id":{item_id},'
        f'"item_code":"ITEM-{item_id:010}",'
        f'"class_code":"CLASS-{offset % 10000:05}",'
        f'"assortment_rank":{item_id}}}'
    ).encode()
    return srotara_pb2.PutDocumentItem(
        item_id=f"item-{item_id}",
        collection=ITEM_COLLECTION,
        document=srotara_pb2.DocumentInput(json=document),
    )


_ingest_local = threading.local()


def ingest_chunk(
    endpoint: str,
    start: int,
    end: int,
) -> int:
    if not hasattr(_ingest_local, "stub"):
        _ingest_local.channel = grpc.insecure_channel(endpoint)
        _ingest_local.stub = srotara_pb2_grpc.DocumentServiceStub(
            _ingest_local.channel
        )
    errors: list[str] = []
    accepted = 0
    responses = _ingest_local.stub.PutDocuments(
        (item_document(item_id) for item_id in range(start, end)),
        timeout=600,
    )
    for response in responses:
        if response.HasField("error"):
            if len(errors) < 5:
                errors.append(
                    f"{response.item_id}: {response.error.reason} "
                    f"retryable={response.error.retryable}"
                )
        else:
            accepted += 1
    if errors or accepted != end - start:
        raise RuntimeError(
            f"Srotara ingest chunk {start}:{end} accepted={accepted}; "
            + "; ".join(errors)
        )
    return accepted


def initial_ingest_state(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "dataset_version": DATASET_VERSION,
        "target_items": args.items,
        "time_complete": False,
        "next_item_id": 1,
        "item_complete": False,
    }


def ingest_srotara(args: argparse.Namespace, endpoint: str) -> dict[str, Any]:
    state_path = args.artifacts / "ingest-state.json"
    if state_path.exists():
        state = json.loads(state_path.read_text("utf-8"))
        if (
            state.get("dataset_version") != DATASET_VERSION
            or state.get("target_items") != args.items
        ):
            raise RuntimeError("Srotara ingest state does not match this dataset")
    else:
        state = initial_ingest_state(args)
        with grpc.insecure_channel(endpoint) as channel:
            collections = srotara_pb2_grpc.CollectionServiceStub(channel)
            visible = max(
                collections.GetCollectionStatus(
                    srotara_pb2.GetCollectionStatusRequest(name=name), timeout=30
                ).visible_sequence
                for name in (TIME_COLLECTION, ITEM_COLLECTION)
            )
        if visible:
            raise RuntimeError(
                "Srotara contains data but has no matching ingest checkpoint; "
                "rerun with --reset"
            )
        atomic_json(state_path, state)

    started = time.monotonic()
    if not state["time_complete"]:
        with grpc.insecure_channel(endpoint) as channel:
            documents = srotara_pb2_grpc.DocumentServiceStub(channel)
            errors = [
                result.error.reason
                for result in documents.PutDocuments(
                    (time_document(row) for row in weekly_rows()), timeout=300
                )
                if result.HasField("error")
            ]
        if errors:
            raise RuntimeError(f"time-member ingestion failed: {errors[:5]}")
        state["time_complete"] = True
        atomic_json(state_path, state)

    accepted_this_run = 0
    first = int(state["next_item_id"])
    with ThreadPoolExecutor(max_workers=args.ingest_workers) as executor:
        while first <= args.items:
            chunks: list[tuple[int, int]] = []
            for _ in range(args.ingest_workers):
                if first > args.items:
                    break
                end = min(args.items + 1, first + args.stream_items)
                chunks.append((first, end))
                first = end
            futures = [
                executor.submit(ingest_chunk, endpoint, start, end)
                for start, end in chunks
            ]
            accepted_this_run += sum(future.result() for future in futures)
            state["next_item_id"] = max(end for _, end in chunks)
            atomic_json(state_path, state)
            completed = int(state["next_item_id"]) - 1
            if completed % 100_000 < args.ingest_workers * args.stream_items:
                elapsed = max(time.monotonic() - started, 1e-9)
                print(
                    f"Srotara items {completed:,}/{args.items:,} "
                    f"({accepted_this_run / elapsed:,.0f} docs/s)",
                    flush=True,
                )
    state["item_complete"] = True
    atomic_json(state_path, state)
    return {
        "time_rows": len(weekly_rows()),
        "item_rows": args.items,
        "accepted_this_run": accepted_this_run,
        "elapsed_seconds": time.monotonic() - started,
        "checkpoint": str(state_path.resolve()),
    }


def wait_durable(endpoint: str, timeout_seconds: float = 900.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    backoff = 0.02
    with grpc.insecure_channel(endpoint) as channel:
        collections = srotara_pb2_grpc.CollectionServiceStub(channel)
        while time.monotonic() < deadline:
            statuses = [
                collections.GetCollectionStatus(
                    srotara_pb2.GetCollectionStatusRequest(name=name), timeout=30
                )
                for name in (TIME_COLLECTION, ITEM_COLLECTION)
            ]
            if all(s.visible_sequence == s.durable_sequence for s in statuses):
                return
            time.sleep(backoff)
            backoff = min(backoff * 1.5, 1.0)
    raise TimeoutError("Srotara durability catch-up deadline elapsed")


def compact_srotara(endpoint: str) -> dict[str, Any]:
    results: dict[str, Any] = {}
    with grpc.insecure_channel(endpoint) as channel:
        collections = srotara_pb2_grpc.CollectionServiceStub(channel)
        for name in (TIME_COLLECTION, ITEM_COLLECTION):
            before = collections.GetCollectionStatus(
                srotara_pb2.GetCollectionStatusRequest(name=name), timeout=30
            )
            operations: list[dict[str, Any]] = []
            previous_generations = before.sealed_generations
            for _ in range(5):
                accepted = collections.StartStorageMaintenance(
                    srotara_pb2.StartStorageMaintenanceRequest(
                        collection=name,
                        kind=srotara_pb2.STORAGE_MAINTENANCE_KIND_COMPACT,
                    ),
                    timeout=30,
                )
                deadline = time.monotonic() + 900
                while time.monotonic() < deadline:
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
                    time.sleep(0.05)
                else:
                    raise TimeoutError(f"compaction timed out for {name}")
                operations.append(
                    {
                        "input_generations": operation.input_generations,
                        "output_generations": operation.output_generations,
                        "input_bytes": operation.input_bytes,
                        "output_bytes": operation.output_bytes,
                        "bytes_reclaimed": operation.bytes_reclaimed,
                    }
                )
                after = collections.GetCollectionStatus(
                    srotara_pb2.GetCollectionStatusRequest(name=name), timeout=30
                )
                if after.sealed_generations <= 2 or (
                    after.sealed_generations >= previous_generations
                ):
                    break
                previous_generations = after.sealed_generations
            results[name] = {
                "sealed_generations_before": before.sealed_generations,
                "sealed_generations_after": after.sealed_generations,
                "operations": operations,
            }
    return results


@dataclass(frozen=True)
class Workload:
    name: str
    collection: str
    key_field: str
    kind: str
    sql: str
    parameters: Callable[[int], tuple[Any, ...]]
    expected: Callable[[int], int]
    value_kind: str = ""
    index_field: str = ""


def deterministic_item(operation: int, items: int) -> int:
    return ((operation * 1_103_515_245 + SEED) % items) + 1


def workloads(items: int) -> list[Workload]:
    weeks = weekly_rows()
    fiscal_counts: dict[str, int] = {}
    for _, fiscal_year, _, _ in weeks:
        fiscal_counts[fiscal_year] = fiscal_counts.get(fiscal_year, 0) + 1
    years = sorted(fiscal_counts)

    def item_value(operation: int) -> tuple[int]:
        return (deterministic_item(operation, items),)

    def item_code(operation: int) -> tuple[str]:
        item_id = deterministic_item(operation, items)
        return (f"ITEM-{item_id:010}",)

    def item_range(operation: int) -> tuple[int, int]:
        lower = min(deterministic_item(operation, items), items - QUERY_LIMIT + 1)
        return lower, lower + QUERY_LIMIT - 1

    def time_key(operation: int) -> tuple[str]:
        return (weeks[operation % len(weeks)][0],)

    def time_string(operation: int) -> tuple[str]:
        return (years[operation % len(years)],)

    def time_range(operation: int) -> tuple[date, date]:
        start_index = operation % (len(weeks) - 3)
        return weeks[start_index][2], weeks[start_index + 3][2]

    return [
        Workload(
            "time_key",
            TIME_COLLECTION,
            "week_id",
            "key",
            "SELECT week_id FROM srotara_scm.time_member WHERE week_id = %s",
            time_key,
            lambda _operation: 1,
            value_kind="string",
        ),
        Workload(
            "time_string_index",
            TIME_COLLECTION,
            "week_id",
            "equality",
            """SELECT week_id FROM srotara_scm.time_member
               WHERE fiscal_year_code = %s ORDER BY week_id LIMIT 100""",
            time_string,
            lambda operation: fiscal_counts[time_string(operation)[0]],
            value_kind="string",
            index_field="fiscal_year_code",
        ),
        Workload(
            "time_date_range",
            TIME_COLLECTION,
            "week_id",
            "range",
            """SELECT week_id FROM srotara_scm.time_member
               WHERE start_date BETWEEN %s AND %s ORDER BY week_id LIMIT 100""",
            time_range,
            lambda _operation: 4,
            value_kind="date",
            index_field="start_date",
        ),
        Workload(
            "item_key",
            ITEM_COLLECTION,
            "item_id",
            "key",
            "SELECT item_id FROM srotara_scm.item_member WHERE item_id = %s",
            item_value,
            lambda _operation: 1,
            value_kind="int64",
        ),
        Workload(
            "item_string_index",
            ITEM_COLLECTION,
            "item_id",
            "equality",
            """SELECT item_id FROM srotara_scm.item_member
               WHERE item_code = %s ORDER BY item_id LIMIT 100""",
            item_code,
            lambda _operation: 1,
            value_kind="string",
            index_field="item_code",
        ),
        Workload(
            "item_numeric_range",
            ITEM_COLLECTION,
            "item_id",
            "range",
            """SELECT item_id FROM srotara_scm.item_member
               WHERE assortment_rank BETWEEN %s AND %s
               ORDER BY item_id LIMIT 100""",
            item_range,
            lambda _operation: QUERY_LIMIT,
            value_kind="int64",
            index_field="assortment_rank",
        ),
    ]


def field_value(kind: str, value: Any) -> srotara_pb2.FieldValue:
    if kind == "string":
        return srotara_pb2.FieldValue(string_value=str(value))
    if kind == "int64":
        return srotara_pb2.FieldValue(int64_value=int(value))
    if kind == "date":
        encoded = value.isoformat() if isinstance(value, date) else str(value)
        return srotara_pb2.FieldValue(date_value=encoded)
    raise ValueError(f"unknown field-value kind: {kind}")


def srotara_execute(
    workload: Workload,
    operation: int,
    documents: srotara_pb2_grpc.DocumentServiceStub,
    queries: srotara_pb2_grpc.QueryServiceStub,
) -> list[Any]:
    parameters = workload.parameters(operation)
    if workload.kind == "key":
        key = (
            srotara_pb2.PrimaryKey(string_value=str(parameters[0]))
            if workload.value_kind == "string"
            else srotara_pb2.PrimaryKey(int64_value=int(parameters[0]))
        )
        response = documents.GetDocument(
            srotara_pb2.GetDocumentRequest(
                collection=workload.collection,
                key=key,
                fields=[workload.key_field],
            ),
            timeout=30,
        )
        encoded = [response.document_json]
    else:
        if workload.kind == "equality":
            expression = srotara_pb2.QueryExpression(
                equals=srotara_pb2.EqualityPredicate(
                    field=workload.index_field,
                    value=field_value(workload.value_kind, parameters[0]),
                )
            )
        else:
            expression = srotara_pb2.QueryExpression(
                range=srotara_pb2.RangePredicate(
                    field=workload.index_field,
                    lower=srotara_pb2.QueryBound(
                        value=field_value(workload.value_kind, parameters[0]),
                        inclusive=True,
                    ),
                    upper=srotara_pb2.QueryBound(
                        value=field_value(workload.value_kind, parameters[1]),
                        inclusive=True,
                    ),
                )
            )
        response = queries.ExecuteQuery(
            srotara_pb2.ExecuteQueryRequest(
                collection=workload.collection,
                expression=expression,
                fields=[workload.key_field],
                limit=QUERY_LIMIT,
            ),
            timeout=30,
        )
        encoded = response.documents
    return [json.loads(document)[workload.key_field] for document in encoded]


def postgres_execute(
    workload: Workload,
    operation: int,
    cursor: psycopg.Cursor[Any],
) -> list[Any]:
    cursor.execute(workload.sql, workload.parameters(operation))
    return [row[0] for row in cursor.fetchall()]


def run_parallel(
    backend: str,
    workload: Workload,
    operations: int,
    workers: int,
    endpoint: str,
    postgres_dsn: str,
) -> tuple[list[float], float]:
    def worker(worker_id: int, count: int, offset: int) -> list[float]:
        latencies: list[float] = []
        if backend == "postgresql":
            with psycopg.connect(
                postgres_dsn,
                autocommit=True,
                prepare_threshold=0,
            ) as connection:
                cursor = connection.cursor()
                for index in range(offset, offset + count):
                    started = time.perf_counter_ns()
                    rows = postgres_execute(workload, index, cursor)
                    latencies.append((time.perf_counter_ns() - started) / 1_000)
                    if len(rows) != workload.expected(index):
                        raise AssertionError(
                            f"{backend} {workload.name} returned {len(rows)} rows"
                        )
        else:
            with grpc.insecure_channel(endpoint) as channel:
                documents = srotara_pb2_grpc.DocumentServiceStub(channel)
                queries = srotara_pb2_grpc.QueryServiceStub(channel)
                for index in range(offset, offset + count):
                    started = time.perf_counter_ns()
                    rows = srotara_execute(workload, index, documents, queries)
                    latencies.append((time.perf_counter_ns() - started) / 1_000)
                    if len(rows) != workload.expected(index):
                        raise AssertionError(
                            f"{backend} {workload.name} returned {len(rows)} rows"
                        )
        return latencies

    base = operations // workers
    remainder = operations % workers
    offsets: list[int] = []
    current = 0
    for worker_id in range(workers):
        offsets.append(current)
        current += base + int(worker_id < remainder)
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                worker,
                worker_id,
                base + int(worker_id < remainder),
                offsets[worker_id],
            )
            for worker_id in range(workers)
        ]
        latencies = [latency for future in futures for latency in future.result()]
    return latencies, max(time.perf_counter() - started, 1e-9)


def correctness_gate(
    dsn: str,
    endpoint: str,
    workload_set: list[Workload],
) -> dict[str, Any]:
    checked: dict[str, Any] = {}
    with psycopg.connect(dsn, autocommit=True, prepare_threshold=0) as connection:
        cursor = connection.cursor()
        with grpc.insecure_channel(endpoint) as channel:
            documents = srotara_pb2_grpc.DocumentServiceStub(channel)
            queries = srotara_pb2_grpc.QueryServiceStub(channel)
            for workload in workload_set:
                for operation in range(16):
                    postgres_rows = postgres_execute(workload, operation, cursor)
                    srotara_rows = srotara_execute(
                        workload, operation, documents, queries
                    )
                    if sorted(postgres_rows) != sorted(srotara_rows):
                        raise AssertionError(
                            f"correctness mismatch for {workload.name} operation "
                            f"{operation}: PostgreSQL={postgres_rows[:5]} "
                            f"Srotara={srotara_rows[:5]}"
                        )
                checked[workload.name] = {"samples": 16, "matched": True}
    return checked


def postgres_plans(
    dsn: str,
    workload_set: list[Workload],
) -> dict[str, Any]:
    plans: dict[str, Any] = {}
    with psycopg.connect(dsn, autocommit=True) as connection:
        cursor = connection.cursor()
        for workload in workload_set:
            cursor.execute(
                "EXPLAIN (FORMAT JSON) " + workload.sql,
                workload.parameters(0),
            )
            plans[workload.name] = cursor.fetchone()[0]
    return plans


def screen_item_ids(screen: int, items: int) -> list[int]:
    first = deterministic_item(screen, items)
    return [((first - 1 + index) % items) + 1 for index in range(SCREEN_QUERIES)]


def postgres_screen_sequential(
    cursor: psycopg.Cursor[Any], item_ids: list[int]
) -> list[int]:
    rows: list[int] = []
    for item_id in item_ids:
        cursor.execute(
            """SELECT item_id FROM srotara_scm.item_member
               WHERE item_code = %s ORDER BY item_id LIMIT 1""",
            (f"ITEM-{item_id:010}",),
        )
        rows.append(cursor.fetchone()[0])
    return sorted(rows)


def postgres_screen_set_based(
    cursor: psycopg.Cursor[Any], item_ids: list[int]
) -> list[int]:
    item_codes = [f"ITEM-{item_id:010}" for item_id in item_ids]
    cursor.execute(
        """SELECT item_id FROM srotara_scm.item_member
           WHERE item_code = ANY(%s) ORDER BY item_id""",
        (item_codes,),
    )
    return [row[0] for row in cursor.fetchall()]


def srotara_screen(
    queries: srotara_pb2_grpc.QueryServiceStub,
    screen: int,
    item_ids: list[int],
) -> list[int]:
    request = srotara_pb2.ExecuteQueryBatchRequest(
        batch_id=f"screen-{screen}",
        max_parallelism=4,
        queries=[
            srotara_pb2.QueryBatchItem(
                query_id=f"q-{index}",
                deduplication_key=f"screen-{screen}-{index}",
                timeout_ms=30_000,
                query=srotara_pb2.ExecuteQueryRequest(
                    collection=ITEM_COLLECTION,
                    expression=srotara_pb2.QueryExpression(
                        equals=srotara_pb2.EqualityPredicate(
                            field="item_code",
                            value=srotara_pb2.FieldValue(
                                string_value=f"ITEM-{item_id:010}"
                            ),
                        )
                    ),
                    fields=["item_id"],
                    limit=1,
                ),
            )
            for index, item_id in enumerate(item_ids)
        ],
    )
    completed: set[str] = set()
    rows: list[int] = []
    for response in queries.ExecuteQueryBatch(request, timeout=60):
        if response.HasField("error"):
            raise RuntimeError(response.error.reason)
        rows.extend(json.loads(document)["item_id"] for document in response.response.documents)
        if response.completed:
            completed.add(response.query_id)
    if len(completed) != SCREEN_QUERIES or len(rows) != SCREEN_QUERIES:
        raise AssertionError(
            f"Srotara screen completed={len(completed)} rows={len(rows)}"
        )
    return sorted(rows)


def screen_benchmark(
    args: argparse.Namespace,
    endpoint: str,
) -> dict[str, Any]:
    screens = min(200, max(20, args.operations // 20))
    # Execute every exact screen once before measurement so all measured screens are warm.
    warmups = screens
    with psycopg.connect(
        args.postgres_dsn,
        autocommit=True,
        prepare_threshold=0,
    ) as connection, grpc.insecure_channel(endpoint) as channel:
        cursor = connection.cursor()
        queries = srotara_pb2_grpc.QueryServiceStub(channel)
        expected = screen_item_ids(0, args.items)
        sequential = postgres_screen_sequential(cursor, expected)
        set_based = postgres_screen_set_based(cursor, expected)
        srotara = srotara_screen(queries, 0, expected)
        oracle = sorted(expected)
        if sequential != oracle or set_based != oracle or srotara != oracle:
            raise AssertionError("planning-screen correctness mismatch")

        operations = {
            "postgresql_sequential_256": lambda screen: postgres_screen_sequential(
                cursor, screen_item_ids(screen, args.items)
            ),
            "postgresql_set_based_256": lambda screen: postgres_screen_set_based(
                cursor, screen_item_ids(screen, args.items)
            ),
            "srotara_correlated_256": lambda screen: srotara_screen(
                queries, screen, screen_item_ids(screen, args.items)
            ),
        }
        results: dict[str, Any] = {}
        for name, operation in operations.items():
            for screen in range(warmups):
                operation(screen)
            latencies: list[float] = []
            started = time.perf_counter()
            for screen in range(screens):
                began = time.perf_counter_ns()
                operation(screen)
                latencies.append((time.perf_counter_ns() - began) / 1_000)
            results[name] = measurement(
                latencies, max(time.perf_counter() - started, 1e-9)
            )
        return {
            "lookups_per_screen": SCREEN_QUERIES,
            "screens": screens,
            "warmup_screens": warmups,
            "correctness_matched": True,
            "results": results,
        }


def srotara_resources(server: SrotaraServer) -> dict[str, Any]:
    assert server.process is not None
    observed = psutil.Process(server.process.pid)
    memory_map_entry_rss = 0
    try:
        for mapping in observed.memory_maps(grouped=False):
            memory_map_entry_rss += int(getattr(mapping, "rss", 0))
    except (psutil.AccessDenied, NotImplementedError):
        pass
    data_dir = server.args.artifacts / "srotara-data"
    storage_file_bytes = sum(
        path.stat().st_size for path in data_dir.rglob("*") if path.is_file()
    )
    with grpc.insecure_channel(server.endpoint) as channel:
        collections = srotara_pb2_grpc.CollectionServiceStub(channel)
        storage = collections.GetStorageStatus(
            srotara_pb2.GetStorageStatusRequest(), timeout=30
        )
        statuses = {
            name: collections.GetCollectionStatus(
                srotara_pb2.GetCollectionStatusRequest(name=name), timeout=30
            )
            for name in (TIME_COLLECTION, ITEM_COLLECTION)
        }
    return {
        "pid": server.process.pid,
        "cpu_affinity": observed.cpu_affinity(),
        "tokio_worker_threads": 4,
        "process_memory_limit_bytes": 16 * GIB,
        "rss_bytes": observed.memory_info().rss,
        "peak_working_set_bytes": observed.memory_info().peak_wset,
        "private_bytes": observed.memory_info().private,
        "psutil_memory_map_entry_rss_sum_bytes": memory_map_entry_rss,
        "storage_file_bytes": storage_file_bytes,
        "storage_mapped_bytes": storage.mapped_bytes,
        "mapped_file_count": storage.mapped_file_count,
        "collections": {
            name: {
                "visible_sequence": status.visible_sequence,
                "durable_sequence": status.durable_sequence,
                "sealed_generations": status.sealed_generations,
                "compactions_completed": status.compactions_completed,
            }
            for name, status in statuses.items()
        },
    }


def postgres_resources(dsn: str) -> dict[str, Any]:
    with psycopg.connect(dsn, autocommit=True) as connection:
        relation_rows = connection.execute(
            """
            SELECT c.relname, pg_total_relation_size(c.oid)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'srotara_scm'
              AND c.relkind IN ('r', 'i')
            ORDER BY c.relname
            """
        ).fetchall()
        database_size = connection.execute(
            "SELECT pg_database_size(current_database())"
        ).fetchone()[0]
    processes = []
    for process in psutil.process_iter(["pid", "name", "memory_info"]):
        if (process.info.get("name") or "").lower() in (
            "postgres.exe",
            "postgres",
        ):
            processes.append(process)
    return {
        "database_size_bytes": database_size,
        "relations": {name: size for name, size in relation_rows},
        "postgres_processes": len(processes),
        "aggregate_postgres_rss_bytes": sum(
            process.info["memory_info"].rss for process in processes
        ),
    }


def benchmark(
    args: argparse.Namespace,
    server: SrotaraServer,
    ingestion: dict[str, Any] | None,
    compaction: dict[str, Any] | None,
    restart_milliseconds: float,
) -> dict[str, Any]:
    report_path = args.artifacts / "results.json"
    workload_set = workloads(args.items)
    report: dict[str, Any] = {
        "benchmark": "srotara-scm-postgresql-comparison-v1",
        "status": "running",
        "generated_at_epoch_seconds": int(time.time()),
        "dataset": {
            "version": DATASET_VERSION,
            "time_rows": len(weekly_rows()),
            "item_rows": args.items,
            "seed": SEED,
        },
        "system": {
            "platform": platform.platform(),
            "processor": platform.processor(),
            "logical_cpus": psutil.cpu_count(),
            "physical_cpus": psutil.cpu_count(logical=False),
            "physical_memory_bytes": psutil.virtual_memory().total,
        },
        "method": {
            "workers": args.workers,
            "operations_per_backend_per_workload": args.operations,
            "minimum_warmup_operations_per_backend_per_workload": (
                args.warmup_operations
            ),
            "actual_warmup_operations_per_backend_per_workload": max(
                args.warmup_operations, args.operations
            ),
            "every_measured_query_parameter_prewarmed": True,
            "query_limit": QUERY_LIMIT,
            "postgresql_transport": "native protocol over TCP loopback",
            "srotara_transport": "plaintext gRPC over TCP loopback",
            "persistent_connections": True,
            "postgresql_prepare_threshold": 0,
            "warm_mappings": True,
            "cold_page_cache_run": False,
        },
        "srotara_restart_milliseconds": restart_milliseconds,
        "ingestion": ingestion,
        "compaction": compaction,
        "correctness": {},
        "postgresql_plans": {},
        "workloads": {},
    }
    atomic_json(report_path, report)
    report["correctness"] = correctness_gate(
        args.postgres_dsn, server.endpoint, workload_set
    )
    report["postgresql_plans"] = postgres_plans(
        args.postgres_dsn, workload_set
    )
    report["resources_before"] = {
        "srotara": srotara_resources(server),
        "postgresql": postgres_resources(args.postgres_dsn),
    }
    atomic_json(report_path, report)

    for workload in workload_set:
        workload_result: dict[str, Any] = {}
        # Alternate the first backend to avoid giving one system every first-run effect.
        order = (
            ("postgresql", "srotara")
            if len(report["workloads"]) % 2 == 0
            else ("srotara", "postgresql")
        )
        for backend in order:
            warmup_operations = max(args.warmup_operations, args.operations)
            run_parallel(
                backend,
                workload,
                warmup_operations,
                args.workers,
                server.endpoint,
                args.postgres_dsn,
            )
            latencies, seconds = run_parallel(
                backend,
                workload,
                args.operations,
                args.workers,
                server.endpoint,
                args.postgres_dsn,
            )
            workload_result[backend] = measurement(latencies, seconds)
            print(
                f"{workload.name} {backend}: "
                f"p99={workload_result[backend]['latency_microseconds']['p99']:,}us "
                f"throughput={workload_result[backend]['operations_per_second']:,.0f}/s",
                flush=True,
            )
        postgres_p99 = workload_result["postgresql"]["latency_microseconds"]["p99"]
        srotara_p99 = workload_result["srotara"]["latency_microseconds"]["p99"]
        workload_result["postgresql_p99_over_srotara_p99"] = (
            postgres_p99 / max(srotara_p99, 1)
        )
        report["workloads"][workload.name] = workload_result
        atomic_json(report_path, report)

    report["planning_screen"] = screen_benchmark(args, server.endpoint)
    report["resources_after"] = {
        "srotara": srotara_resources(server),
        "postgresql": postgres_resources(args.postgres_dsn),
    }
    report["status"] = "complete"
    atomic_json(report_path, report)
    return report


def safe_reset_srotara(args: argparse.Namespace) -> None:
    data_dir = (args.artifacts / "srotara-data").resolve()
    artifacts = args.artifacts.resolve()
    if data_dir.parent != artifacts or data_dir.name != "srotara-data":
        raise RuntimeError(f"refusing to reset unexpected path: {data_dir}")
    if data_dir.exists():
        shutil.rmtree(data_dir)
    (args.artifacts / "ingest-state.json").unlink(missing_ok=True)


def native_benchmark(
    args: argparse.Namespace,
    server: SrotaraServer,
) -> dict[str, Any]:
    executable = ROOT / "target" / "release" / (
        "scm-native-compare.exe" if os.name == "nt" else "scm-native-compare"
    )
    if not executable.exists():
        raise RuntimeError(
            f"native comparison executable is missing: {executable}; "
            "build it with cargo build --release -p srotara-benchmarks "
            "--bin scm-native-compare"
        )
    output = args.artifacts / "native-results.json"
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        commit = "workspace"
    environment = os.environ.copy()
    environment["SROTARA_SCM_POSTGRES_DSN"] = args.postgres_dsn
    resources_before = {
        "srotara": srotara_resources(server),
        "postgresql": postgres_resources(args.postgres_dsn),
    }
    subprocess.run(
        [
            str(executable),
            "--srotara-endpoint",
            f"http://{server.endpoint}",
            "--backend",
            "both",
            "--records",
            str(args.items),
            "--workers",
            str(args.workers),
            "--duration-seconds",
            str(args.native_duration_seconds),
            "--warmup-seconds",
            str(args.native_warmup_seconds),
            "--repetitions",
            str(args.native_repetitions),
            "--batch-size",
            str(SCREEN_QUERIES),
            "--server-commit",
            commit,
            "--resource-profile",
            (
                "windows-srotara-4cpu-16gb-postgresql-host-default"
                if os.name == "nt"
                else "linux-srotara-4cpu-16gb-postgresql-host-default"
            ),
            "--output",
            str(output),
        ],
        cwd=ROOT,
        env=environment,
        check=True,
    )
    resources_after = {
        "srotara": srotara_resources(server),
        "postgresql": postgres_resources(args.postgres_dsn),
    }
    return {
        "result": str(output.resolve()),
        "resources_before": resources_before,
        "resources_after": resources_after,
    }


def main() -> int:
    args = arguments()
    validate_arguments(args)
    args.artifacts = args.artifacts.resolve()
    args.server = args.server.resolve()
    args.artifacts.mkdir(parents=True, exist_ok=True)

    summary: dict[str, Any] = {}
    if args.command in ("setup-postgres", "native", "all"):
        print("Preparing PostgreSQL datasets and indexes...", flush=True)
        summary["postgresql_setup"] = setup_postgres(args)
        atomic_json(args.artifacts / "run-summary.json", summary)
    if args.command == "setup-postgres":
        return 0

    if args.reset:
        safe_reset_srotara(args)
    server = SrotaraServer(args)
    try:
        server.start()
        ingestion: dict[str, Any] | None = None
        compaction: dict[str, Any] | None = None
        if args.command in ("ingest-srotara", "native", "all"):
            print("Loading Srotara collections...", flush=True)
            ingestion = ingest_srotara(args, server.endpoint)
            wait_durable(server.endpoint)
            print("Compacting Srotara generations...", flush=True)
            compaction = compact_srotara(server.endpoint)
            wait_durable(server.endpoint)
            summary["srotara_ingestion"] = ingestion
            summary["srotara_compaction"] = compaction
            atomic_json(args.artifacts / "run-summary.json", summary)
        if args.command == "ingest-srotara":
            return 0

        server.stop()
        restart_started = time.monotonic()
        server.start()
        restart_milliseconds = (time.monotonic() - restart_started) * 1_000
        if args.command == "native":
            print("Running native PostgreSQL/Srotara comparison...", flush=True)
            native = native_benchmark(args, server)
            summary["native_result"] = native["result"]
            summary["native_resources_before"] = native["resources_before"]
            summary["native_resources_after"] = native["resources_after"]
            summary["status"] = "complete"
            atomic_json(args.artifacts / "run-summary.json", summary)
            return 0
        print("Running correctness gate and latency workloads...", flush=True)
        result = benchmark(
            args,
            server,
            ingestion,
            compaction,
            restart_milliseconds,
        )
        summary["result"] = str((args.artifacts / "results.json").resolve())
        summary["status"] = result["status"]
        atomic_json(args.artifacts / "run-summary.json", summary)
        return 0
    finally:
        server.stop()


if __name__ == "__main__":
    raise SystemExit(main())
