#!/usr/bin/env python3
"""Phase 7 TLS, authentication, quota-isolation, and overhead load gate."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
import grpc

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--records", type=int, default=10_000)
    parser.add_argument("--reads", type=int, default=10_000)
    parser.add_argument("--principals", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--startup-timeout-seconds", type=float, default=90.0)
    parser.add_argument("--max-p99-overhead-percent", type=float, default=200.0)
    return parser.parse_args()


def percentile(values: list[float], quantile: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    return int(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * quantile))])


def create_pki(root: Path) -> dict[str, object]:
    now = datetime.now(timezone.utc)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Srotara Load CA")])
    ca = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(ca_key, hashes.SHA256())
    )

    def leaf(name: str, server: bool) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
        key = ec.generate_private_key(ec.SECP256R1())
        builder = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]))
            .issuer_name(ca.subject)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5))
            .not_valid_after(now + timedelta(days=1))
            .add_extension(
                x509.ExtendedKeyUsage(
                    [
                        ExtendedKeyUsageOID.SERVER_AUTH
                        if server
                        else ExtendedKeyUsageOID.CLIENT_AUTH
                    ]
                ),
                critical=False,
            )
        )
        if server:
            builder = builder.add_extension(
                x509.SubjectAlternativeName(
                    [
                        x509.DNSName("localhost"),
                        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    ]
                ),
                critical=False,
            )
        return key, builder.sign(ca_key, hashes.SHA256())

    server_key, server = leaf("localhost", True)
    client_key, client = leaf("phase7-load-client", False)
    ca_pem = ca.public_bytes(serialization.Encoding.PEM)
    server_pem = server.public_bytes(serialization.Encoding.PEM)
    client_pem = client.public_bytes(serialization.Encoding.PEM)
    server_key_pem = server_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    client_key_pem = client_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    paths = {
        "ca": root / "ca.pem",
        "server": root / "server.pem",
        "server_key": root / "server-key.pem",
        "client": root / "client.pem",
        "client_key": root / "client-key.pem",
    }
    paths["ca"].write_bytes(ca_pem)
    paths["server"].write_bytes(server_pem)
    paths["server_key"].write_bytes(server_key_pem)
    paths["client"].write_bytes(client_pem)
    paths["client_key"].write_bytes(client_key_pem)
    return {
        "paths": paths,
        "ca_pem": ca_pem,
        "client_pem": client_pem,
        "client_key_pem": client_key_pem,
        "client_digest": hashlib.sha256(
            client.public_bytes(serialization.Encoding.DER)
        ).hexdigest(),
    }


def collection() -> dict[str, object]:
    return {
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
                "index": {"type": "STRING"},
            },
            {
                "name": "score",
                "value_type": "INT64",
                "cardinality": "SCALAR",
                "key": False,
                "nullable": False,
                "index": {"type": "NUMERIC"},
            },
        ],
    }


def listener(secure: bool, pki: dict[str, object]) -> dict[str, object]:
    tls: dict[str, object] = {"enabled": False}
    if secure:
        paths = pki["paths"]
        tls = {
            "enabled": True,
            "certificate_path": paths["server"].as_posix(),
            "private_key_path": paths["server_key"].as_posix(),
            "client_ca_path": paths["ca"].as_posix(),
        }
    return {
        "listen": "127.0.0.1:0",
        "max_decoding_message_bytes": 8 * 1024 * 1024,
        "max_encoding_message_bytes": 8 * 1024 * 1024,
        "max_concurrent_requests": 2048,
        "request_timeout_ms": 300_000,
        "tls": tls,
    }


def wait_ready(process: subprocess.Popen[bytes], ready: Path, timeout: float) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness: {process.returncode}")
        if ready.exists():
            return json.loads(ready.read_text(encoding="utf-8"))
        time.sleep(0.025)
    raise TimeoutError("server readiness deadline elapsed")


def channel(
    endpoint: str, secure: bool, pki: dict[str, object]
) -> grpc.Channel:
    if not secure:
        return grpc.insecure_channel(endpoint)
    credentials = grpc.ssl_channel_credentials(
        root_certificates=pki["ca_pem"],
        private_key=pki["client_key_pem"],
        certificate_chain=pki["client_pem"],
    )
    return grpc.secure_channel(endpoint, credentials)


def metadata(token: str | None) -> tuple[tuple[str, str], ...]:
    return () if token is None else (("authorization", f"Bearer {token}"),)


def document(index: int) -> srotara_pb2.PutDocumentItem:
    return srotara_pb2.PutDocumentItem(
        item_id=f"item-{index}",
        collection="Documents",
        document=srotara_pb2.DocumentInput(
            json=json.dumps(
                {
                    "id": f"record-{index:012}",
                    "category": f"category-{index % 64:02}",
                    "score": index,
                },
                separators=(",", ":"),
            ).encode()
        ),
    )


def read_partition(
    endpoint: str,
    secure: bool,
    pki: dict[str, object],
    token: str | None,
    records: int,
    count: int,
    worker: int,
) -> list[float]:
    latencies: list[float] = []
    with channel(endpoint, secure, pki) as connection:
        documents = srotara_pb2_grpc.DocumentServiceStub(connection)
        for operation in range(count):
            index = (operation * 104_729 + worker * 7_919) % records
            started = time.perf_counter_ns()
            documents.GetDocument(
                srotara_pb2.GetDocumentRequest(
                    collection="Documents",
                    key=srotara_pb2.PrimaryKey(
                        string_value=f"record-{index:012}"
                    ),
                    fields=["id"],
                ),
                metadata=metadata(token),
                timeout=10,
            )
            latencies.append((time.perf_counter_ns() - started) / 1_000)
    return latencies


def run_profile(args: argparse.Namespace, secure: bool) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="srotara-phase7-load-") as temporary:
        root = Path(temporary)
        pki = create_pki(root)
        ready = root / "ready.json"
        tokens = [f"phase7-principal-{index}" for index in range(args.principals)]
        principals = [
            {
                "id": f"principal-{index}",
                "tenant": f"tenant-{index}",
                "role": "admin" if index == 0 else "reader",
                "bearer_token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                "requests_per_second": 100_000,
            }
            for index, token in enumerate(tokens)
        ]
        principals.append(
            {
                "id": "mtls-client",
                "tenant": "platform",
                "role": "admin",
                "client_certificate_sha256": pki["client_digest"],
                "requests_per_second": 100_000,
            }
        )
        config: dict[str, object] = {
            "config_version": 1,
            "mode": "production" if secure else "development",
            "node_id": f"phase7-{'secure' if secure else 'development'}",
            "data_dir": (root / "data").as_posix(),
            "grpc": listener(secure, pki),
            "security": {
                "authentication_required": secure,
                "reflection_enabled": False,
                "max_bulk_items": args.records + 1,
                "max_bulk_bytes": 512 * 1024 * 1024,
                "principals": principals if secure else [],
            },
            "storage": {
                "recovery_log_bytes": 256 * 1024 * 1024,
                "primary_delta_bytes": 256 * 1024 * 1024,
                "flush_interval_ms": 5_000,
                "minimum_free_disk_bytes": 0,
                "emergency_reserve_bytes": 0,
            },
            "shutdown_grace_ms": 30_000,
            "log": {"filter": "warn", "json": True},
            "ready_file": ready.as_posix(),
            "collections": [collection()],
        }
        if secure:
            config["admin_grpc"] = listener(True, pki)
        config_path = root / "server.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        with (
            (root / "stdout.log").open("wb") as stdout,
            (root / "stderr.log").open("wb") as stderr,
        ):
            process = subprocess.Popen(
                [str(args.server), "--config", str(config_path)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
            )
            try:
                state = wait_ready(process, ready, args.startup_timeout_seconds)
                endpoint = str(state["grpc_address"])
                admin_endpoint = str(state.get("admin_grpc_address") or endpoint)
                admin_token = tokens[0] if secure else None
                ingest_started = time.monotonic()
                errors = 0
                with channel(endpoint, secure, pki) as connection:
                    documents = srotara_pb2_grpc.DocumentServiceStub(connection)
                    for outcome in documents.PutDocuments(
                        (document(index) for index in range(args.records)),
                        metadata=metadata(admin_token),
                        timeout=300,
                    ):
                        errors += int(outcome.HasField("error"))
                ingest_seconds = max(time.monotonic() - ingest_started, 1e-9)

                reads_per_worker = max(1, args.reads // args.workers)
                read_started = time.monotonic()
                partitions: list[list[float]] = []
                with ThreadPoolExecutor(max_workers=args.workers) as pool:
                    futures = [
                        pool.submit(
                            read_partition,
                            endpoint,
                            secure,
                            pki,
                            tokens[worker % len(tokens)] if secure else None,
                            args.records,
                            reads_per_worker,
                            worker,
                        )
                        for worker in range(args.workers)
                    ]
                    partitions = [future.result() for future in futures]
                read_seconds = max(time.monotonic() - read_started, 1e-9)
                latencies = [value for partition in partitions for value in partition]

                with channel(endpoint, secure, pki) as connection:
                    queries = srotara_pb2_grpc.QueryServiceStub(connection)
                    expression = srotara_pb2.QueryExpression(
                        equals=srotara_pb2.EqualityPredicate(
                            field="category",
                            value=srotara_pb2.FieldValue(string_value="category-00"),
                        )
                    )
                    query = srotara_pb2.ExecuteQueryRequest(
                        collection="Documents",
                        expression=expression,
                        limit=100,
                    )
                    queries.ExecuteQuery(
                        query, metadata=metadata(admin_token), timeout=30
                    )
                    batch = srotara_pb2.ExecuteQueryBatchRequest(
                        batch_id="phase7-secure-batch",
                        max_parallelism=8,
                        queries=[
                            srotara_pb2.QueryBatchItem(
                                query_id=f"q-{index}",
                                query=query,
                                timeout_ms=30_000,
                                deduplication_key=f"phase7-dedup-{index}",
                            )
                            for index in range(8)
                        ],
                    )
                    completed = sum(
                        int(result.completed)
                        for result in queries.ExecuteQueryBatch(
                            batch, metadata=metadata(admin_token), timeout=30
                        )
                    )
                with channel(admin_endpoint, secure, pki) as connection:
                    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(connection)
                    lifecycle.Shutdown(
                        srotara_pb2.ShutdownRequest(
                            reason="phase7-security-load-complete"
                        ),
                        metadata=metadata(admin_token),
                        timeout=30,
                    )
                process.wait(timeout=60)
                if process.returncode != 0 or errors or completed != 8:
                    raise RuntimeError(
                        f"profile secure={secure} server={process.returncode} "
                        f"errors={errors} completed={completed}"
                    )
                per_worker_p99 = [percentile(values, 0.99) for values in partitions]
                return {
                    "secure": secure,
                    "records": args.records,
                    "reads": len(latencies),
                    "ingest_documents_per_second": args.records / ingest_seconds,
                    "read_operations_per_second": len(latencies) / read_seconds,
                    "read_latency_microseconds": {
                        "p50": percentile(latencies, 0.50),
                        "p95": percentile(latencies, 0.95),
                        "p99": percentile(latencies, 0.99),
                        "p999": percentile(latencies, 0.999),
                    },
                    "principal_worker_p99_microseconds": per_worker_p99,
                    "fairness_p99_ratio": (
                        max(per_worker_p99) / max(1, min(per_worker_p99))
                    ),
                    "query_batch_completed": completed,
                    "errors": errors,
                }
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


def main() -> int:
    args = arguments()
    if min(args.records, args.reads, args.principals, args.workers) < 1:
        raise ValueError("records, reads, principals, and workers must be positive")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    development = run_profile(args, False)
    production = run_profile(args, True)
    baseline_p99 = development["read_latency_microseconds"]["p99"]
    secure_p99 = production["read_latency_microseconds"]["p99"]
    overhead = ((secure_p99 / max(1, baseline_p99)) - 1.0) * 100.0
    report = {
        "benchmark": "srotara-phase7-production-security-v1",
        "generated_at_epoch_seconds": int(time.time()),
        "system": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "python": platform.python_version(),
        },
        "development": development,
        "production_tls_mtls_auth": production,
        "security_p99_overhead_percent": overhead,
        "review_threshold_percent": args.max_p99_overhead_percent,
        "review_passed": overhead <= args.max_p99_overhead_percent,
    }
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)
    if not report["review_passed"]:
        raise RuntimeError(
            f"security p99 overhead {overhead:.2f}% exceeds "
            f"{args.max_p99_overhead_percent:.2f}%"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
