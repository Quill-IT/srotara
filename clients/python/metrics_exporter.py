#!/usr/bin/env python3
"""Minimal Prometheus bridge for Srotara's authenticated administration API."""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys

import grpc

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--admin-endpoint", required=True)
    parser.add_argument("--listen", default="127.0.0.1:9464")
    parser.add_argument("--ca", type=Path)
    parser.add_argument("--client-certificate", type=Path)
    parser.add_argument("--client-key", type=Path)
    parser.add_argument("--token-file", type=Path)
    return parser.parse_args()


def escaped(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class Collector:
    def __init__(self, args: argparse.Namespace) -> None:
        self._endpoint = args.admin_endpoint
        self._metadata: tuple[tuple[str, str], ...] = ()
        if args.token_file:
            token = args.token_file.read_text(encoding="utf-8").strip()
            self._metadata = (("authorization", f"Bearer {token}"),)
        if args.ca:
            if not args.client_certificate or not args.client_key:
                raise ValueError("TLS requires --client-certificate and --client-key")
            credentials = grpc.ssl_channel_credentials(
                root_certificates=args.ca.read_bytes(),
                private_key=args.client_key.read_bytes(),
                certificate_chain=args.client_certificate.read_bytes(),
            )
            self._channel = grpc.secure_channel(self._endpoint, credentials)
        else:
            self._channel = grpc.insecure_channel(self._endpoint)

    def collect(self) -> str:
        collections = srotara_pb2_grpc.CollectionServiceStub(self._channel)
        storage = collections.GetStorageStatus(
            srotara_pb2.GetStorageStatusRequest(),
            metadata=self._metadata,
            timeout=10,
        )
        lines = [
            "# HELP srotara_query_batches_total Correlated query batches admitted.",
            "# TYPE srotara_query_batches_total counter",
            f"srotara_query_batches_total {storage.query_batches_total}",
            "# HELP srotara_batch_query_failures_total Correlated query items failed.",
            "# TYPE srotara_batch_query_failures_total counter",
            f"srotara_batch_query_failures_total {storage.batch_query_failures_total}",
            "# HELP srotara_batch_queries_in_flight Correlated query items currently running.",
            "# TYPE srotara_batch_queries_in_flight gauge",
            f"srotara_batch_queries_in_flight {storage.batch_queries_in_flight}",
            "# HELP srotara_mapped_bytes Active catalog mmap bytes.",
            "# TYPE srotara_mapped_bytes gauge",
            f"srotara_mapped_bytes {storage.mapped_bytes}",
        ]
        token = ""
        while True:
            page = collections.ListCollections(
                srotara_pb2.ListCollectionsRequest(
                    page_size=1000,
                    page_token=token,
                ),
                metadata=self._metadata,
                timeout=10,
            )
            for descriptor in page.collections:
                status = collections.GetCollectionStatus(
                    srotara_pb2.GetCollectionStatusRequest(name=descriptor.name),
                    metadata=self._metadata,
                    timeout=10,
                )
                labels = (
                    f'collection="{escaped(descriptor.name)}",'
                    f'collection_id="{escaped(descriptor.collection_id)}"'
                )
                lag = max(0, status.visible_sequence - status.durable_sequence)
                degraded = int(bool(status.degraded_reason))
                lines.extend(
                    [
                        f"srotara_visible_durable_lag{{{labels}}} {lag}",
                        f"srotara_collection_degraded{{{labels}}} {degraded}",
                        f"srotara_disk_pressure_read_only{{{labels}}} "
                        f"{int(status.disk_pressure_read_only)}",
                        f"srotara_secondary_quarantined{{{labels}}} "
                        f"{int(status.secondary_quarantined)}",
                        f"srotara_pending_reclamation{{{labels}}} "
                        f"{status.pending_reclamation}",
                        f"srotara_compactions_completed_total{{{labels}}} "
                        f"{status.compactions_completed}",
                        f"srotara_compaction_bytes_reclaimed_total{{{labels}}} "
                        f"{status.compaction_bytes_reclaimed}",
                    ]
                )
            token = page.next_page_token
            if not token:
                break
        return "\n".join(lines) + "\n"


def handler(collector: Collector) -> type[BaseHTTPRequestHandler]:
    class MetricsHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path != "/metrics":
                self.send_error(404)
                return
            try:
                body = collector.collect().encode("utf-8")
            except grpc.RpcError:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/openmetrics-text; version=1.0.0")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    return MetricsHandler


def main() -> int:
    args = arguments()
    host, separator, port = args.listen.rpartition(":")
    if not separator or not host:
        raise ValueError("--listen must be HOST:PORT")
    collector = Collector(args)
    server = ThreadingHTTPServer((host, int(port)), handler(collector))
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
