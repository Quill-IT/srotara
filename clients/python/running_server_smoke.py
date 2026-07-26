#!/usr/bin/env python3
"""Driver-level smoke test for an already running Srotara server."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import grpc

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--expected-key", default="container-smoke")
    parser.add_argument("--shutdown", action="store_true")
    parser.add_argument("--timeout-seconds", type=float, default=30.0)
    return parser.parse_args()


def main() -> int:
    args = arguments()
    deadline = time.monotonic() + args.timeout_seconds
    channel = grpc.insecure_channel(args.endpoint)
    lifecycle = srotara_pb2_grpc.LifecycleServiceStub(channel)
    while True:
        try:
            ready = lifecycle.Readiness(
                srotara_pb2.HealthRequest(), timeout=1
            )
            if ready.serving:
                break
        except grpc.RpcError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)

    documents = srotara_pb2_grpc.DocumentServiceStub(channel)
    payload = json.dumps(
        {
            "id": args.expected_key,
            "category": "phase7",
            "score": 7,
        }
    ).encode("utf-8")
    documents.PutDocument(
        srotara_pb2.PutDocumentRequest(
            collection="smoke",
            document=srotara_pb2.DocumentInput(json=payload),
        ),
        timeout=10,
    )
    stored = documents.GetDocument(
        srotara_pb2.GetDocumentRequest(
            collection="smoke",
            key=srotara_pb2.PrimaryKey(string_value=args.expected_key),
        ),
        timeout=10,
    )
    if json.loads(stored.document_json)["id"] != args.expected_key:
        raise AssertionError("container smoke returned the wrong document")

    if args.shutdown:
        lifecycle.Shutdown(
            srotara_pb2.ShutdownRequest(reason="container-smoke-complete"),
            timeout=10,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
