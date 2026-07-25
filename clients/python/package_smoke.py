"""Generated Python-driver smoke test for an unpacked Srotara server package."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import grpc

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=float, default=20.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    with tempfile.TemporaryDirectory(prefix="srotara-python-smoke-") as temporary:
        root = Path(temporary)
        data_dir = root / "data"
        ready_file = root / "ready.json"
        config = root / "server.yaml"
        stdout_path = root / "server.stdout.log"
        stderr_path = root / "server.stderr.log"
        config.write_text(
            "\n".join(
                [
                    "config_version: 1",
                    "mode: development",
                    "node_id: python-package-smoke",
                    f"data_dir: {data_dir.as_posix()}",
                    "grpc:",
                    "  listen: 127.0.0.1:0",
                    "  max_decoding_message_bytes: 65536",
                    "  max_encoding_message_bytes: 4194304",
                    "  max_concurrent_requests: 128",
                    "  request_timeout_ms: 30000",
                    "  tls:",
                    "    enabled: false",
                    "shutdown_grace_ms: 5000",
                    "log:",
                    "  filter: info",
                    "  json: true",
                    f"ready_file: {ready_file.as_posix()}",
                    "",
                ]
            ),
            encoding="utf-8",
        )

        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                [str(args.server), "--config", str(config)],
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                creationflags=(
                    subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
                ),
            )
            try:
                ready = wait_ready(process, ready_file, args.timeout_seconds)
                channel = grpc.insecure_channel(ready["grpc_address"])
                grpc.channel_ready_future(channel).result(timeout=args.timeout_seconds)
                client = srotara_pb2_grpc.LifecycleServiceStub(channel)
                metadata = (("x-request-id", "python-package-smoke"),)

                info = client.GetServerInfo(
                    srotara_pb2.GetServerInfoRequest(),
                    metadata=metadata,
                    timeout=5,
                )
                assert info.api_version == 1
                assert info.storage_format_version == 0
                assert info.request_id == "python-package-smoke"

                live = client.Liveness(srotara_pb2.HealthRequest(), timeout=5)
                ready_response = client.Readiness(srotara_pb2.HealthRequest(), timeout=5)
                assert live.serving and ready_response.serving

                shutdown = client.Shutdown(
                    srotara_pb2.ShutdownRequest(reason="python-package-smoke"),
                    timeout=5,
                )
                assert shutdown.accepted
                channel.close()
                process.wait(timeout=args.timeout_seconds)
                assert process.returncode == 0
                assert not ready_file.exists()
                return 0
            except Exception:
                print(stdout_path.read_text(encoding="utf-8", errors="replace"))
                print(stderr_path.read_text(encoding="utf-8", errors="replace"), file=sys.stderr)
                raise
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)


def wait_ready(
    process: subprocess.Popen[bytes], ready_file: Path, timeout_seconds: float
) -> dict[str, object]:
    deadline = time.monotonic() + timeout_seconds
    backoff = 0.005
    while time.monotonic() < deadline:
        status = process.poll()
        if status is not None:
            raise RuntimeError(f"server exited before readiness: {status}")
        if ready_file.exists():
            return json.loads(ready_file.read_text(encoding="utf-8"))
        time.sleep(backoff)
        backoff = min(backoff * 2, 0.1)
    raise TimeoutError("server readiness deadline elapsed")


if __name__ == "__main__":
    raise SystemExit(main())
