"""Start a real Srotara server, execute the Rust lifecycle load client, and check RSS growth."""

from __future__ import annotations

import argparse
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
    parser.add_argument("--load-binary", type=Path, required=True)
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument("--duration-seconds", type=int, default=300)
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="srotara-load-") as temporary:
        root = Path(temporary)
        config = root / "server.yaml"
        ready_file = root / "ready.json"
        config.write_text(
            phase0_config(root / "data", ready_file, "load-node"), encoding="utf-8"
        )
        process = subprocess.Popen(
            [str(args.server), "--config", str(config)],
            stdin=subprocess.DEVNULL,
            stdout=(root / "server.stdout.log").open("wb"),
            stderr=(root / "server.stderr.log").open("wb"),
        )
        try:
            ready = wait_ready(process, ready_file, 20)
            endpoint = f"http://{ready['grpc_address']}"
            load = subprocess.Popen(
                [
                    str(args.load_binary),
                    "--endpoint",
                    endpoint,
                    "--clients",
                    str(args.clients),
                    "--duration-seconds",
                    str(args.duration_seconds),
                    "--output",
                    str(args.output),
                ]
            )
            server_process = psutil.Process(process.pid)
            rss_samples: list[int] = []
            handle_samples: list[int] = []
            while load.poll() is None:
                rss_samples.append(server_process.memory_info().rss)
                handle_samples.append(handle_count(server_process))
                time.sleep(0.5)
            if load.returncode != 0:
                raise RuntimeError(f"load client failed: {load.returncode}")

            result = json.loads(args.output.read_text(encoding="utf-8"))
            if result["errors"] != 0 or result["calls"] == 0:
                raise AssertionError(f"invalid load result: {result}")
            assert_flat_growth("RSS", rss_samples, 32 * 1024 * 1024)
            assert_flat_growth("handles", handle_samples, 64)

            channel = grpc.insecure_channel(ready["grpc_address"])
            client = srotara_pb2_grpc.LifecycleServiceStub(channel)
            client.Shutdown(
                srotara_pb2.ShutdownRequest(reason="lifecycle-load-complete"), timeout=5
            )
            channel.close()
            process.wait(timeout=10)
            if process.returncode != 0:
                raise RuntimeError(f"server exited with {process.returncode}")
            return 0
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def phase0_config(data_dir: Path, ready_file: Path, node_id: str) -> str:
    return "\n".join(
        [
            "config_version: 1",
            "mode: development",
            f"node_id: {node_id}",
            f"data_dir: {data_dir.as_posix()}",
            "grpc:",
            "  listen: 127.0.0.1:0",
            "  max_decoding_message_bytes: 65536",
            "  max_encoding_message_bytes: 4194304",
            "  max_concurrent_requests: 2048",
            "  request_timeout_ms: 30000",
            "  tls:",
            "    enabled: false",
            "shutdown_grace_ms: 5000",
            "log:",
            "  filter: warn",
            "  json: true",
            f"ready_file: {ready_file.as_posix()}",
            "",
        ]
    )


def wait_ready(
    process: subprocess.Popen[bytes], ready_file: Path, timeout_seconds: float
) -> dict[str, object]:
    deadline = time.monotonic() + timeout_seconds
    backoff = 0.005
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness: {process.returncode}")
        if ready_file.exists():
            return json.loads(ready_file.read_text(encoding="utf-8"))
        time.sleep(backoff)
        backoff = min(backoff * 2, 0.1)
    raise TimeoutError("server readiness deadline elapsed")


def handle_count(process: psutil.Process) -> int:
    if hasattr(process, "num_handles"):
        return int(process.num_handles())
    return int(process.num_fds())


def assert_flat_growth(name: str, samples: list[int], allowance: int) -> None:
    if len(samples) < 4:
        raise AssertionError(f"insufficient {name} samples")
    first_window = samples[: max(2, len(samples) // 4)]
    last_window = samples[-max(2, len(samples) // 4) :]
    growth = max(last_window) - max(first_window)
    if growth > allowance:
        raise AssertionError(f"{name} grew by {growth}, allowance is {allowance}")


if __name__ == "__main__":
    raise SystemExit(main())
