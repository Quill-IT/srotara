"""Repeated real-process lifecycle test with parent handle and cleanup checks."""

from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys
import tempfile

import grpc
import psutil

GENERATED = Path(__file__).resolve().parent / "generated"
sys.path.insert(0, str(GENERATED))

from srotara.v1 import srotara_pb2, srotara_pb2_grpc  # noqa: E402
from run_load import handle_count, phase0_config, wait_ready  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--cycles", type=int, default=100)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not 1 <= args.cycles <= 10_000:
        raise ValueError("cycles must be between 1 and 10,000")
    parent = psutil.Process()
    handle_samples: list[int] = []

    for cycle in range(args.cycles):
        with tempfile.TemporaryDirectory(prefix=f"srotara-cycle-{cycle:04}-") as temporary:
            root = Path(temporary)
            ready_file = root / "ready.json"
            config = root / "server.yaml"
            config.write_text(
                phase0_config(root / "data", ready_file, f"soak-{cycle}"),
                encoding="utf-8",
            )
            process = subprocess.Popen(
                [str(args.server), "--config", str(config)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                ready = wait_ready(process, ready_file, 20)
                channel = grpc.insecure_channel(ready["grpc_address"])
                client = srotara_pb2_grpc.LifecycleServiceStub(channel)
                info = client.GetServerInfo(
                    srotara_pb2.GetServerInfoRequest(), timeout=5
                )
                if info.api_version != 1:
                    raise AssertionError(f"unexpected API version: {info.api_version}")
                client.Shutdown(
                    srotara_pb2.ShutdownRequest(reason="lifecycle-soak"), timeout=5
                )
                channel.close()
                process.wait(timeout=10)
                if process.returncode != 0:
                    raise RuntimeError(f"cycle {cycle} exited with {process.returncode}")
                if ready_file.exists():
                    raise AssertionError(f"cycle {cycle} retained ready file")
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
        handle_samples.append(handle_count(parent))

    warmup_window = handle_samples[: min(5, len(handle_samples))]
    steady_state_baseline = max(warmup_window)
    ending_handles = handle_samples[-1]
    if ending_handles > steady_state_baseline + 8:
        raise AssertionError(
            "parent handles grew after steady state: "
            f"baseline={steady_state_baseline}, ending={ending_handles}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
