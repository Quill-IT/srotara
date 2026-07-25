"""Create a deterministic release manifest for files in one directory."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    files = []
    for path in sorted(item for item in args.directory.rglob("*") if item.is_file()):
        if path.name == "release-manifest.json":
            continue
        files.append(
            {
                "path": path.relative_to(args.directory).as_posix(),
                "size_bytes": path.stat().st_size,
                "sha256": sha256(path),
            }
        )
    manifest = {
        "schema_version": 1,
        "version": args.version,
        "commit": args.commit,
        "rustc": subprocess.check_output(
            ["rustc", "--version"], text=True
        ).strip(),
        "license": "SSPL-1.0",
        "support_document": "docs/platform-support.md",
        "files": files,
    }
    output = args.directory / "release-manifest.json"
    output.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return 0


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


if __name__ == "__main__":
    raise SystemExit(main())

