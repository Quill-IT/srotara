# Platform support

**Version:** Phase 7
**Last reviewed:** July 25, 2026

| Environment | Target | Level | Phase 7 evidence |
|---|---|---|---|
| Windows x64 | `x86_64-pc-windows-msvc` | Tier 1 | Native build, lifecycle integration tests, package smoke test |
| Linux x64 GNU | `x86_64-unknown-linux-gnu` | Tier 1 | Native build, lifecycle integration tests, package smoke test |
| Linux x64 musl | `x86_64-unknown-linux-musl` | Tier 1 package | Native static binary, extracted package driver smoke/restart |
| Linux container x64 | `linux/amd64` | Tier 1 container | Native image build, non-root/read-only load/get/restart smoke |
| Linux container ARM64 | `linux/arm64` | Tier 1 container | Native ARM64 runner image build, non-root/read-only load/get/restart smoke |

Tier 1 native means the artifact runs the full real-server suite on that OS/ABI. Tier 1 package or
container means the exact distributed artifact runs a native generated-driver load/query/restart
gate; the full component suite is shared with its source commit. Tier 2 means an artifact is
suitable for evaluation but lacks one or more native qualification gates.

The support table must be reviewed at least once per minor release using download demand,
design-partner environments, cloud/Kubernetes architectures, Rust target status, and native
runner availability. No target is promoted using cross-compilation alone.
