# Platform support

**Version:** Phase 0  
**Last reviewed:** July 25, 2026

| Environment | Target | Level | Phase 0 evidence |
|---|---|---|---|
| Windows x64 | `x86_64-pc-windows-msvc` | Tier 1 | Native build, lifecycle integration tests, package smoke test |
| Linux x64 GNU | `x86_64-unknown-linux-gnu` | Tier 1 | Native build, lifecycle integration tests, package smoke test |
| Linux x64 musl | `x86_64-unknown-linux-musl` | Tier 2 preview | Cross-build and packaged startup smoke; full mmap/recovery qualification is pending |
| Linux container x64 | `linux/amd64` | Tier 2 preview | Image build and startup health smoke |
| Linux container ARM64 | `linux/arm64` | Tier 2 preview | Cross-built image only; native integration qualification is pending |

Tier 1 means the artifact runs its real-server integration suite natively. Tier 2 means the
artifact is suitable for evaluation but lacks one or more native qualification gates.

The support table must be reviewed at least once per minor release using download demand,
design-partner environments, cloud/Kubernetes architectures, Rust target status, and native
runner availability. No target is promoted using cross-compilation alone.

