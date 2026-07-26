# Installing Srotara

Srotara is distributed under the Server Side Public License 1.0. Phase 7 artifacts are experimental
public builds, not a durability source of truth.

## Supported artifacts

| Environment | Artifact | Support |
|---|---|---|
| Windows x64 | `x86_64-pc-windows-msvc.zip` | Tier 1 |
| Linux x64 GNU | `x86_64-unknown-linux-gnu.tar.gz` | Tier 1 |
| Linux x64 musl | `x86_64-unknown-linux-musl.tar.gz` | Tier 1 |
| OCI Linux x64 | `ghcr.io/quill-it/srotara` `linux/amd64` | Tier 1 |
| OCI Linux ARM64 | same multi-platform tag, `linux/arm64` | Tier 1 |
| Other Rust targets | build from source | best effort |

Every native archive contains the server, example configuration, license, notices, SBOM, and a
SHA-256 checksum. Release CI extracts each archive, starts the contained binary, loads/query data,
restarts it, and verifies the same data through the generated driver.

## Verify before running

1. Download an archive and its `.sha256` file from the matching GitHub release.
2. Run `sha256sum --check FILE.sha256` on Linux or compare
   `Get-FileHash -Algorithm SHA256 FILE` on Windows.
3. With GitHub CLI, run:

   `gh attestation verify FILE --repo Quill-IT/srotara`

4. For OCI, pin the published `sha256:` digest rather than a mutable tag and verify its GitHub
   attestation.

## Native install

Extract the archive into an application-owned directory. Copy
`config/srotara.production.example.yaml`, replace all certificate paths and credential digests, and
start:

`srotara-server --config /etc/srotara/server.yaml`

The process must own its data directory exclusively. On Unix, production starts with owner-only
directory permissions and refuses startup if it cannot enforce them.

## OCI install

The image runs as UID/GID `65532`, writes only `/var/lib/srotara`, and supports a read-only root
filesystem. Mount:

- a read-only configuration file;
- TLS private keys and trust roots from a secret volume;
- a writable persistent volume at `/var/lib/srotara`.

Expose the data listener only to applications. Route the administration listener through a separate
operator network or sidecar. Do not mount the container runtime socket or grant privileged,
host-PID, host-IPC, or extra Linux capabilities.
