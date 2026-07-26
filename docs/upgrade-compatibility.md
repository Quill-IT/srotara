# Upgrade and compatibility

Storage Format V1 is the compatibility boundary for the Phase 7 experimental release.

## Supported path

1. Confirm the source system reports storage format `1`.
2. Stop writes and request a storage flush.
3. Shut down cleanly and retain a recoverable copy of the data directory. The authoritative source
   remains the system that populated the cache.
4. Verify the new package checksum and provenance.
5. Start the new binary against the copied V1 directory with the same collection definitions.
6. Check readiness and every collection status, then run representative key/equality/range/batch
   queries before returning traffic.

Release CI opens all maintained V1 golden fixtures on Windows and Linux and repeats package
load/query/restart tests. Unknown configuration fields and unsupported format versions fail closed.

## Rollback

Do not let two versions open the same directory. If an upgrade fails before publication, stop the
new process and restore the retained directory copy. If the cache can be rebuilt cheaply, discarding
and repopulating is safer than attempting an undocumented downgrade.

Phase 7 does not change persistent record, index, catalog, recovery-log, or manifest layouts.
Authentication configuration is server metadata and does not enter mmap files.
