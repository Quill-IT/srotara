# Srotara Storage Format V1

- Status: frozen for V1 implementation
- Byte order: little-endian
- Format version: `1.0`
- Alignment: 8 bytes unless a table below states otherwise
- Common checksum: CRC32C
Referenced-file digest: SHA-256

This specification is normative. Rust types, compiler layout, pointer width, host byte order,
locale, and filesystem path syntax are not part of the format.

## 1. Compatibility

- Unknown major versions fail with `FORMAT_VERSION_UNSUPPORTED`.
- A reader accepts minor versions from zero through its implemented minor version.
- Any unknown bit in `required_flags` fails closed.
- Optional features must be described by a file-kind block flag and may be skipped only when that
  file-kind specification explicitly says they are optional.
- Reserved bytes must be zero when written and must be zero when read.
- Persisted `usize`, raw pointers, native enums/structs, file descriptors, mapped addresses, and
  node-local paths are forbidden.
- File-kind numbers and enum values are never reused.

## 2. Common file header

Every V1 file starts with exactly 64 bytes.

| Offset | Size | Encoding | Field |
|---:|---:|---|---|
| 0 | 8 | bytes | Magic `53 52 54 52 56 31 0d 0a` (`SRTRV1\r\n`) |
| 8 | 2 | `u16` | File kind |
| 10 | 2 | `u16` | Format major, `1` |
| 12 | 2 | `u16` | Format minor, `0` |
| 14 | 2 | `u16` | Common header length, `64` |
| 16 | 16 | bytes | Collection UUID bytes; all zero for the server catalog |
| 32 | 4 | `u32` | Partition ID; `0` in single-server V1 |
| 36 | 4 | `u32` | Schema version; `0` for server-global files |
| 40 | 8 | `u64` | Creation sequence or generation |
| 48 | 8 | `u64` | Exact file length |
| 56 | 4 | `u32` | Required feature flags; V1 requires `0` |
| 60 | 4 | `u32` | CRC32C of bytes `[0, 60)` |

The file length must equal the mapping length before any file-kind bytes are exposed.

### 2.1 File-kind registry

| Value | Kind | Phase first written |
|---:|---|---:|
| 1 | Catalog | 1 |
| 2 | Manifest | 1 |
| 3 | Record segment | 2 |
| 4 | Primary-key index | 2 |
| 5 | Document-ID table | 2 |
| 6 | Secondary dictionary | 3 |
| 7 | Equality postings | 3 |
| 8 | Range run | 4 |
| 9 | Visibility/null/tombstone/expiration | 2–4 |
| 10 | Recovery log | 2 |
| 11 | Mutable delta | 2 |
| 12 | WebAssembly function | 8 |

## 3. Generic block

File-kind sections are CRC-bounded blocks. The first Phase 1 block begins at offset 64.

| Relative offset | Size | Encoding | Field |
|---:|---:|---|---|
| 0 | 2 | `u16` | Block kind |
| 2 | 2 | `u16` | Block flags |
| 4 | 8 | `u64` | Payload length |
| 12 | 4 | `u32` | CRC32C of payload bytes |
| 16 | variable | bytes | Payload |
| next | 0–7 | zero | Padding to 8-byte boundary |

Every offset and length is checked before slicing. Padding is not included in the CRC and must be
zero. V1 has no separate whole-file footer: the file ends after the aligned final block, and the
authoritative manifest stores the SHA-256 of the exact complete file.

## 4. Catalog file

- Filename: `catalog/catalog-g%020u.srt`
- Common kind: `1`
- Common collection ID/schema version: zero
- Common creation sequence: catalog generation
First block kind: `1`

Only the highest filename generation is authoritative. Temporary files begin with `.` and include
`.tmp-<uuid>`; recovery ignores them. A published highest catalog that fails validation fails the
server catalog boundary closed.

### 4.1 Catalog payload header

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Magic `SRTRCAT1` |
| 8 | 8 | Catalog generation |
| 16 | 4 | Descriptor count |
| 20 | 4 | Retained operation-receipt count |
| 24 | 8 | Directory offset, currently `72` |
| 32 | 8 | Descriptor-record area offset |
| 40 | 8 | Descriptor-record area length |
| 48 | 8 | Operation-receipt area offset |
| 56 | 8 | Operation-receipt area length |
| 64 | 8 | Reserved zero |

The directory immediately follows the 72-byte payload header. Descriptor records follow the
directory, and operation receipts follow descriptor records.

### 4.2 Catalog directory entry

There is one 16-byte entry per descriptor. Entries are strictly sorted by ASCII-lowercased
collection name. Case-colliding names are forbidden.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Descriptor offset relative to catalog payload |
| 8 | 4 | Descriptor length |
| 12 | 4 | CRC32C of descriptor bytes |

The mapped directory enables bounded binary search without decoding all descriptors.

### 4.3 Collection descriptor fixed header

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Descriptor encoding version, `1` |
| 2 | 2 | Flags, `0` |
| 4 | 4 | Total descriptor length |
| 8 | 16 | Collection UUID bytes |
| 24 | 8 | Configuration version |
| 32 | 8 | Active manifest generation |
| 40 | 32 | SHA-256 of active manifest file |
| 72 | 32 | Canonical schema SHA-256 |
| 104 | 4 | Schema version |
| 108 | 2 | Collection-name byte length |
| 110 | 2 | Create-idempotency-key byte length |
| 112 | 8 | Default TTL seconds; `u64::MAX` means absent |
| 120 | 8 | Maximum TTL seconds; `u64::MAX` means absent |
| 128 | 1 | Document override: `1 DENY`, `2 SHORTEN_ONLY`, `3 ANY` |
| 129 | 5 | Reserved zero |
| 134 | 2 | Field count |
| 136 | variable | Collection name, idempotency key, then field records |

### 4.4 Normalized field record

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Field ID |
| 2 | 2 | Name byte length |
| 4 | 1 | Value type |
| 5 | 1 | Cardinality: `1 SCALAR`, `2 ARRAY` |
| 6 | 1 | Bit 0 key; bit 1 nullable; other bits zero |
| 7 | 1 | Index type; zero means unindexed |
| 8 | 2 | Decimal precision; zero means absent |
| 10 | 2 | Decimal scale; zero means absent |
| 12 | variable | UTF-8 field name |

Fields are sorted by binary UTF-8 name and IDs are the zero-based sorted positions.

### 4.5 Mutation operation receipt

The catalog retains the newest 4,096 update/delete receipts. This is the documented retry window
for control-plane mutations. Receipt publication and its corresponding descriptor change occur in
the same immutable catalog generation, so retries after response loss or restart cannot repeat the
mutation. Reuse of a key with a different request digest fails with `IDEMPOTENCY_CONFLICT`.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Receipt encoding version, `1` |
| 2 | 2 | Flags, `0` |
| 4 | 1 | Kind: `1 UPDATE_EXPIRATION`, `2 DELETE` |
| 5 | 1 | State: `1 COMPLETED`, `2 PENDING_RECLAMATION` |
| 6 | 2 | Reserved zero |
| 8 | 4 | Total receipt length |
| 12 | 2 | Idempotency-key byte length |
| 14 | 2 | Operation-ID byte length |
| 16 | 2 | Collection-name byte length |
| 18 | 2 | Safe-message byte length |
| 20 | 2 | Deleted collection's original create-idempotency-key length; zero otherwise |
| 22 | 2 | Reserved zero |
| 24 | 16 | Collection UUID |
| 40 | 32 | SHA-256 of canonical mutation parameters |
| 72 | variable | Key, operation ID, collection name, message, and prior create-key UTF-8 bytes |

## 5. Canonical schema fingerprint

Fingerprint input is independent of YAML/Protobuf ordering:

1. Bytes `SRTRSCH1`.
2. Schema version as `u32`.
3. Field count as `u32`.
4. Each normalized field in field-ID order:
   - field ID `u16`;
   - name length `u16`;
   - UTF-8 name;
   - value type `u8`;
   - cardinality `u8`;
   - key/nullability flags `u8`;
   - index type or zero `u8`;
   - precision `u16` or zero;
   - scale `u16` or zero.
5. SHA-256 over the complete encoding.

### 5.1 Value and index registries

| Value | Logical type |
|---:|---|
| 1 | STRING |
| 2 | INT64 |
| 3 | FLOAT64 |
| 4 | DECIMAL |
| 5 | DATE |
| 6 | TIMESTAMP |
| 7 | BOOLEAN |
| 8 | BYTES |

| Value | Index type |
|---:|---|
| 0 | None |
| 1 | STRING |
| 2 | NUMERIC |
| 3 | DATE |
| 4 | TIMESTAMP |

## 6. Collection manifest

- Directory: `collections/<32-lowercase-hex-collection-uuid>/`
- Filename: `manifest-g%020u.srt`
- Common kind: `2`
- Common collection/schema/generation: descriptor values
First block kind: `2`

The catalog descriptor identifies the exact generation and SHA-256. Directory enumeration never
selects a different active manifest.

### 6.1 Manifest payload

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Magic `SRTRMAN1` |
| 8 | 8 | Manifest generation |
| 16 | 8 | Collection configuration version |
| 24 | 8 | Visible sequence; zero in Phase 1 |
| 32 | 8 | Durable sequence; zero in Phase 1 |
| 40 | 32 | Canonical schema fingerprint |
| 72 | 8 | Default TTL seconds or `u64::MAX` |
| 80 | 8 | Maximum TTL seconds or `u64::MAX` |
| 88 | 1 | Document override |
| 89 | 7 | Reserved zero |
| 96 | 4 | Referenced-file count; zero in Phase 1 |
| 100 | 4 | Reserved zero |
| 104 | variable | Referenced-file entries |

### 6.2 Referenced-file entry

Starting in Phase 2 each active file uses an 80-byte entry:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 16 | Stable file UUID |
| 16 | 2 | File kind |
| 18 | 2 | File role |
| 20 | 4 | Schema version |
| 24 | 8 | Creation sequence |
| 32 | 8 | File byte length |
| 40 | 32 | SHA-256 |
| 72 | 4 | Filename byte length |
| 76 | 4 | Required flags |
| 80 | variable | UTF-8 basename; `/`, `\`, `..`, drive and absolute syntax forbidden |

Only basenames generated by the engine are accepted. Paths are joined beneath the UUID-derived
collection directory after validation.

## 7. Record segment

Common kind: `3`; first block kind: `3`.

### 7.1 Segment payload header

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Magic `SRTRREC1` |
| 8 | 8 | Minimum document ID |
| 16 | 8 | Maximum document ID |
| 24 | 8 | Minimum commit sequence |
| 32 | 8 | Maximum commit sequence |
| 40 | 8 | Record directory offset |
| 48 | 8 | Record count |
| 56 | 8 | Record-data offset |

The record directory contains `(record_offset u64, record_length u32, CRC32C u32)` entries.

### 7.2 Canonical record header

Each record is 8-byte aligned.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 4 | Total length |
| 4 | 2 | Encoding version, `1` |
| 6 | 2 | Flags: tombstone/has-expiration |
| 8 | 8 | Document ID |
| 16 | 8 | Document version |
| 24 | 8 | Commit sequence |
| 32 | 4 | Schema version |
| 36 | 4 | Field count |
| 40 | 8 | Absolute expiration UTC microseconds; `i64::MAX` means none |
| 48 | 4 | Null-bitmap offset |
| 52 | 4 | Null-bitmap length |
| 56 | 4 | Field-directory offset |
| 60 | 4 | Field-directory length |
| 64 | 4 | Fixed-width offset |
| 68 | 4 | Fixed-width length |
| 72 | 4 | Variable-width offset |
| 76 | 4 | Variable-width length |
| 80 | 4 | CRC32C of bytes after this checksum through total length |
| 84 | 4 | Reserved zero |

Field directory entries are 16 bytes: field ID `u16`, value type `u8`, cardinality `u8`, flags
`u16`, reserved `u16`, value offset `u32`, value length `u32`. Arrays encode element count `u32`
followed by an offset/length table and canonical scalar bytes. Order and duplicates are retained;
nested arrays and null elements have no encoding.

## 8. Primary-key index

Common kind: `4`; first block kind: `4`; 64 KiB checksum blocks.

### 8.1 Frozen hash/probing contract

- Algorithm: seeded XXH3-64, stable xxHash 0.8 output.
- Seed: first eight bytes of `SHA-256(collection_uuid_bytes || "primary-v1")`, interpreted as
  little-endian `u64`.
- Strategy: linear open addressing.
- Maximum published load: 70%.
- Construction probe bound: 64. Exceeding it grows and rebuilds the table.
- Lookup probe bound: the smaller of 64 and slot count; an empty slot terminates.
- Every hash match performs full canonical key-byte verification.
- Slot size: 32 bytes.

### 8.2 Primary header and slots

The 72-byte primary payload header stores algorithm `1`, probing `1`, slot bytes `32`, maximum
load basis points `7000`, maximum probes `64`, six reserved zero bytes, seed `u64`, slot count
`u64`, entry count `u64`, slot offset/length `u64`, and key-byte offset/length `u64`.

Each 32-byte slot:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | XXH3-64 fingerprint; zero with empty flag means empty |
| 8 | 8 | Stable document ID |
| 16 | 8 | Key-byte relative offset |
| 24 | 4 | Key-byte length |
| 28 | 2 | Probe distance |
| 30 | 2 | Flags: occupied/tombstone |

## 9. Document-ID table

Common kind/block kind: `5`. The payload header declares base document ID, entry count, entry
offset and length. Each 32-byte dense entry stores record file UUID ordinal `u32`, flags `u32`,
record offset `u64`, record length `u32`, schema version `u32`, document version `u64`. Missing or
tombstoned IDs use flags and never guess a record reference.

## 10. Secondary dictionary

Common kind/block kind: `6`. The 64-byte payload header contains magic `SRTRDCT1`, term count,
term-directory offset/length, and value-section offset/length. Terms are sorted by
`(field_id u16, value_type u8, null_flag u8, canonical_value_bytes)`.

Each 48-byte term entry stores the value-relative offset/length, posting representation, absolute
posting-payload offset/length, cardinality, and minimum document ID. Full canonical bytes are
compared after binary search; fingerprints are never sufficient for equality.

## 11. Equality postings

Common kind/block kind: `7`. The 32-byte payload header contains magic `SRTRPST1`, term count, data
offset, and data length. Dictionary entries address aligned postings directly.

Representation `1` is up to four literal little-endian `u64` IDs. Representation `2` is a first
literal ID followed by unsigned delta varints. Representation `3` is the portable Srotara
high-48/low-16 Roaring-style layout whose sorted container directory selects low-16 array or
8,192-byte bitmap containers. Representation `4` is a base-relative dense bitmap. Repeated values
in one document produce one posting. Empty generations publish valid empty dictionary/posting
pairs.

## 12. Range run

Common kind/block kind: `8`. Entries sort by `(field_id, value_type, sortable_key, document_id)`.
Readers continue to accept the original 32-byte `SRTRRNG1` payload header containing entry count,
entry-section relative offset, and entry-section byte length. New publication writes a 64-byte
`SRTRRNG2` payload header:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | Magic `SRTRRNG2` |
| 8 | 8 | Entry count |
| 16 | 8 | Entry-section relative offset, currently 64 |
| 24 | 8 | Entry-section byte length |
| 32 | 8 | Value-block count |
| 40 | 8 | Value-block-directory relative offset |
| 48 | 8 | Value-block-directory byte length |
| 56 | 8 | Posting-section relative offset |

Every entry remains 40 bytes:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Field ID |
| 2 | 1 | Record value-type tag |
| 3 | 1 | Sortable-key length, `1..16` |
| 4 | 16 | Sortable key followed by zero padding |
| 20 | 4 | Reserved zero |
| 24 | 8 | Document ID |
| 32 | 4 | CRC32C over bytes `[0,32)` |
| 36 | 4 | Reserved zero |

`INT64` and timestamps use sign-bit-flipped big-endian `u64`; dates use sign-bit-flipped
big-endian `u32`; scaled decimals use sign-bit-flipped big-endian `u128`. FLOAT64 normalizes
`-0` to `0`; positive encodings flip the sign bit and negative encodings invert all bits.
Infinities are permitted and indexed NaN is rejected.

`SRTRRNG2` divides each `(field_id, value_type)` run into consecutive blocks of at most 512 range
entries without splitting or reordering the canonical entry section. Its directory contains one
fixed 48-byte record per block:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 2 | Field ID |
| 2 | 1 | Record value-type tag |
| 3 | 1 | Posting encoding: `0` absolute `u64`, `1` base plus `u32` deltas |
| 4 | 4 | Range-entry count, `1..512` |
| 8 | 8 | First range-entry ordinal |
| 16 | 4 | Sorted unique posting count |
| 20 | 4 | Reserved zero |
| 24 | 8 | Posting relative offset |
| 32 | 8 | Posting byte length |
| 40 | 4 | CRC32C over the complete posting bytes |
| 44 | 4 | CRC32C over directory bytes `[0,44)` |

Encoding `0` stores `posting_count` sorted little-endian `u64` document IDs. Encoding `1` stores
the first document ID as a little-endian `u64`, followed by `posting_count - 1` little-endian
`u32` deltas from that base; it is selected only when the block span fits `u32`. Blocks cover the
entry section exactly, directory and posting offsets are contiguous, and every posting must equal
the sorted unique document IDs in its entry block. Open validates coverage, identity, ordering,
lengths, reserved bytes, and both checksums before publication to readers.

A query still binary-seeks its exact value bounds in the canonical sorted entries. Fully covered
value blocks are merged through direct document-ID seeks over mapped postings. At most two partial
boundary blocks are decoded into a bounded cursor buffer. The physical posting offset is local
derived metadata and is never a logical or distributed identity.

The active range delta uses common kind `11`, a 64-byte header at absolute offset 64 with magic
`SRTRRDL1`, entry count, entry capacity, CRC32C over bytes `[0,24)`, and reserved zeros. Fixed
40-byte entries begin at absolute offset 128. They use the immutable layout except byte 36 is an
operation (`1 ADD`, `2 REMOVE`) and bytes `[37,40)` remain zero. It is append-only, preallocated,
and bounded. Lookup applies markers in append order, then current-primary and full-predicate
validation rejects stale versions. Phase 6 compaction omits removed/stale entries from new runs.

## 13. Visibility, null, tombstone, and expiration

Common kind/block kind: `9`. The payload header declares role:

1. null bitmap;
2. tombstone bitmap;
3. version/visible-sequence table;
4. effective-expiration table;
5. expiration-cleanup state.

Bitmap words are little-endian `u64`; tables use fixed-width entries declared in the header.

## 14. Recovery log

Common kind: `10`; default preallocated generation size 256 MiB. Mutable files use the common
header directly and do not use the immutable generic-block wrapper.

The 64-byte log header at absolute offset 64 contains magic `SRTRWAL1`, generation `u64`,
valid-end hint `u64`, last-sequence hint `u64`, CRC32C over the first 32 header bytes, and
28 reserved zero bytes. Recovery does not trust the hints: it scans complete frames from absolute
offset 128.

Each aligned frame has the following exact layout:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 4 | Total aligned frame length; written last as the publication word |
| 4 | 2 | Frame version, `1` |
| 6 | 2 | Operation: `1 PUT`, `2 DELETE` |
| 8 | 8 | Commit sequence |
| 16 | 16 | Collection UUID |
| 32 | 8 | Document ID |
| 40 | 8 | Document version |
| 48 | 4 | Canonical-key length |
| 52 | 4 | Canonical-record length |
| 56 | 4 | CRC32C over bytes `[4,56)` |
| 60 | 4 | Reserved zero |
| 64 | variable | Key bytes followed immediately by canonical record bytes |
| final 4 | 4 | CRC32C over bytes `[4, final 4)` including zero alignment padding |

A zero publication word terminates the valid prefix. A torn final frame is ignored. Unknown
operations or interior corruption fail the collection closed.

## 15. Mutable delta

Common kind: `11`; default preallocated generation size 256 MiB. The Phase 2 primary delta starts
with a 128-byte delta header at absolute offset 64: magic `SRTRPDL1`, hash seed, slot count, entry
count, key tail, next document ID, last sequence, CRC32C over bytes `[0,56)`, and 68 reserved zero
bytes.

The slot array follows at absolute offset 192. Each slot is 96 bytes:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | XXH3 fingerprint |
| 8 | 8 | Document ID |
| 16 | 8 | Absolute key offset |
| 24 | 4 | Key length |
| 28 | 4 | Occupied/tombstone flags |
| 32 | 8 | Record/recovery generation |
| 40 | 8 | Record offset |
| 48 | 4 | Record length |
| 52 | 4 | Schema version |
| 56 | 8 | Document version |
| 64 | 8 | Commit sequence |
| 72 | 8 | Effective expiration UTC microseconds or `i64::MAX` |
| 80 | 2 | Probe distance |
| 82 | 2 | Reserved zero |
| 84 | 4 | CRC32C over bytes `[0,84)` |
| 88 | 8 | Reserved zero |

Canonical keys occupy the remaining mapped region and are verified byte-for-byte. The delta is
single-writer and bounded by the 70% load factor, 64-probe limit, and mapped key region.

Phase 3 adds two rebuildable mutable-delta roles, each with the same common file kind:

- `SRTREDL1` is an exact-term open-addressed table. Its 64-byte slots store term fingerprint,
  canonical-value offset/length, field/type/null identity, posting pointer, cardinality upper bound,
  probe distance, and CRC32C. Full value bytes are verified. Flag bit 2 selects the posting
  representation. When clear, the pointer addresses a newest-first chain of 24-byte
  `(document_id, next_offset, CRC32C)` nodes. When set, it addresses the base-relative mapped bitmap
  described below. The table is bounded by a 70% load factor, 64 probes, and mapping capacity.
- `SRTRDDL1` is a document-ID open-addressed table. Its 80-byte slots store document ID, current
  recovery generation/offset/length, schema and document versions, commit sequence, expiration,
  tombstone flag, probe distance, and CRC32C. It provides direct validation of mutable posting
  candidates without a record-generation scan. Its 128-byte header stores slot count, entry count,
  append-arena tail, ordered-document-bitmap offset, CRC32C over bytes `[0,40)`, and reserved
  zeros. A zero bitmap offset is valid only when the entry count is zero.

Both roles are derived from the authoritative recovery generation on restart and are safe to
discard. Replacement/delete history can leave stale posting nodes; newest document lookup and full
predicate validation prevent those nodes from affecting results.

### 15.1 Mutable equality dense bitmap

A chain posting may promote only at a power-of-two posting count of at least 4,096 and only when
its deduplicated document IDs occupy at least 12.5% of their span. Promotion writes a new bitmap
block to the append arena and then publishes its pointer and flag through the checksummed term slot.
Old chain nodes and superseded bitmap blocks are ignored and reclaimed when the active generation
is sealed; they are never overwritten or exposed as durable identities.

The 32-byte bitmap header is:

| Relative offset | Size | Meaning |
|---:|---:|---|
| 0 | 8 | Magic `SRTMBM1\0` |
| 8 | 8 | 64-aligned base document ID |
| 16 | 8 | Power-of-two bitmap capacity in bits, at least 4,096 |
| 24 | 4 | CRC32C over bytes `[0,24)` |
| 28 | 4 | Reserved zero |

The header is followed by `ceil(capacity_bits / 64)` fixed 16-byte words:

| Relative word offset | Size | Meaning |
|---:|---:|---|
| 0 | 8 | Little-endian bitmap bits |
| 8 | 4 | CRC32C over the eight bitmap bytes |
| 12 | 4 | Reserved zero |

Bit `document_id - base_document_id` represents a candidate. A document ID outside the current
span triggers a geometrically sized copy-on-write bitmap block; the slot pointer is updated only
after the complete new block has been written. Ordinary updates validate and replace one
checksummed word. The slot cardinality remains an upper bound on posting additions and can exceed
the number of set bits because replacement history may repeat a document ID.

The delta is derived, not authoritative: recovery rebuilds it from checksummed record/recovery
frames. A corrupt header, word, offset, or reserved field fails closed during a live query. A crash
during promotion or growth cannot make an incomplete block reachable through an acknowledged
authoritative record after recovery rebuild.

### 15.2 Mutable ordered-document bitmap

`SRTRDDL1` appends one base-relative dense bitmap with the same 32-byte header and fixed 16-byte
checksummed-word layout as section 15.1, except its magic is `SRTDBM1\0`. Every occupied document
slot has its document-ID bit set, including a current tombstone. The bitmap is therefore a safe
ordered universe superset; normal current-record visibility, expiration, tombstone, and complete
predicate validation remain authoritative.

The first insert appends a minimum 4,096-bit block. An ID outside its span writes a geometrically
sized copy-on-write block and publishes the new pointer through the delta header after the block is
complete. Replacements do not add a bit or change cardinality. A bounded runtime cache may retain
one already validated word value to avoid rereading it on sequential inserts, but every update is
written immediately to the checksummed mapped word and live queries read the mapping.

The bitmap and table are recreated by recovery replay rather than reopened as authoritative state.
An interrupted bitmap update cannot lose an acknowledged record; replay reconstructs it from the
recovery log. Live header/word corruption and runtime/header metadata disagreement fail closed.

## 16. Storage maintenance manifest

- Filename: `storage-manifest-g%020u.srt`
- File kind: `Manifest`
- Block kind: `1`
- Payload magic: `SRTSMF1\0`

This per-collection document-storage manifest is separate from the catalog-owned collection schema
manifest in Section 6. The latest filename generation is authoritative; a corrupt latest file fails
closed rather than falling back.

### 16.1 Payload header

| Offset | Size | Meaning |
|---|---:|---|
| 0 | 8 | Magic |
| 8 | 8 | Storage-manifest generation |
| 16 | 8 | Active recovery generation |
| 24 | 4 | Sealed generation count |
| 28 | 4 | Reserved zero |

The header is followed by exactly `count` fixed 80-byte entries:

| Relative offset | Size | Meaning |
|---|---:|---|
| 0 | 8 | Immutable generation |
| 8 | 4 | Flags: bit 0 equality bundle, bit 1 range bundle |
| 12 | 4 | Reserved zero |
| 16 | 32 | SHA-256 core-bundle digest |
| 48 | 32 | SHA-256 secondary-bundle digest |

Entries are strictly generation-ascending. The core digest domain is
`srotara-generation-core-bundle-v1`, followed by generation and the label, file length, and full
mapped-file SHA-256 for `records`, `primary`, and `documents`. The secondary digest uses domain
`srotara-generation-secondary-bundle-v1` and the corresponding fields for the declared
`dictionary`, `postings`, and `range` files.

## 17. WebAssembly function

Common kind/block kind: `12`. The payload header stores semantic version lengths, ABI version,
resource-policy version, input-field count, argument-schema length, module length, and SHA-256.
Variable sections store normalized name/version, declared field IDs, argument schema, policy, and
exact module bytes. Phase 8 validates imports/exports and digest before registration.

## 18. Publication and recovery protocol

For a new or updated empty collection:

1. Validate and normalize the entire request/configuration in memory.
2. Build the complete manifest bytes.
3. Write a restrictive same-directory `.tmp-<uuid>` file with `create_new`.
4. Complete the write and `sync_data`.
5. Rename to a never-reused manifest generation and sync the directory where supported.
6. Build the complete next catalog generation referencing manifest length and SHA-256.
7. Repeat the temporary-write, flush, rename, and directory-sync sequence for the catalog.
8. Map and revalidate the published catalog and every referenced active manifest.
9. Replace the process read view, then acknowledge.

Failure before catalog rename leaves the old catalog authoritative. A new manifest is an ignored
orphan. Failure after catalog rename yields the complete new generation on a process-crash test.
Power-loss durability depends on filesystem guarantees; the control plane uses flushes even though
future data writes default to `CACHE_ASYNC`.

Catalog mutations are serialized, but readers pin the prior immutable catalog mapping while file
construction, flush, and validation proceed. The short final read-view swap never exposes a partial
generation and keeps ordinary get/list latency independent of control-plane flush duration.

Deletion first publishes a catalog generation without the collection. File reclamation follows and
may remain pending without making the deleted collection visible. The persisted operation receipt
retains the UUID needed to retry reclamation after restart; polling the operation or retrying the
same delete key attempts cleanup again and publishes `COMPLETED` when it succeeds.

## 19. Mmap ownership and validation

- Published mappings are read-only and own the file handle.
- Published files are never truncated or modified.
- The storage crate contains the only unsafe mapping operation and documents its invariants.
- Callers receive a validated header, checked blocks, or checked immutable slices.
- Offset plus length always uses checked arithmetic.
- Header validation precedes file-kind parsing.
- Catalog descriptor CRC and schema SHA-256 are checked before exposure.
- Manifest file SHA-256, collection ID, schema version, generation, and policy must match the
  authoritative catalog descriptor.

## 20. Golden fixtures

`fixtures/storage-v1/` contains a deterministic mapped fixture and SHA-256 for every V1 file kind,
plus truncated and block-checksum failures. Native Windows x64 and Linux x64 CI read the same bytes.
The fixture collection UUID is `01234567-89ab-cdef-0123-456789abcdef`, creation sequence is `42`,
and the catalog uses the all-zero global identity.

## 21. Primary-layout benchmark decision

`benchmark-results/phase-1-primary-layout.json` records a release-mode 1,000,000-key fixed-seed
comparison. XXH3 materially exceeded FNV-1a and Rust `DefaultHasher` throughput on the qualification
host. At 90% load, linear probing showed substantially worse average and maximum probe length than
70%. The one-million-key run observed a 137-probe worst case even at 70%, confirming that load
factor alone is not a safe bound. V1 therefore freezes the stricter pair already required by the
core contract: 70% maximum load and a 64-probe construction/lookup bound. A build grows and
restarts as soon as either bound would be exceeded.

## 22. Phase 1 qualification evidence

The committed JSON reports are measurements from the Windows x64 development host, not portable
service-level guarantees:

- `phase-1-catalog-load.json`: 10,000 manifests published in 173,924 ms; mapped reopen in 331 ms;
  40 list pages; 10,000 mapped lookups at 8 µs p50, 9 µs p95, and 11 µs p99; one active mapped
  catalog file.
- `phase-1-catalog-real-server.json`: actual server bootstrap in 178,594 ms and process restart in
  1,031 ms; 8,000 Python-driver gRPC gets during 100 create/delete cycles at 638 µs p50, 1,518 µs
  p95, and 9,093 µs p99; 9,143 reads/s for the reader completion window; zero additional handles
  and 4 KiB RSS growth in the post-load steady probe.
- `phase-1-primary-layout.json`: one million deterministic keys across XXH3, FNV-1a, and Rust
  `DefaultHasher`, plus linear-probing observations at 70%, 80%, 85%, and 90% load.

Native Windows x64 and Linux x64 CI rerun a bounded version on every change. The scheduled Linux
x64 job runs the full 10,000-collection server workload and uploads its own environment-specific
report.

The benchmark is evidence for format selection, not a portable product throughput claim.
