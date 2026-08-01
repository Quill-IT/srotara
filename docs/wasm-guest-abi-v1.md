# Srotara WebAssembly guest ABI V1

## Contract

A V1 module exports exactly one 32-bit linear memory named `memory` and one function:

```text
srotara_predicate_v1(frame_offset: i32, frame_length: i32) -> i32
```

The host currently writes the frame at offset zero. Guests must use the supplied offset rather than
assuming that value. Return `0` for false and `1` for true. Any other return value fails the query.
Imports and WASI are rejected at registration. Additional callable, memory, table, or mutable-global
exports are rejected. The inert immutable `i32` Rust linker markers `__data_end` and `__heap_base`
are the only allowlisted metadata exports.

All integers are little-endian. Every offset and length is checked before the guest runs. The frame
is deterministic and contains only fields declared by the immutable function version plus the
arguments declared by that version.

## Frame header

| Offset | Size | Meaning |
|---:|---:|---|
| 0 | 8 | Magic `SRTRABI1` |
| 8 | 2 | ABI major, `1` |
| 10 | 2 | ABI minor, `0` |
| 12 | 4 | Exact frame length |
| 16 | 4 | Document-field count |
| 20 | 4 | Query-argument count |
| 24 | 4 | Entry-table offset, `32` in V1 |
| 28 | 4 | Value-region offset |

The entry table contains all document fields in ascending collection schema-field-ID order,
followed by arguments in registration order.

## Entry

Each entry is 16 bytes:

| Offset | Size | Meaning |
|---:|---:|---|
| 0 | 4 | Collection schema field ID, or one-based argument ordinal |
| 4 | 1 | Value type |
| 5 | 1 | Cardinality: `1` scalar, `2` array |
| 6 | 2 | Flags: bit 0 is whole-value null; all other bits are reserved |
| 8 | 4 | Absolute frame offset of the value, or zero for null |
| 12 | 4 | Encoded value length, or zero for null |

Non-null values occupy the value region contiguously in entry order. Offsets may not overlap, skip
bytes, point into the entry table, or leave trailing bytes. IDs must be strictly ascending within
the field section and within the argument section.

## Types and scalar values

| Code | Type | Scalar encoding |
|---:|---|---|
| 1 | string | Exact UTF-8 bytes |
| 2 | int64 | Two's-complement `i64` |
| 3 | float64 | Canonical IEEE-754 binary64 bits; `-0` becomes `+0` and NaNs are canonical |
| 4 | decimal | Two's-complement unscaled `i128`; scale is immutable registration metadata |
| 5 | date | Signed `i32` days from `1970-01-01` |
| 6 | timestamp | Signed `i64` microseconds from the Unix epoch |
| 7 | boolean | One byte, exactly `0` or `1` |
| 8 | bytes | Exact uninterpreted bytes |

Null is represented by the entry flag, not a separate type. A nullable scalar and a nullable array
use the same flag. Array elements cannot be null in V1.

## Arrays

Every array starts with a `u32` element count. Empty arrays are therefore the four bytes encoding
zero and are distinct from null arrays.

Fixed-width arrays (`int64`, `float64`, `decimal`, `date`, `timestamp`, and `boolean`) append exactly
`count` scalar encodings after the count.

String and byte arrays append `count` pairs of `(u32 value_relative_offset, u32 length)` followed by
the element bytes. Each offset is relative to the beginning of the array value, the first offset is
`4 + count * 8`, and every later offset must equal the end of the prior element. String elements
must be valid UTF-8. Order and duplicates are preserved.

## Registration and execution

- A function is bound to one collection, semantic version, ABI version, exact SHA-256 module
  digest, declared field and argument schemas, signature metadata, and resource policy.
- Registration validates the collection fields, compiles the module off the async executor, and
  publishes module bytes and metadata as an immutable Storage Format V1 `Function` file.
- `(name, semantic_version)` can never be reused, even after deletion. Deletion appends an
  immutable tombstone, so restart cannot resurrect a deleted version. An already pinned in-flight
  query retains its mapped bytes and compiled module.
- The host supplies no linker functions. Filesystem, network, clock, randomness, environment,
  process access, storage access, and undeclared fields are therefore unavailable.
- Fuel, shared epoch interruption, wall time, linear memory, 512-KiB Wasm stack, input, four-byte
  output contract, candidate count, compiled-cache size, and instance concurrency are bounded.
  Trap details and host paths are not returned to clients.
- Custom predicates execute only after a positive indexed candidate anchor, visibility checks, and
  built-in residual evaluation. Projection and result limiting happen after the custom predicate.

## Guest-language guidance

C guests can use a freestanding `wasm32` build with no standard library, no entry point, explicit
memory export, and only `srotara_predicate_v1` exported. Rust guests use `#![no_std]`, `cdylib`, a
panic-abort profile, and export only the ABI function and memory. AssemblyScript guests must disable
runtime imports and capability-bearing extra exports. Regardless of language, registration is the
authoritative ABI validator; source-language claims do not bypass it.

Future batch/column predicates will use a new ABI major or a separately named export. Their addition
will not change this row-oriented V1 frame.
