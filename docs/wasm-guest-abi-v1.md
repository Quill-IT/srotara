# Srotara WebAssembly guest ABI V1

## Scope

ABI V1 defines deterministic row-oriented predicate input. A registered module exports:

```text
memory: linear memory
srotara_predicate_v1(input_offset: i32, input_length: i32) -> i32
```

The host validates that `input_offset + input_length` is within guest memory using checked
arithmetic. The function returns `0` or `1`. Imports are forbidden, including WASI. Additional
exports are rejected except for toolchain metadata explicitly allowlisted by registration policy.

## Input frame

All integers are unsigned little-endian unless the value type says otherwise. Every offset and
length is relative to the beginning of the frame.

| Offset | Size | Meaning |
|---:|---:|---|
| 0 | 8 | Magic `SRTRABI1` |
| 8 | 2 | ABI major, `1` |
| 10 | 2 | ABI minor, `0` |
| 12 | 4 | Exact frame length |
| 16 | 4 | Document-field entry count |
| 20 | 4 | Query-argument entry count |
| 24 | 4 | Entry-table offset |
| 28 | 4 | Value-region offset |

The 32-byte header is followed by document-field entries in ascending declared field-ID order and
then query arguments in schema order. Duplicate field IDs, unknown flags/types, non-canonical
ordering, overlap, unaligned offsets, invalid UTF-8, and trailing bytes fail closed.

Each 16-byte entry contains:

| Offset | Size | Meaning |
|---:|---:|---|
| 0 | 4 | Field ID; zero for positional query arguments |
| 4 | 2 | Positional argument index; zero for document fields |
| 6 | 1 | Value type |
| 7 | 1 | Flags; bit 0 means array, all other bits reserved |
| 8 | 4 | Value offset |
| 12 | 4 | Value length |

## Value types

| Code | Type | Payload |
|---:|---|---|
| 0 | null | empty |
| 1 | boolean | one byte, `0` or `1` |
| 2 | signed integer | two's-complement `i64` |
| 3 | floating point | IEEE-754 binary64 bits; NaNs use one canonical quiet-NaN encoding |
| 4 | decimal | `i128` unscaled value followed by `u32` scale |
| 5 | timestamp | signed Unix-epoch nanoseconds as `i64` |
| 6 | UTF-8 string | exact UTF-8 bytes |
| 7 | bytes | exact bytes |

An array payload begins with a `u32` element count and a `(count + 1)` table of `u32` offsets,
followed by element payloads. Offsets are monotonic and relative to the first element byte. Array
elements have the entry's scalar type and cannot be null in ABI V1. A null whole array uses type
`null` with the array flag; an empty array has count zero.

## Execution contract

- The host supplies only fields declared by the pinned function version and authorized for the
  caller. Missing nullable fields encode as null; missing required fields fail before invocation.
- Guest memory is fresh or completely overwritten before reuse. The input becomes invalid when the
  invocation returns or traps.
- The guest cannot retain host references or call storage. Results are deterministic for identical
  module bytes, ABI frame, and resource policy.
- Fuel exhaustion, epoch deadline, memory/table/stack limits, cancellation, traps, and invalid return
  values fail the query with stable safe errors. Guest trap text is not returned to clients.
- ABI V1 predicates produce no output buffer. Scoring and projection require separately versioned
  exports and result encodings before they can be enabled.
