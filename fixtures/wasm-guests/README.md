# Phase 8 guest-language conformance fixtures

These tiny freestanding guests implement the same ABI V1 `age >= 18` predicate in Rust and C.
Their checked-in Wasm binaries are deterministic test inputs, not release artifacts.

Rebuild the Rust fixture with the pinned repository Rust toolchain:

```bash
rustup target add wasm32-unknown-unknown
RUSTFLAGS="-C link-arg=--max-memory=2097152" \
  cargo build --manifest-path fixtures/wasm-guests/rust/Cargo.toml \
  --target wasm32-unknown-unknown --release
cp fixtures/wasm-guests/rust/target/wasm32-unknown-unknown/release/srotara_rust_guest_fixture.wasm \
  fixtures/wasm-guests/is_adult_rust.wasm
```

Rebuild the C fixture with Clang and LLD:

```bash
PATH="$(brew --prefix lld)/bin:$PATH" "$(brew --prefix llvm)/bin/clang" \
  --target=wasm32 -Oz -nostdlib fixtures/wasm-guests/c/is_adult.c \
  -Wl,--no-entry -Wl,--export-memory -Wl,--export=srotara_predicate_v1 \
  -Wl,--initial-memory=65536 -Wl,--max-memory=65536 \
  -o fixtures/wasm-guests/is_adult_c.wasm
```

Registration rejects either binary if the compiler introduces an import, capability-bearing export,
wrong memory shape, or incompatible function signature. Rust's immutable `i32` `__data_end` and
`__heap_base` linker markers are explicitly allowlisted and expose no host capability.
