# The Delightql Query Language

# Documentation

See delightql.org



# Building

Requirements: **rustup** ([rustup.rs](https://rustup.rs); it reads
`rust-toolchain.toml` and installs the pinned Rust on first use), **make**,
and **uv** ([docs.astral.sh/uv](https://docs.astral.sh/uv/)) — build.rs
bundles the embedded documentation databases from `assets/`, and the
bundler runs under uv (it declares its own python dependencies). Then:

`make`

leaves the binary at `target/debug/dql`. The parser is generated from
`grammar/` at build time, not checked in, so the first `make` also installs
the pinned tree-sitter CLI into `.tools/` (one compile, a few minutes); a
`tree-sitter` already on your PATH is neither used nor touched. After that
first `make`, `cargo build --bin dql` works directly too.

`make cabi` builds the engine as a C library
(`target/release/libdelightql_cabi.so`, `.dylib` on macOS), the one the Node
and Python bindings load. `make wasm` builds the browser package into
`target/wasm/release/`: the engine module, the grammar as its own module for
web-tree-sitter, and `build-identity.json`, the facts a host checks the
package against. It needs python3, and installs its pinned wasm-pack and
zig (whose clang compiles the C for wasm32) into `.tools/`. The optimized
package takes a few minutes, most of them in
wasm-opt; `WASM_PROFILE=dev` builds the unoptimized one. `make build-all`
builds all three.

`make dist` cross-builds release tarballs into `target/dist/` with the
optimized profile (fat LTO, stripped): three Linux builds from any host,
plus two macOS builds (Apple silicon, Intel) on a Mac, and the browser
package once for all of them (skipped, and said so, without a wasm32 clang).
It also builds the C library for Linux (glibc and musl), Windows and, on a
Mac, macOS, each on both architectures, and around each one a Python wheel
and an npm package for that platform, plus the main `delightql` npm package
that installs only the one its platform needs. The files land in
`target/dist/`, one folder per destination (`binaries/`, `npm/`, `pypi/`,
`browser/`), each with its own `SHA256SUMS`. On first use it
installs its pinned zig and cargo-zigbuild into `.tools/` (about 350 MB) and
adds the Rust targets it needs; a zig already on your PATH is not used.

# License

Apache 2.0.   See LICENSE

