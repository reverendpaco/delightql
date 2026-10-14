# hosts/duckdb/

The DuckDB adapter for the library, as `make dist` packs it around each
platform's built `dql-fatboy-duckdb` (`make dist-duckdb`), the same adapter
the dql command's packages carry beside `dql`:

- **PyPI:** one `delightql-duckdb` wheel per platform (`wheel.py`). The
  adapter sits inside the package (`delightql_duckdb/bin/`), and the one
  module, `delightql_duckdb` (`delightql_duckdb/__init__.py`), answers
  `adapter_dir()` for `delightql.Database(adapter_dir=...)`.
- **npm:** one `@delightql/duckdb-<platform>` package per platform holding
  the adapter (`pack.mjs platform`), and `delightql-duckdb` (`pack.mjs
  main`), whose `adapterDir()` (`index.js`) names whichever of them npm
  installed, each an optional dependency.

Neither package puts the adapter on PATH, and neither depends on the
library's package: the library takes the directory the adapter package
names, starts the adapter when a handle's database is a DuckDB file, and
ends it when the handle closes. The two packages install and upgrade on
their own; whether they can talk is the relay protocol's handshake to
settle when the adapter starts (`delightql_protocol::version_refusal`).
The byte-level check the dql command's packages have (the adapter's digest
burned into `dql` at release and reported by `dql version --json`) does
not exist here: the library and a separately published adapter have no
common build to anchor it.

Platforms are the dql command's: Linux x86_64 and aarch64 (the static musl
adapters, which serve glibc and musl alike, so each wheel carries both the
manylinux and musllinux tags), and macOS arm64 and x86_64, packed on a Mac.
Windows has the library's C ABI but no adapter build, so no adapter package.
`package-readme.md` is the README both registries show. The library is
`hosts/python` and `hosts/node`; the dql command's packages, which carry the
same adapter beside `dql`, are `hosts/cli`.

