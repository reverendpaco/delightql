# hosts/cli/

The `dql` command for package managers, as `make dist` packs it around each
platform's built `dql` (`make dist-cli`):

- **PyPI:** one `delightql-cli` wheel per platform (`wheel.py`). The binary
  is the wheel's script, so `pip install delightql-cli` puts `dql` on PATH;
  there is nothing to import.
- **npm:** one `@delightql/cli-<platform>` package per platform holding the
  binary (`pack.mjs platform`), and `delightql-cli` (`pack.mjs main`), whose
  `dql` command (`dql.js`) runs whichever of them npm installed, passing
  arguments, the terminal, signals and the exit status through.

Both carry the DuckDB adapter, `dql-fatboy-duckdb`, beside `dql` (the
wheel's second script; the platform package's second `bin/` file): dql looks
for an adapter next to its own executable first, so a `.duckdb` database
works from either install with nothing else fetched or configured; the
statement's dialect is the connection's, so nothing is stated.

Linux packs the static musl builds, which run on glibc and musl alike, so one
package covers each architecture and its wheel carries both the manylinux and
musllinux tags; macOS adds its two on a Mac. `package-readme.md` is the README
both registries show. The library, `delightql`, is `hosts/python` and
`hosts/node`.
