# The Delightql Query Language


>  Please read **https://learn.delightql.org** to learn about the language.
>  A [DelightQL discord community]( https://discord.gg/MfVzKaWQ9N) has been set up for new learners
>  and those looking for more info.

Delightql is a modern enhancement to SQL that layers reusability and higher-order
functionality onto more than half-century of engineering.

# A couple of examples

```dql
reports(boss)(*) :-
  employee(*), first_name=$.boss
  |> (employee_id,first_name as path,0 as depth)
reports(boss)(*) :-
  employee(*) as e, chain($.boss)(*) as c,
    e.reports_to = c.employee_id
  |> (e.employee_id,
      :"{path} > {e.first_name}" as path,
      depth + 1 as depth)
=====
// the lines above are the two clauses
//   to the CTE
// the lines below are the main query
reports("Michael")(*)
  |> #(path)
```
: Higher-order rule as a recursive CTE

```dql
invoice(*)
  |> +(strftime:("%Y",invoice_date) as year)
  |> %(year,billing_country
        ~>
      round:(sum:(total),2) as total)
  , billing_country
      in ("USA"; "Canada"; "France"; "Denmark"; "Finland")
  |> %(year ~> total of billing_country)
  |> #(year)
```
: Pivot syntax


# Features

## Standard SQL

Delightql's primary goal is to support **all of SQL**, whatever the vendor and dialect.
This is a tall order.

It is safe to say that Delightql supports *most* of all SQL.  Any missing
feature is because that feature is highly specialized, supported in only one or
two vendor dialects, or both. Example: **[MATCH
RECOGNIZE](https://modern-sql.com/feature/match_recognize )**. Nevertheless,
here is a table (not exhaustive) of supported features:

| SQL Feature                        |                                                                                   |
|------------------------------------|-----------------------------------------------------------------------------------|
| **Joins**                          | `ON`/`USING`, `NATURAL`, `CROSS`, `OUTER` (Left,Right,Full), Lateral, Self, Theta |
| **Set Operations**                 | UNION (ALL), INTERSECTS, EXCEPT                                                   |
| **GROUP BY**/**DISTINCT**          | Including syntax for DISTINCT ON and ARBITRARY                                    |
| **Scalar and Aggregate Functions** | Via transpilation pass-through or data-driven template                            |
| **Window Functions**               | As of what is supported in SQLite                                                 |
| **CTEs**                           | Regular and recursive                                                             |
| **DDL**                            | Including temporary tables and views                                              |
| **DML**                            | DELETE, UPDATE, INSERT                                                            |
| Predicate filtering                | including **IN**, **EXISTS**, **NOT EXISTS**                                      |
| Projection and embedding           |                                                                                   |

## New features

Delightql works by transpiling to pure SQL -- there is no memory manipulation of any
of the data you request.  This still allows us to do powerful things which most
people did not know were even possible.

Delightql's new features (above and beyond SQL) are born from the following impulse:

 - improve quality of life and ergonomics
 - promote reusability in libraries and data management
 - solve integration with tree-like JSON APIs
 - make functionality both simple to write and to read (no more implicit order of operations)
 - make learning easy (the binary includes a reference book)
 - fully introspectable (tables drive everything)
 - provide a safe theoretical framework for ETL scripting and querying within the same language

| Delightql Feature                  |
| -------                            |
| Tree-groups                        |
| Prolog-like unification            |
| Pivot                              |
| Melt                               |
| Union Corresponding                |
| Intersect By                       |
| Project-Out                        |
| Mapped Functions                   |
| Reusable Functions                 |
| Reusable Predicates                |
| Higher-order Views                 |
| Easy Rename                        |
| Function Composition               |
| Higher-order Predicate Composition |

# Installation

Delightql is distributed as a single command-line binary `dql` which
runs on most modern UNIX.  The [releases](https://github.com/reverendpaco/delightql/releases) page has pre-compiled binaries.

Delightql has also been distributed as packages to the NPM and Python repositories.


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

