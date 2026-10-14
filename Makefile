# DelightQL: the clone-and-build entry point. It builds what testing and
# publishing use, each as its own target:
#   make (build)  the dql binary, the one the test suite runs
#   make cabi     the engine as a C library, what the Node and Python
#                 bindings load
#   make wasm     the engine as a browser package
#   make build-all  all three
#   make dist     the release tarballs, the ones that ship
#
# `make` (or `make build`) checks the tools cargo cannot provide itself,
# installs the pinned tree-sitter CLI into the checkout, and builds the dql
# binary. Compiling requires: rustc/cargo, make (you are running it), and
# uv — build.rs bundles the embedded book/man databases via
# assets/Makefile, whose bundler runs under `uv run` and declares its own
# python dependencies (PEP 723).

# The grammar is generated at build time from ignored paths, so
# compiling delightql-core requires the pinned CLI — `build` and `dist` ensure
# it. The CLI version equals the `tree-sitter` runtime version in Cargo.toml,
# and it is installed with `--locked`: an unlocked install links whatever
# runtime and generator the registry resolves that day, and the version the
# binary prints is then not the version that generated the parser.
#
# It is installed under TOOLS_ROOT, where every pinned tool this Makefile
# installs lives, and delightql-cst's build.rs reads both assignments here
# and runs exactly $(TREE_SITTER). A `tree-sitter` found on PATH is never
# used: it may be any version, or an unlocked build that prints the pinned
# one.
TREE_SITTER_EXPECTED_VERSION := 0.27.0
TOOLS_ROOT := .tools
TREE_SITTER = $(TOOLS_ROOT)/bin/tree-sitter
# cargo install advises putting its root's bin on PATH unless it is there;
# nothing here needs it on PATH, so the install commands carry it.
TOOLS_ON_PATH = PATH="$(CURDIR)/$(TOOLS_ROOT)/bin:$$PATH"
# A literal `#` for use inside a function call: make before 4.3 (macOS ships
# 3.81) reads an unescaped `#` there as the start of a comment.
HASH := \#
HOST_OS := $(shell uname -s)

.DEFAULT_GOAL := build

.PHONY: build
# The default is the CLONER's build: fast to produce, symbols intact, panics
# legible. The deliverable is `make dist`.
build: ensure-cargo ensure-uv ensure-tree-sitter
	cargo build --bin dql
	@echo ""
	@echo "✓ built: target/debug/dql"

# The release profile: what a binding ships. cdylib and staticlib both land in
# target/release/.
CABI_LIB = target/release/libdelightql_cabi.$(if $(filter Darwin,$(HOST_OS)),dylib,so)

.PHONY: cabi
cabi: ensure-cargo ensure-tree-sitter
	cargo build --release -p delightql-cabi
	@echo ""
	@echo "✓ built: $(CABI_LIB)"

# The browser package, in target/wasm/<profile>/: wasm-pack's web target of
# delightql-wasm; the grammar as its own wasm module, the one web-tree-sitter
# loads to highlight; and build-identity.json, the facts a host checks the
# package against — the build identity (DQL_BUILD_IDENT when the environment
# sets it), the Tree-sitter runtime, the grammar fingerprint (framed exactly
# as delightql-cst frames it), the grammar module's sha256 and the clang that
# compiled the parser. WASM_PROFILE=dev builds the unoptimized package.
WASM_PROFILE ?= release
WASM_DIR      = target/wasm/$(WASM_PROFILE)

define WASM_IDENTITY_PY
import hashlib, json, os, sys
out, profile, tree_sitter, clang = sys.argv[1:5]
def framed(*paths):
    digest = hashlib.sha256()
    for path in paths:
        data = open(path, "rb").read()
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return digest.hexdigest()
grammar_wasm = open(os.path.join(out, "tree-sitter-delightql.wasm"), "rb").read()
identity = {
    "profile": profile,
    "delightql_build": os.environ.get("DQL_BUILD_IDENT") or "unidentified",
    "tree_sitter_runtime": "tree-sitter " + tree_sitter,
    "grammar_fingerprint": framed("grammar/src/parser.c", "grammar/src/node-types.json"),
    "grammar_wasm_sha256": hashlib.sha256(grammar_wasm).hexdigest(),
    "clang": clang,
}
with open(os.path.join(out, "build-identity.json"), "w") as f:
    json.dump(identity, f, indent=2)
    f.write("\n")
endef
export WASM_IDENTITY_PY

# The module's SQLite is rusqlite's wasm build (sqlite-wasm-rs), which fixes
# its own compile options. The cc crate appends CFLAGS_<target> after a
# crate's own flags, and a later -D/-U wins, so this list brings that SQLite
# to the native bundled configuration (libsqlite3-sys's `bundled` flags) in
# every option a browser can honor: foreign keys on by default, the same
# extensions (FTS3, STAT4, soundex, memory management, the math functions
# .cargo/config.toml enables natively), the same page and cache sizes, and
# no option native lacks (the session extension, the bytecode/dbpage/stmt
# virtual tables, unknown-function EXPLAIN). What stays different is what
# the platform forces: no OS layer (SQLITE_OS_OTHER, a memory VFS), no
# threads, temp tables in memory, no loadable extensions, no shared cache.
WASM_SQLITE_CFLAGS = \
	-DSQLITE_DEFAULT_FOREIGN_KEYS=1 \
	-DSQLITE_ENABLE_FTS3 -DSQLITE_ENABLE_FTS3_PARENTHESIS \
	-DSQLITE_ENABLE_STAT4 -DSQLITE_SOUNDEX -DSQLITE_ENABLE_MEMORY_MANAGEMENT \
	-DSQLITE_DEFAULT_PAGE_SIZE=4096 -DSQLITE_DEFAULT_CACHE_SIZE=-2000 \
	-USQLITE_ENABLE_SESSION -USQLITE_ENABLE_PREUPDATE_HOOK \
	-USQLITE_ENABLE_BYTECODE_VTAB -USQLITE_ENABLE_DBPAGE_VTAB -USQLITE_ENABLE_STMTVTAB \
	-USQLITE_ENABLE_OFFSET_SQL_FUNC -USQLITE_ENABLE_UNKNOWN_SQL_FUNCTION \
	-USQLITE_ENABLE_UNLOCK_NOTIFY -USQLITE_OMIT_DEPRECATED

.PHONY: wasm
wasm: ensure-cargo ensure-tree-sitter ensure-wasm-target ensure-wasm-clang ensure-wasm-pack
	cd crates/delightql-wasm && RUSTFLAGS= CC_wasm32_unknown_unknown="$(WASM_CLANG)" AR_wasm32_unknown_unknown="$(WASM_AR)" \
		CFLAGS_wasm32_unknown_unknown="$(WASM_SQLITE_CFLAGS)" \
		$(CURDIR)/$(WASM_PACK) build --target web --$(WASM_PROFILE) --out-dir $(CURDIR)/$(WASM_DIR)
	cd grammar && $(CURDIR)/$(TREE_SITTER) build --wasm -o $(CURDIR)/$(WASM_DIR)/tree-sitter-delightql.wasm
	@python3 -c "$$WASM_IDENTITY_PY" $(WASM_DIR) $(WASM_PROFILE) $(TREE_SITTER_EXPECTED_VERSION) \
		"$$($(WASM_CLANG) --version | sed -n 1p)"
	@echo ""
	@echo "✓ built: $(WASM_DIR)/"

.PHONY: build-all
build-all: build cabi wasm

.PHONY: ensure-cargo
ensure-cargo:
	@if ! command -v cargo >/dev/null 2>&1; then \
		echo "❌ cargo not found. Install from: https://rustup.rs"; \
		exit 1; \
	fi

.PHONY: ensure-uv
ensure-uv:
	@if ! command -v uv >/dev/null 2>&1; then \
		echo "❌ uv not found (the asset bundler runs under it; see assets/Makefile)."; \
		echo "   Install: https://docs.astral.sh/uv/getting-started/installation/"; \
		exit 1; \
	fi

# Installs on first use and again whenever the pin moves; the user's own
# tree-sitter, if any, is left alone.
.PHONY: ensure-tree-sitter
ensure-tree-sitter:
	@INSTALLED_VERSION=$$($(TREE_SITTER) --version 2>/dev/null | awk '{print $$2}'); \
	if [ "$$INSTALLED_VERSION" != "$(TREE_SITTER_EXPECTED_VERSION)" ]; then \
		echo "Installing tree-sitter CLI $(TREE_SITTER_EXPECTED_VERSION) into $(TOOLS_ROOT)/ (one compile, a few minutes)..."; \
		$(TOOLS_ON_PATH) cargo install --locked --force --root $(TOOLS_ROOT) tree-sitter-cli --version $(TREE_SITTER_EXPECTED_VERSION) || exit 1; \
	fi; \
	echo "✓ tree-sitter CLI $(TREE_SITTER_EXPECTED_VERSION) at $(TREE_SITTER)"

# --- the browser package's tools ---------------------------------------------
# rustup keeps targets per toolchain, so this one cannot live in the checkout.
.PHONY: ensure-wasm-target ensure-wasm-clang ensure-wasm-pack
ensure-wasm-target: ensure-cargo
	@rustup target list --installed | grep -qx wasm32-unknown-unknown \
		|| rustup target add wasm32-unknown-unknown || exit 1; \
	echo "✓ Rust target wasm32-unknown-unknown"

# The generated parser.c and tree-sitter's runtime are C, so the browser
# package needs a clang with the wasm32 backend, which Apple's system clang
# lacks. It is the pinned zig's clang, the one the cross builds use, through
# two wrappers: the cc crate names the target as clang does
# (--target=wasm32-unknown-unknown) and zig as it does (wasm32-freestanding),
# and zig's ar indexes wasm objects, which the link needs. WASM_CLANG and
# WASM_AR name any other.
WASM_CLANG ?= $(CURDIR)/$(TOOLS_ROOT)/bin/zig-wasm-cc
WASM_AR    ?= $(CURDIR)/$(TOOLS_ROOT)/bin/zig-wasm-ar
.PHONY: wasm-zig-wrappers
wasm-zig-wrappers: ensure-zig
	@mkdir -p $(TOOLS_ROOT)/bin
	@printf '%s\n' '#!/bin/sh' \
		'# zig names the target wasm32-freestanding; the cc crate passes clang'"'"'s name for it.' \
		'for arg; do' \
		'    shift' \
		'    case "$$arg" in' \
		'        --target=wasm32-unknown-unknown) ;;' \
		'        *) set -- "$$@" "$$arg" ;;' \
		'    esac' \
		'done' \
		'exec "$(CURDIR)/$(ZIG_PYTHON)" -m ziglang cc -target wasm32-freestanding "$$@"' \
		> $(TOOLS_ROOT)/bin/zig-wasm-cc && chmod +x $(TOOLS_ROOT)/bin/zig-wasm-cc
	@printf '%s\n' '#!/bin/sh' 'exec "$(CURDIR)/$(ZIG_PYTHON)" -m ziglang ar "$$@"' \
		> $(TOOLS_ROOT)/bin/zig-wasm-ar && chmod +x $(TOOLS_ROOT)/bin/zig-wasm-ar

ensure-wasm-clang: wasm-zig-wrappers
	@printf 'int probe(void) { return 0; }\n' \
		| $(WASM_CLANG) --target=wasm32-unknown-unknown -x c -c -o /dev/null - 2>/dev/null \
		|| { echo "❌ $(WASM_CLANG) cannot compile for wasm32"; exit 1; }; \
	echo "✓ wasm32-capable clang: $(WASM_CLANG)"

WASM_PACK_VERSION := 0.15.0
WASM_PACK          = $(TOOLS_ROOT)/bin/wasm-pack
ensure-wasm-pack: ensure-cargo
	@if [ "$$($(WASM_PACK) --version 2>/dev/null)" != "wasm-pack $(WASM_PACK_VERSION)" ]; then \
		echo "Installing wasm-pack $(WASM_PACK_VERSION) into $(TOOLS_ROOT)/..."; \
		$(TOOLS_ON_PATH) cargo install --locked --force --root $(TOOLS_ROOT) wasm-pack --version $(WASM_PACK_VERSION) || exit 1; \
	fi; \
	echo "✓ wasm-pack $(WASM_PACK_VERSION) at $(WASM_PACK)"

# --- cross-compiled release tarballs -----------------------------------------
# `make dist` builds every target this host can build and packages each as
# target/dist/binaries/dql-<version>-<platform>.tar.gz — dql and its DuckDB
# adapter side by side — beside the per-target cargo builds they were made
# from. The Linux targets are cross-compiled with cargo-zigbuild, which uses
# zig as the C and C++ compiler and linker for the bundled SQLite, tree-sitter
# and DuckDB sources, so they build from Linux or macOS alike. macOS builds
# only on macOS: linking needs Apple's SDK, which is licensed for Apple
# hardware.
#
# Each target builds the adapter first and dql second, with the adapter's
# sha256 burned into dql (DQL_FATBOY_DIGESTS, read by delightql-buildinfo):
# a shipped dql names the adapter bytes it was released with (`dql version
# --json`), allowing the adjacent adapter to be checked against that digest.
# The adapter is
# the engine compiled in (crates/delightql-duckdb's default feature), minutes
# of C++ per target, and nothing it needs is taken from the machine.
#
# The musl builds are fully static and run on any Linux distribution. They
# are static-pie too, so they load at a random address: rustc asks for it
# with -static-pie, which zig drops, linking a fixed-address executable, so
# the dql builds also pass -pie (not the C library's: it is a shared
# library). The glibc build targets glibc 2.17 (zig selects the version from
# the suffix), so it runs on anything newer.
#
# Every build of a shipped artifact states RUSTFLAGS itself, empty when it
# needs none: once RUSTFLAGS is set, cargo reads no rustflags from any
# config file (a developer's ~/.cargo/config.toml linker flags would
# otherwise join the cross build's), and with --target they reach only the
# target's crates, never build scripts. Linkers for the cross targets come
# from cargo-zigbuild, whose environment outranks a config file's.
#
# Both cross tools are pinned and installed under TOOLS_ROOT on first use:
# cargo-zigbuild with `cargo install --locked`, and zig as the PyPI ziglang
# wheel in a uv venv. cargo-zigbuild asks `python -m ziglang` before any
# `zig` on PATH, and CARGO_ZIGBUILD_PYTHON_PATH names the venv's python, so
# a system zig — any version, or a broken install — is never consulted.
DIST_DIR        := target/dist
# The release's files, one folder per destination: binaries/ (the dql
# tarballs), npm/ (every npm package), pypi/ (every wheel), browser/ (the
# browser package, which the website carries).
DIST_BINARIES   := $(DIST_DIR)/binaries
DIST_NPM        := $(DIST_DIR)/npm
DIST_PYPI       := $(DIST_DIR)/pypi
DIST_BROWSER    := $(DIST_DIR)/browser
DIST_CHANNELS   := $(DIST_BINARIES) $(DIST_NPM) $(DIST_PYPI) $(DIST_BROWSER)
DIST_PROFILE    := release-ship
DIST_LINUX      := x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-unknown-linux-gnu
DIST_MACOS      := aarch64-apple-darwin x86_64-apple-darwin
# The release manifest (release.toml) names every package and tarball: the
# release's name (the dql and browser tarballs, the website path) and each
# package family's registry versions (its npm packages, its wheels). None is
# a crate's version: a package bundles several components and its engine,
# and a new core is a new bundle under the same CLI version. The reader runs
# under uv's own Python (tomllib needs 3.11), as the asset bundler does; its
# one call sets RELEASE_NAME and <FAMILY>_NPM_VERSION / <FAMILY>_PYPI_VERSION
# (CLI_NPM_VERSION, LIB_PYPI_VERSION, ...). A target that packages checks
# RELEASE_NAME is set, so a missing uv is reported, not silently packaged.
# The program travels on the command line: make's shell function does not
# see exported variables (GNU make 4.3), so a define would reach it empty.
RELEASE_FIELDS_PY := import tomllib; d = tomllib.load(open("release.toml", "rb")); print("RELEASE_NAME=" + d["release"]); [print(f.upper() + "_" + r.upper() + "_VERSION=" + p[r + "_version"]) for f, p in d.get("packages", {}).items() for r in ("npm", "pypi") if r + "_version" in p]
RELEASE_FIELDS := $(shell uv run --quiet --no-project --python '>=3.11' python -c '$(RELEASE_FIELDS_PY)' 2>/dev/null)
$(foreach field,$(RELEASE_FIELDS),$(eval $(field)))
release-fields:
	@test -n "$(RELEASE_NAME)" || { echo "release.toml could not be read (uv run python, 3.11+): nothing is packaged" >&2; exit 1; }
DIST_TARGETS     = $(DIST_LINUX) $(CABI_CROSS) $(if $(filter Darwin,$(HOST_OS)),$(DIST_MACOS))
ADAPTER_PKG     := delightql-duckdb
ADAPTER_BIN     := dql-fatboy-duckdb
# The sha256 of one file as lowercase hex, for the recipes below: sha256sum
# where it exists (Linux), shasum where it does not (macOS).
SHA256_SH        = sha256() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$$1"; else shasum -a 256 "$$1"; fi | cut -d' ' -f1; }

CARGO_ZIGBUILD_VERSION := 0.23.4
CARGO_ZIGBUILD          = $(TOOLS_ROOT)/bin/cargo-zigbuild
ZIG_VERSION            := 0.14.1
ZIG_VENV                = $(TOOLS_ROOT)/zig
ZIG_PYTHON              = $(ZIG_VENV)/bin/python

.PHONY: dist dist-setup dist-linux dist-macos dist-wasm dist-cabi dist-wheels dist-npm dist-cli dist-duckdb dist-clean ensure-zig ensure-zigbuild ensure-dist-targets

# Each destination folder gets its own SHA256SUMS, covering exactly the files
# in it, so a folder can be handed out and checked on its own; a folder left
# empty (browser/ without a wasm32 clang) gets none. The folders are emptied
# first, since a leftover would be checksummed as current; the builds run
# through a recursive make so the emptying precedes them under -j.
#
# The browser package builds beside the rest, whose minutes of wasm-opt it
# then costs nothing: it has a cargo target folder of its own, so neither
# half waits on the other's lock, and it takes one cargo job and two
# wasm-opt threads, leaving the rest theirs (wasm-opt left to itself takes
# every core, and the dql links beside it ran nearly three times slower).
# What both halves would otherwise write at once is settled
# first: the tools they install, and what build scripts write into the
# source tree (delightql-cst's generated grammar, delightql-core's stdlib
# manifest), which cargo check produces. Its output follows the rest's.
dist: ensure-cargo ensure-uv ensure-tree-sitter ensure-zig ensure-zigbuild ensure-dist-targets \
      ensure-wasm-target ensure-wasm-pack wasm-zig-wrappers
	@rm -rf $(DIST_CHANNELS) && mkdir -p $(DIST_CHANNELS)
	@CARGO_TARGET_DIR=$(DIST_DIR) cargo check --quiet --profile $(DIST_PROFILE) -p delightql-core
	@CARGO_BUILD_JOBS=1 BINARYEN_CORES=2 $(MAKE) --no-print-directory dist-wasm > $(DIST_DIR)/dist-wasm.log 2>&1 & browser=$$!; \
	$(MAKE) --no-print-directory dist-linux dist-macos dist-wheels dist-npm dist-cli dist-duckdb; rest=$$?; \
	wait $$browser; built=$$?; \
	echo "--- browser package, built beside the rest:"; cat $(DIST_DIR)/dist-wasm.log; \
	[ $$rest -eq 0 ] && [ $$built -eq 0 ]
	@set -e; for d in $(DIST_CHANNELS); do \
		files=$$(cd $$d && ls | grep -v '^SHA256SUMS$$' || true); \
		[ -n "$$files" ] || continue; \
		(cd $$d && if command -v sha256sum >/dev/null 2>&1; then sha256sum $$files; else shasum -a 256 $$files; fi) > $$d/SHA256SUMS; \
	done
	@echo ""
	@for d in $(DIST_CHANNELS); do [ ! -f $$d/SHA256SUMS ] || { echo "✓ $$d/:"; cat $$d/SHA256SUMS; }; done

# Everything `make dist` installs, without building; `make dist` does it too.
dist-setup: ensure-zig ensure-zigbuild ensure-dist-targets

dist-linux: ensure-cargo ensure-uv ensure-tree-sitter ensure-zig ensure-zigbuild ensure-dist-targets
	@mkdir -p $(DIST_DIR)
	@set -e; $(SHA256_SH); for t in $(DIST_LINUX); do \
		zt=$$t; [ $$t = aarch64-unknown-linux-gnu ] && zt=$$t.2.17; \
		flags=; case $$t in *-musl) flags='-C link-arg=-pie' ;; esac; \
		out=$(DIST_DIR)/$$t/$(DIST_PROFILE); \
		echo "--- $$t: $(ADAPTER_BIN)"; \
		RUSTFLAGS="$$flags" CARGO_TARGET_DIR=$(DIST_DIR) CARGO_ZIGBUILD_PYTHON_PATH=$(CURDIR)/$(ZIG_PYTHON) \
			$(CURDIR)/$(CARGO_ZIGBUILD) zigbuild --profile $(DIST_PROFILE) -p $(ADAPTER_PKG) --bin $(ADAPTER_BIN) --target $$zt; \
		echo "--- $$t: dql"; \
		DQL_FATBOY_DIGESTS="duckdb=$$(sha256 $$out/$(ADAPTER_BIN))" \
		RUSTFLAGS="$$flags" CARGO_TARGET_DIR=$(DIST_DIR) CARGO_ZIGBUILD_PYTHON_PATH=$(CURDIR)/$(ZIG_PYTHON) \
			$(CURDIR)/$(CARGO_ZIGBUILD) zigbuild --profile $(DIST_PROFILE) --bin dql --target $$zt; \
		$(MAKE) --no-print-directory dist-pack BIN=$$out/dql ADAPTER=$$out/$(ADAPTER_BIN) \
			PLATFORM=$$(echo $$t | sed 's/-unknown//'); \
	done

ifeq ($(HOST_OS),Darwin)
# One tarball per architecture, as for Linux: a universal binary carries both
# and doubles every download. Each binary is ad-hoc signed, since an arm64
# Mac runs no unsigned code; the adapter is signed before it is hashed, so
# the digest dql carries names the bytes that ship.
dist-macos: ensure-cargo ensure-uv ensure-tree-sitter ensure-dist-targets
	@mkdir -p $(DIST_DIR)
	@set -e; $(SHA256_SH); for t in $(DIST_MACOS); do \
		out=$(DIST_DIR)/$$t/$(DIST_PROFILE); \
		echo "--- $$t: $(ADAPTER_BIN)"; \
		RUSTFLAGS= CARGO_TARGET_DIR=$(DIST_DIR) cargo build --profile $(DIST_PROFILE) -p $(ADAPTER_PKG) --bin $(ADAPTER_BIN) --target $$t; \
		codesign --force --sign - $$out/$(ADAPTER_BIN); \
		echo "--- $$t: dql"; \
		DQL_FATBOY_DIGESTS="duckdb=$$(sha256 $$out/$(ADAPTER_BIN))" \
		RUSTFLAGS= CARGO_TARGET_DIR=$(DIST_DIR) cargo build --profile $(DIST_PROFILE) --bin dql --target $$t; \
		codesign --force --sign - $$out/dql; \
		$(MAKE) --no-print-directory dist-pack BIN=$$out/dql ADAPTER=$$out/$(ADAPTER_BIN) \
			PLATFORM=$$(echo $$t | sed 's/-apple-darwin/-macos/'); \
	done
else
dist-macos:
	@echo "--- macOS: skipped (needs a Mac: linking requires Apple's SDK)"
endif

# The browser package once, for every platform: delightql-wasm-<version>/ holds
# what `make wasm` writes and LICENSE. A WASM_CLANG without the wasm32 backend
# skips it and says so, and a release gate that expects the package refuses
# the run.
dist-wasm: wasm-zig-wrappers
	@if printf 'int probe(void) { return 0; }\n' \
		| $(WASM_CLANG) --target=wasm32-unknown-unknown -x c -c -o /dev/null - 2>/dev/null; then \
		$(MAKE) --no-print-directory wasm WASM_PROFILE=release || exit 1; \
		$(MAKE) --no-print-directory release-fields || exit 1; \
		name=delightql-wasm-$(RELEASE_NAME); stage=$(DIST_DIR)/stage/$$name; \
		rm -rf $$stage && mkdir -p $$stage $(DIST_BROWSER) && \
		cp target/wasm/release/* LICENSE $$stage/ && \
		tar -C $(DIST_DIR)/stage -czf $(DIST_BROWSER)/$$name.tar.gz $$name && \
		echo "✓ $(DIST_BROWSER)/$$name.tar.gz"; \
	else \
		echo "--- browser package: skipped ($(WASM_CLANG) has no wasm32 backend)"; \
	fi

# The C library for every platform the bindings ship to, in
# $(DIST_DIR)/cabi/<platform>/, each platform named as Node names it. Linux
# (glibc 2.17 and musl) and Windows, both architectures, cross-build here
# through zig; macOS builds on a Mac. The one table of what each target ships
# as is the case below.
#
# musl links its C runtime statically by default, which leaves no shared
# library, so those builds link it dynamically. rustc hands a Windows link its
# export list as -Wl,<file>.def, which zig drops (the DLL then exports
# nothing of ours) and honors only as a plain input; ZIG_DEF_LINK is the
# Windows linker that passes it so and leaves the rest to cargo-zigbuild.
CABI_CROSS   := x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu \
                x86_64-unknown-linux-musl aarch64-unknown-linux-musl \
                x86_64-pc-windows-gnu aarch64-pc-windows-gnullvm
CABI_MACOS   := aarch64-apple-darwin x86_64-apple-darwin
CABI_DIR      = $(DIST_DIR)/cabi
ZIG_DEF_LINK  = $(TOOLS_ROOT)/bin/zig-def-link

dist-cabi: ensure-cargo ensure-tree-sitter ensure-zig ensure-zigbuild ensure-dist-targets
	@printf '%s\n' '#!/bin/sh' \
		'# zig honors a .def export list only as an input; rustc passes it as -Wl,<file>.def.' \
		'for arg; do' \
		'    shift' \
		'    case "$$arg" in' \
		'        -Wl,*.def) set -- "$$@" "$${arg#-Wl,}" ;;' \
		'        *) set -- "$$@" "$$arg" ;;' \
		'    esac' \
		'done' \
		'exec "$$ZIG_DEF_LINK_ZIGBUILD" zig cc -- -g -fno-sanitize=all -target "$$ZIG_DEF_LINK_TARGET" "$$@"' \
		> $(ZIG_DEF_LINK) && chmod +x $(ZIG_DEF_LINK)
	@set -e; for t in $(CABI_CROSS); do \
		zt=$$t; cfg=; flags=; link=; lib=libdelightql_cabi.so; \
		case $$t in \
			x86_64-unknown-linux-gnu)    p=linux-x64-gnu; zt=$$t.2.17 ;; \
			aarch64-unknown-linux-gnu)   p=linux-arm64-gnu; zt=$$t.2.17 ;; \
			x86_64-unknown-linux-musl)   p=linux-x64-musl ;; \
			aarch64-unknown-linux-musl)  p=linux-arm64-musl ;; \
			x86_64-pc-windows-gnu)       p=win32-x64; link=x86_64-windows-gnu; lib=delightql_cabi.dll ;; \
			aarch64-pc-windows-gnullvm)  p=win32-arm64; link=aarch64-windows-gnu; lib=delightql_cabi.dll ;; \
		esac; \
		case $$t in \
			*-musl) flags='-C target-feature=-crt-static' ;; \
			*-windows-*) cfg="target.$$t.linker=\"$(CURDIR)/$(ZIG_DEF_LINK)\"" ;; \
		esac; \
		echo "--- C library: $$p ($$t)"; \
		RUSTFLAGS="$$flags" CARGO_TARGET_DIR=$(DIST_DIR) CARGO_ZIGBUILD_PYTHON_PATH=$(CURDIR)/$(ZIG_PYTHON) \
		CARGO_ZIGBUILD_ZIG_VERSION=$(ZIG_VERSION) CARGO_ZIGBUILD_ZIG_COMMAND=$(CURDIR)/$(ZIG_PYTHON) \
		CARGO_ZIGBUILD_ZIG_COMMAND_ARGS='-m ziglang' \
		ZIG_DEF_LINK_ZIGBUILD=$(CURDIR)/$(CARGO_ZIGBUILD) ZIG_DEF_LINK_TARGET=$$link \
			$(CURDIR)/$(CARGO_ZIGBUILD) zigbuild --profile $(DIST_PROFILE) -p delightql-cabi \
			--target $$zt $${cfg:+--config} $${cfg:+"$$cfg"}; \
		rm -rf $(CABI_DIR)/$$p && mkdir -p $(CABI_DIR)/$$p; \
		cp $(DIST_DIR)/$$t/$(DIST_PROFILE)/$$lib $(CABI_DIR)/$$p/; \
		echo "✓ $(CABI_DIR)/$$p/$$lib"; \
	done
ifeq ($(HOST_OS),Darwin)
	@set -e; for t in $(CABI_MACOS); do \
		case $$t in aarch64-*) p=darwin-arm64 ;; x86_64-*) p=darwin-x64 ;; esac; \
		echo "--- C library: $$p ($$t)"; \
		RUSTFLAGS= CARGO_TARGET_DIR=$(DIST_DIR) cargo build --profile $(DIST_PROFILE) -p delightql-cabi --target $$t; \
		codesign --force --sign - $(DIST_DIR)/$$t/$(DIST_PROFILE)/libdelightql_cabi.dylib; \
		rm -rf $(CABI_DIR)/$$p && mkdir -p $(CABI_DIR)/$$p; \
		cp $(DIST_DIR)/$$t/$(DIST_PROFILE)/libdelightql_cabi.dylib $(CABI_DIR)/$$p/; \
		echo "✓ $(CABI_DIR)/$$p/libdelightql_cabi.dylib"; \
	done
else
	@echo "--- C library for macOS: skipped (needs a Mac: linking requires Apple's SDK)"
endif

# One wheel per platform, around that platform's C library: the package loads
# it through ctypes, so the tag names a platform and no Python. The tags are
# the ones PyPI admits: manylinux for glibc 2.17, musllinux for musl 1.2.
# The wheel's version is the manifest's for the library family
# (DELIGHTQL_VERSION, which pyproject.toml declares dynamic).
dist-wheels: dist-cabi release-fields
	@set -e; for dir in $(CABI_DIR)/*/; do \
		p=$$(basename $$dir); \
		case $$p in \
			linux-x64-gnu)    tag=manylinux_2_17_x86_64.manylinux2014_x86_64 ;; \
			linux-arm64-gnu)  tag=manylinux_2_17_aarch64.manylinux2014_aarch64 ;; \
			linux-x64-musl)   tag=musllinux_1_2_x86_64 ;; \
			linux-arm64-musl) tag=musllinux_1_2_aarch64 ;; \
			win32-x64)        tag=win_amd64 ;; \
			win32-arm64)      tag=win_arm64 ;; \
			darwin-arm64)     tag=macosx_11_0_arm64 ;; \
			darwin-x64)       tag=macosx_10_12_x86_64 ;; \
			*) echo "no wheel tag for $$p" >&2; exit 1 ;; \
		esac; \
		lib=$$(ls $$dir); \
		DELIGHTQL_VERSION=$(LIB_PYPI_VERSION) $(MAKE) --no-print-directory -s -C hosts/python \
			DELIGHTQL_LIB_PATH=$(CURDIR)/$$dir$$lib \
			DELIGHTQL_WHEEL_PLATFORM=$$tag OUT=$(CURDIR)/$(DIST_PYPI); \
	done

# The npm packages: one per platform holding its C library, and the main
# delightql package naming them all as optional dependencies, so an install
# fetches only the platform it runs on (hosts/node/pack.mjs).
dist-npm: dist-cabi release-fields
	@mkdir -p $(DIST_NPM)
	@set -e; for dir in $(CABI_DIR)/*/; do \
		p=$$(basename $$dir); \
		node hosts/node/pack.mjs platform $$p $$dir$$(ls $$dir) $(LIB_NPM_VERSION) $(DIST_NPM); \
	done
	@node hosts/node/pack.mjs main $(LIB_NPM_VERSION) $(DIST_NPM) $$(ls $(CABI_DIR))

# The dql command for package managers (hosts/cli): a delightql-cli wheel and an
# @delightql/cli-<platform> npm package around each platform's dql and its
# DuckDB adapter, installed side by side (dql looks next to itself first), and
# the delightql-cli npm package, whose dql runs whichever one npm installed.
# Linux packs the static musl builds, which run on glibc and musl alike, so one
# package serves each architecture and its wheel carries both the manylinux and
# musllinux tags; macOS adds its two on a Mac. The table is the case below.
dist-cli: dist-linux dist-macos release-fields
	@mkdir -p $(DIST_NPM) $(DIST_PYPI)
	@set -e; platforms=; \
	for t in $(DIST_LINUX) $(if $(filter Darwin,$(HOST_OS)),$(DIST_MACOS)); do \
		case $$t in \
			x86_64-unknown-linux-musl)  p=linux-x64;    tag=manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_2_x86_64 ;; \
			aarch64-unknown-linux-musl) p=linux-arm64;  tag=manylinux_2_17_aarch64.manylinux2014_aarch64.musllinux_1_2_aarch64 ;; \
			aarch64-apple-darwin)       p=darwin-arm64; tag=macosx_11_0_arm64 ;; \
			x86_64-apple-darwin)        p=darwin-x64;   tag=macosx_10_12_x86_64 ;; \
			*) continue ;; \
		esac; \
		bin=$(DIST_DIR)/$$t/$(DIST_PROFILE)/dql; adapter=$(DIST_DIR)/$$t/$(DIST_PROFILE)/$(ADAPTER_BIN); \
		python3 hosts/cli/wheel.py $$bin $(CLI_PYPI_VERSION) $$tag $(DIST_PYPI) $$adapter; \
		node hosts/cli/pack.mjs platform $$p $$bin $(CLI_NPM_VERSION) $(DIST_NPM) $$adapter; \
		platforms="$$platforms $$p"; \
	done; \
	node hosts/cli/pack.mjs main $(CLI_NPM_VERSION) $(DIST_NPM) $$platforms

# The DuckDB adapter for the library (hosts/duckdb): a delightql-duckdb wheel
# and an @delightql/duckdb-<platform> npm package around each platform's
# adapter, the same binary the dql command's packages carry, and the
# delightql-duckdb npm package whose adapterDir() names the installed one.
# The library finds the adapter through the directory these packages name
# (delightql.Database(adapter_dir=...), new Database(path, {adapterDir})),
# so the library's packages and these install and upgrade on their own. The
# platform table is dist-cli's: the static musl adapter serves both Linux
# libcs; macOS adds its two on a Mac; Windows has no adapter build.
dist-duckdb: dist-linux dist-macos release-fields
	@mkdir -p $(DIST_NPM) $(DIST_PYPI)
	@set -e; platforms=; \
	for t in $(DIST_LINUX) $(if $(filter Darwin,$(HOST_OS)),$(DIST_MACOS)); do \
		case $$t in \
			x86_64-unknown-linux-musl)  p=linux-x64;    tag=manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_2_x86_64 ;; \
			aarch64-unknown-linux-musl) p=linux-arm64;  tag=manylinux_2_17_aarch64.manylinux2014_aarch64.musllinux_1_2_aarch64 ;; \
			aarch64-apple-darwin)       p=darwin-arm64; tag=macosx_11_0_arm64 ;; \
			x86_64-apple-darwin)        p=darwin-x64;   tag=macosx_10_12_x86_64 ;; \
			*) continue ;; \
		esac; \
		adapter=$(DIST_DIR)/$$t/$(DIST_PROFILE)/$(ADAPTER_BIN); \
		python3 hosts/duckdb/wheel.py $$adapter $(DUCKDB_PYPI_VERSION) $$tag $(DIST_PYPI); \
		node hosts/duckdb/pack.mjs platform $$p $$adapter $(DUCKDB_NPM_VERSION) $(DIST_NPM); \
		platforms="$$platforms $$p"; \
	done; \
	node hosts/duckdb/pack.mjs main $(DUCKDB_NPM_VERSION) $(DIST_NPM) $$platforms

# Package one platform: dql and its DuckDB adapter side by side, LICENSE and
# README.md, under dql-<release>-<platform>/: the tarball is named by the
# release it belongs to, not by a component's version.
.PHONY: dist-pack release-fields
dist-pack: release-fields
	@name=dql-$(RELEASE_NAME)-$(PLATFORM); stage=$(DIST_DIR)/stage/$$name; \
	rm -rf $$stage && mkdir -p $$stage $(DIST_BINARIES) && \
	cp $(BIN) $(ADAPTER) LICENSE README.md $$stage/ && \
	tar -C $(DIST_DIR)/stage -czf $(DIST_BINARIES)/$$name.tar.gz $$name && \
	echo "✓ $(DIST_BINARIES)/$$name.tar.gz"

dist-clean:
	rm -rf $(DIST_DIR)

# Installs on first use, and again whenever the pin moves or the venv stops
# answering (a venv breaks when the python it was made from goes away).
ensure-zig: ensure-uv
	@INSTALLED=$$($(ZIG_PYTHON) -m ziglang version 2>/dev/null); \
	if [ "$$INSTALLED" != "$(ZIG_VERSION)" ]; then \
		echo "Installing zig $(ZIG_VERSION) into $(ZIG_VENV)/ (the PyPI ziglang wheel, about 340 MB unpacked)..."; \
		rm -rf "$(ZIG_VENV)" && uv venv -q "$(ZIG_VENV)" \
			&& uv pip install -q --python "$(ZIG_PYTHON)" ziglang==$(ZIG_VERSION) || exit 1; \
	fi; \
	echo "✓ zig $(ZIG_VERSION) at $(ZIG_VENV)/"

# cargo-zigbuild prints no version, so cargo's own install record answers.
ensure-zigbuild: ensure-cargo
	@if [ ! -x "$(CARGO_ZIGBUILD)" ] \
		|| ! grep -q '^"cargo-zigbuild $(CARGO_ZIGBUILD_VERSION) ' "$(TOOLS_ROOT)/.crates.toml" 2>/dev/null; then \
		echo "Installing cargo-zigbuild $(CARGO_ZIGBUILD_VERSION) into $(TOOLS_ROOT)/..."; \
		$(TOOLS_ON_PATH) cargo install --locked --force --root $(TOOLS_ROOT) cargo-zigbuild --version $(CARGO_ZIGBUILD_VERSION) || exit 1; \
	fi; \
	echo "✓ cargo-zigbuild $(CARGO_ZIGBUILD_VERSION) at $(CARGO_ZIGBUILD)"

# rustup keeps targets per toolchain, so these cannot live in the checkout;
# they are added to the pinned toolchain whenever one is missing.
ensure-dist-targets: ensure-cargo
	@MISSING=$$(INSTALLED=$$(rustup target list --installed); \
		for t in $(DIST_TARGETS); do echo "$$INSTALLED" | grep -qx $$t || echo $$t; done); \
	if [ -n "$$MISSING" ]; then rustup target add $$MISSING || exit 1; fi; \
	echo "✓ Rust targets for $$(rustc --version | awk '{print $$2}'): $(DIST_TARGETS)"

# A double-colon rule: a file included below may add its own `help::` lines.
.PHONY: help
help::
	@echo "DelightQL"
	@echo ""
	@echo "Targets:"
	@echo "  make [build]           - Check cargo+uv, build dql -> target/debug/dql"
	@echo "  make cabi              - The C library the Node and Python bindings load -> target/release/"
	@echo "  make wasm              - The browser package -> target/wasm/release/ (WASM_PROFILE=dev for unoptimized)"
	@echo "  make build-all         - build, cabi and wasm"
	@echo "  make dist              - Every release artifact this host can build (dql + DuckDB adapter tarballs, browser package, the library's, the CLI's and the library's DuckDB adapter's wheels and npm packages) -> target/dist/"
	@echo "  make dist-setup        - Install the pinned zig + cargo-zigbuild into $(TOOLS_ROOT)/ and add the Rust targets (dist does this too)"
	@echo "  make dist-linux        - Only the three Linux tarballs (x86_64/aarch64 musl, aarch64 glibc), each dql with its DuckDB adapter"
	@echo "  make dist-macos        - Only the two macOS tarballs (aarch64, x86_64; skipped off macOS)"
	@echo "  make dist-wasm         - Only the browser package tarball"
	@echo "  make dist-cabi         - Only the C library, per platform -> target/dist/cabi/<platform>/"
	@echo "  make dist-wheels       - Only the library's Python wheels, one per platform"
	@echo "  make dist-cli          - Only the dql command's wheels and npm packages (delightql-cli)"
	@echo "  make dist-npm          - Only the library's npm packages: @delightql/lib-<platform> each, and delightql"
	@echo "  make dist-duckdb       - Only the library's DuckDB adapter packages: the delightql-duckdb wheels, @delightql/duckdb-<platform> each, and delightql-duckdb"
	@echo "  make dist-clean        - Remove $(DIST_DIR)"
	@echo "  make ensure-tree-sitter - Install the pinned tree-sitter CLI $(TREE_SITTER_EXPECTED_VERSION) into $(TOOLS_ROOT)/"
	@echo "  make help              - Show this help"

# Optional: absent in a checkout that does not carry it.
-include private.mk
