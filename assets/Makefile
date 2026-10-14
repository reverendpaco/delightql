# The assets front door (BOOK-NEXT-GEN.md section 7). build.rs invokes
# this once; both embedded databases come through here and build.rs
# synthesizes nothing.
#
# Targets are PHONY on purpose: mtime prerequisites are blind to
# DELETIONS (a removed source vanishes from the prerequisite list, so a
# stale database still looks current). The bundler is deterministic and
# sub-second — the bundler IS the fingerprint. It rewrites its output
# only when the bytes differ, so downstream mtime consumers stay quiet.

CONTENT_VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' ../Cargo.toml | head -1)

# The platform triple recorded in the editor bundle's parser_artifact.
# build.rs passes cargo's TARGET explicitly; manual runs fall back to the
# rustc host triple (the same value for any non-cross build).
TARGET ?= $(shell rustc -vV | sed -n 's/^host: //p')

# The editor parser is machine code that ships inside a dql built for
# TARGET, so it is TARGET's: build.rs passes the C compiler the cc crate
# picks for TARGET (under cargo-zigbuild, zig) and that compiler's target
# flags. Manual runs use the host's cc, right only for the host triple.
PARSER_CC ?= cc
PARSER_CFLAGS ?=

GRAMMAR := ../grammar
# What depends on TARGET lives under bundled/$(TARGET)/, so builds for
# different targets neither reuse nor overwrite each other's parser.
TARGET_DIR := bundled/$(TARGET)
PARSER_SO := $(TARGET_DIR)/delightql.so

.PHONY: bundle books man editor clean
bundle: books man editor

books:
	@mkdir -p bundled
	uv run bin/bundle.py books --content books --output bundled/books.sqlite --content-version $(CONTENT_VERSION)

man:
	@mkdir -p bundled
	uv run bin/bundle.py man --man-dir man/man1 --output bundled/man.sqlite --content-version $(CONTENT_VERSION)

editor: $(PARSER_SO)
	@test -n "$(TARGET)" || { echo "TARGET is required (platform triple for parser_artifact)"; exit 1; }
	uv run bin/bundle.py editor --grammar-dir $(GRAMMAR) --queries-dir $(GRAMMAR)/queries \
		--parser-so $(PARSER_SO) --parser-src $(GRAMMAR)/src/parser.c \
		--target $(TARGET) --output $(TARGET_DIR)/editor.sqlite --content-version $(CONTENT_VERSION)

# parser.c has ONE producer: delightql-cst's build.rs, which enforces the
# pinned tree-sitter CLI. No generate rule here — a second invocation
# would run whatever CLI is on PATH, unpinned. delightql-cli depends on
# delightql-cst, so by the time build.rs opens this front door the
# parser is current; a missing parser.c fails loudly ("no rule to make
# target" — run cargo build first).
# Compilation is the expensive step (seconds, not sub-second), so unlike
# the bundling targets it carries a real mtime prerequisite.
# -g0 comes last because the target's compiler may ask for debug info (zig's
# wrapper always does), which would only enlarge the copy dql embeds.
$(PARSER_SO): $(GRAMMAR)/src/parser.c
	@mkdir -p $(@D)
	$(PARSER_CC) $(PARSER_CFLAGS) -o $@ -I$(GRAMMAR)/src $(GRAMMAR)/src/parser.c -shared -Os -fPIC -g0

clean:
	rm -rf bundled
