# The wheel packs the C library it is given and compiles nothing:
#   make DELIGHTQL_LIB_PATH=PATH [DELIGHTQL_WHEEL_PLATFORM=TAG] [OUT=DIR]
# names the library (an absolute path, or relative to this directory; the
# repository's `make cabi` builds one) and the platform it was built for
# (default: this machine's). The wheel lands in OUT, dist/ by default. The
# repository's LICENSE is copied beside pyproject.toml first: license-files
# reaches only inside this directory.

OUT ?= dist
# The wheel's version: the release manifest's, which the repository's make
# dist-wheels passes; a wheel built here on its own is a development one and
# says so, claiming no release.
export DELIGHTQL_VERSION ?= 0.0.0.dev0

.PHONY: all clean

all:
	@test -n "$(DELIGHTQL_LIB_PATH)" || { echo "set DELIGHTQL_LIB_PATH to the C library to pack (the repository's make cabi builds one)" >&2; exit 2; }
	@cp ../../LICENSE LICENSE
	DELIGHTQL_LIB_PATH="$(DELIGHTQL_LIB_PATH)" DELIGHTQL_WHEEL_PLATFORM="$(DELIGHTQL_WHEEL_PLATFORM)" \
		uv build --wheel --out-dir $(OUT)

clean:
	rm -rf dist delightql/_lib LICENSE
