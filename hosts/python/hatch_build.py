# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Daniel Eklund
"""Pack the C library the build is given into the wheel.

DELIGHTQL_LIB_PATH names the library (the repository's `make cabi` builds
one); a relative path is read from this directory. The package loads it
through ctypes, so the wheel depends on the platform but on no Python ABI:
its tag is py3-none-<platform>. The platform is the one the library was
built for: DELIGHTQL_WHEEL_PLATFORM names it (`make dist` gives each
platform's tag), else this machine's.
"""

import os
import sysconfig
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        if self.target_name != "wheel":
            return
        given = os.environ.get("DELIGHTQL_LIB_PATH")
        if not given:
            raise RuntimeError(
                "set DELIGHTQL_LIB_PATH to the C library to pack "
                "(the repository's `make cabi` builds one)"
            )
        library = Path(self.root, given).resolve()
        if not library.is_file():
            raise RuntimeError(f"DELIGHTQL_LIB_PATH is not a file: {library}")
        build_data["force_include"][str(library)] = f"delightql/_lib/{library.name}"
        build_data["pure_python"] = False
        platform = os.environ.get("DELIGHTQL_WHEEL_PLATFORM") or (
            sysconfig.get_platform().replace("-", "_").replace(".", "_"))
        if not platform.replace("_", "").replace(".", "").isalnum():
            raise RuntimeError(f"DELIGHTQL_WHEEL_PLATFORM is not a platform tag: {platform!r}")
        build_data["tag"] = f"py3-none-{platform}"
