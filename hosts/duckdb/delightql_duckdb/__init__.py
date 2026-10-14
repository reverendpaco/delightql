# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Daniel Eklund
"""The DuckDB adapter for the delightql library: where it is installed.

    import delightql, delightql_duckdb

    with delightql.Database("lake.duckdb", adapter_dir=delightql_duckdb.adapter_dir()) as db:
        columns, rows = db.execute("orders(*) |> #(id)")

This package holds one executable, dql-fatboy-duckdb, and names its
directory; delightql starts it when a handle's database is a DuckDB file
and ends it when the handle closes. The two packages meet only through
that path, so each can be installed and upgraded on its own; whether the
two can talk is settled by their protocol handshake when the adapter
starts, never assumed from version numbers.
"""

from __future__ import annotations

import os

__all__ = ["adapter_dir", "adapter_path"]

_BIN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bin")


def adapter_dir() -> str:
    """The directory holding dql-fatboy-duckdb, for ``delightql.Database(adapter_dir=...)``."""
    return _BIN


def adapter_path() -> str:
    """The adapter executable itself."""
    name = "dql-fatboy-duckdb.exe" if os.name == "nt" else "dql-fatboy-duckdb"
    return os.path.join(_BIN, name)
