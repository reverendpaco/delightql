# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Daniel Eklund
"""DelightQL — a query language that transpiles to SQL."""

from __future__ import annotations

import ctypes
import os
from ctypes import (
    POINTER,
    c_char_p,
    c_int32,
    c_size_t,
    c_uint8,
    c_uint64,
    c_void_p,
)
from typing import List, Optional, Sequence, Tuple

__all__ = ["Database", "DqlError", "digest_rows", "digest_version", "split_queries"]


# ---------------------------------------------------------------------------
# Locate the C library shipped inside the wheel
# ---------------------------------------------------------------------------

def _load_lib() -> ctypes.CDLL:
    lib_dir = os.path.join(os.path.dirname(__file__), "_lib")
    for name in os.listdir(lib_dir):
        if name.endswith((".so", ".dylib", ".dll")):
            return ctypes.CDLL(os.path.join(lib_dir, name))
    raise ImportError(
        f"Cannot find the DelightQL C library in {lib_dir}: the wheel packs the "
        "library named by DELIGHTQL_LIB_PATH when it is built"
    )


_lib = _load_lib()

# ---------------------------------------------------------------------------
# C struct mirrors
# ---------------------------------------------------------------------------


class _DqlColumnInfo(ctypes.Structure):
    _fields_ = [
        ("name", c_char_p),
        ("position", c_size_t),
        ("type_name", c_char_p),
        ("minted", c_uint8),
    ]


class _DqlQueryResult(ctypes.Structure):
    _fields_ = [
        ("query_id", c_uint64),
        ("columns", POINTER(_DqlColumnInfo)),
        ("num_columns", c_size_t),
    ]


class _DqlCell(ctypes.Structure):
    _fields_ = [
        ("data", POINTER(ctypes.c_uint8)),
        ("len", c_size_t),
    ]


class _DqlFetchResult(ctypes.Structure):
    _fields_ = [
        ("cells", POINTER(_DqlCell)),
        ("num_rows", c_size_t),
        ("num_cols", c_size_t),
        ("finished", c_int32),
        ("_backing", c_void_p),
    ]


class _DqlOpenOptions(ctypes.Structure):
    _fields_ = [
        ("size", c_size_t),
        ("db", c_char_p),
        ("dialect", c_char_p),
        ("adapter_dir", c_char_p),
    ]


class _DqlSplitResult(ctypes.Structure):
    _fields_ = [
        ("queries", POINTER(c_void_p)),  # *mut *mut c_char
        ("num_queries", c_size_t),
    ]


# ---------------------------------------------------------------------------
# Function signatures
# ---------------------------------------------------------------------------

# Use c_void_p (not c_char_p) for error_out pointers and dql_free_string.
# c_char_p auto-converts to Python bytes on read, losing the original C
# pointer.  Passing that bytes object back to dql_free_string would make
# CString::from_raw free a Python-allocated buffer → heap corruption.

# dql_open_with(options, error_out) -> *mut Handle
_lib.dql_open_with.restype = c_void_p
_lib.dql_open_with.argtypes = [POINTER(_DqlOpenOptions), POINTER(c_void_p)]

# dql_query(handle, dql, error_out) -> DqlQueryResult
_lib.dql_query.restype = _DqlQueryResult
_lib.dql_query.argtypes = [c_void_p, c_char_p, POINTER(c_void_p)]

# dql_fetch(handle, query_id, count, error_out) -> DqlFetchResult
_lib.dql_fetch.restype = _DqlFetchResult
_lib.dql_fetch.argtypes = [c_void_p, c_uint64, c_uint64, POINTER(c_void_p)]

# dql_close_query(handle, query_id, error_out) -> i32
_lib.dql_close_query.restype = c_int32
_lib.dql_close_query.argtypes = [c_void_p, c_uint64, POINTER(c_void_p)]

# dql_destroy(handle)
_lib.dql_destroy.restype = None
_lib.dql_destroy.argtypes = [c_void_p]

# dql_free_string(s) — takes a raw pointer, NOT c_char_p
_lib.dql_free_string.restype = None
_lib.dql_free_string.argtypes = [c_void_p]

# dql_free_query_result(result)
_lib.dql_free_query_result.restype = None
_lib.dql_free_query_result.argtypes = [POINTER(_DqlQueryResult)]

# dql_free_fetch_result(result)
_lib.dql_free_fetch_result.restype = None
_lib.dql_free_fetch_result.argtypes = [POINTER(_DqlFetchResult)]

# dql_split_queries(source, error_out) -> DqlSplitResult
_lib.dql_split_queries.restype = _DqlSplitResult
_lib.dql_split_queries.argtypes = [c_char_p, POINTER(c_void_p)]

# dql_free_split_result(result)
_lib.dql_free_split_result.restype = None
_lib.dql_free_split_result.argtypes = [POINTER(_DqlSplitResult)]

# dql_digest_version() -> static const char * (never freed)
_lib.dql_digest_version.restype = c_char_p
_lib.dql_digest_version.argtypes = []

# dql_digest_rows(data, data_len, cell_lens, num_rows, num_cols, error_out)
#   -> char * (free with dql_free_string; c_void_p keeps the raw pointer)
_lib.dql_digest_rows.restype = c_void_p
_lib.dql_digest_rows.argtypes = [
    c_void_p, c_size_t, POINTER(ctypes.c_int64), c_size_t, c_size_t, POINTER(c_void_p)
]


# ---------------------------------------------------------------------------
# Error handling
# ---------------------------------------------------------------------------



class DqlError(Exception):
    """Raised when a C-ABI call signals an error."""


def _check_error(error_out: ctypes.Array) -> None:
    """If *error_out* is non-null, read the message, free it, and raise."""
    ptr = error_out[0]
    if ptr:
        # Read the C string via the raw pointer, then free the original.
        msg = ctypes.string_at(ptr).decode("utf-8", errors="replace")
        _lib.dql_free_string(ptr)
        raise DqlError(msg)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


class QueryResult:
    """Thin wrapper around a pending query's metadata.

    ``minted[i]`` is True when the compiler minted ``columns[i]``: its
    spelling moves between compilations, so do not key on it.
    """

    __slots__ = ("query_id", "columns", "minted")

    def __init__(self, query_id: int, columns: List[str], minted: List[bool]) -> None:
        self.query_id = query_id
        self.columns = columns
        self.minted = minted

    def __repr__(self) -> str:
        return (
            f"QueryResult(query_id={self.query_id}, columns={self.columns!r}, "
            f"minted={self.minted!r})"
        )


class Database:
    """Context-manager wrapper around a DQL database handle.

    ``path`` is the database mounted as ``main``: a SQLite file, opened in
    this process; a DuckDB file or a ``postgres://`` URL, served by its
    adapter (``dql-fatboy-duckdb``, ``dql-fatboy-postgres``), a separate
    process this handle starts on first use and ends when it closes.
    ``adapter_dir`` is the one directory the adapters are looked for in
    (the ``delightql-duckdb`` package provides one); without it the
    library looks in ``DQL_FATBOY_DIR`` when set, else next to the running
    executable, in the adapter store, then on ``PATH``. A missing file, or
    an ``adapter_dir`` that is not a directory, raises ``DqlError`` before
    anything is mounted. ``dialect`` is retired: a statement compiles and
    runs in the dialect of the connection its reads reach, and alpha has no
    facility to render for another engine's dialect; any value, the
    database's own engine included, raises ``DqlError`` before anything is
    mounted.

    Usage::

        with Database("my.db") as db:
            cols, rows = db.execute("users(*)")

        with Database("lake.duckdb", adapter_dir=delightql_duckdb.adapter_dir()) as db:
            cols, rows = db.execute("orders(*) |> #(id)")
    """

    def __init__(
        self,
        path: str,
        *,
        dialect: Optional[str] = None,
        adapter_dir: Optional[str] = None,
    ) -> None:
        # The option strings must outlive the call: keep them in names.
        db = path.encode("utf-8")
        dialect_b = None if dialect is None else dialect.encode("utf-8")
        adapter_b = None if adapter_dir is None else os.fsencode(adapter_dir)
        options = _DqlOpenOptions(
            size=ctypes.sizeof(_DqlOpenOptions),
            db=db,
            dialect=dialect_b,
            adapter_dir=adapter_b,
        )
        error_out = (c_void_p * 1)()
        self._handle = _lib.dql_open_with(ctypes.byref(options), error_out)
        _check_error(error_out)
        if not self._handle:
            raise DqlError("dql_open_with returned NULL without setting an error")

    # -- context manager ----------------------------------------------------

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # -- core operations ----------------------------------------------------

    def query(self, dql: str) -> QueryResult:
        """Compile and begin executing *dql*, returning column metadata."""
        self._ensure_open()
        error_out = (c_void_p * 1)()
        result = _lib.dql_query(self._handle, dql.encode("utf-8"), error_out)
        _check_error(error_out)
        columns: List[str] = []
        minted: List[bool] = []
        for i in range(result.num_columns):
            col = result.columns[i]
            columns.append(col.name.decode("utf-8") if col.name else "")
            minted.append(bool(col.minted))
        qid = result.query_id
        _lib.dql_free_query_result(ctypes.byref(result))
        return QueryResult(query_id=qid, columns=columns, minted=minted)

    # Cell = str | None: a protocol cell decoded as UTF-8 (lossy for bytes
    # that are not UTF-8), None being SQL NULL.
    CellValue = Optional[str]
    # RawCell = bytes | None: the protocol cell itself.
    RawCell = Optional[bytes]

    def fetch_raw(
        self, query_id: int, count: int = 256
    ) -> Tuple[List[List["Database.RawCell"]], bool]:
        """Fetch up to *count* rows as the protocol delivered them: each cell
        its bytes, or None for SQL NULL.  Returns ``(rows, finished)``."""
        self._ensure_open()
        error_out = (c_void_p * 1)()
        result = _lib.dql_fetch(self._handle, query_id, count, error_out)
        _check_error(error_out)
        rows: list = []
        try:
            ncols = result.num_cols
            for r in range(result.num_rows):
                row: list = []
                for c in range(ncols):
                    cell = result.cells[r * ncols + c]
                    if cell.data:
                        row.append(ctypes.string_at(cell.data, cell.len))
                    else:
                        row.append(None)
                rows.append(row)
            finished = bool(result.finished)
        finally:
            _lib.dql_free_fetch_result(ctypes.byref(result))
        return rows, finished

    def fetch(
        self, query_id: int, count: int = 256
    ) -> Tuple[List[List["Database.CellValue"]], bool]:
        """Fetch up to *count* rows, cells decoded.  Returns ``(rows, finished)``."""
        rows, finished = self.fetch_raw(query_id, count)
        return [[_decode(cell) for cell in row] for row in rows], finished

    def close_query(self, query_id: int) -> None:
        """Release server-side resources for a query."""
        self._ensure_open()
        error_out = (c_void_p * 1)()
        rc = _lib.dql_close_query(self._handle, query_id, error_out)
        _check_error(error_out)
        if rc != 0:
            raise DqlError(f"dql_close_query returned {rc}")

    def execute_raw(
        self, dql: str
    ) -> Tuple[List[str], List[List["Database.RawCell"]]]:
        """Query → fetch all raw → close.  Returns ``(columns, rows)``."""
        qr = self.query(dql)
        all_rows: list = []
        while True:
            batch, finished = self.fetch_raw(qr.query_id)
            all_rows.extend(batch)
            if finished:
                break
        self.close_query(qr.query_id)
        return qr.columns, all_rows

    def execute(
        self, dql: str
    ) -> Tuple[List[str], List[List["Database.CellValue"]]]:
        """Convenience: query → fetch all → close.  Returns ``(columns, rows)``."""
        columns, rows = self.execute_raw(dql)
        return columns, [[_decode(cell) for cell in row] for row in rows]

    # -- lifecycle ----------------------------------------------------------

    def close(self) -> None:
        """Destroy the underlying handle.  Safe to call multiple times."""
        if self._handle:
            _lib.dql_destroy(self._handle)
            self._handle = None

    def _ensure_open(self) -> None:
        if not self._handle:
            raise DqlError("Database is closed")

    def __del__(self) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Standalone functions
# ---------------------------------------------------------------------------


def _decode(cell: Optional[bytes]) -> Optional[str]:
    return None if cell is None else cell.decode("utf-8", errors="replace")


def digest_version() -> str:
    """The name of the digest framing ``digest_rows`` computes."""
    return _lib.dql_digest_version().decode("ascii")


def digest_rows(rows: Sequence[Sequence[Optional[bytes]]], num_cols: int) -> str:
    """The result digest of *rows* — raw cells, None being SQL NULL — as
    lowercase hex: the digest the CLI's ``-f hash`` prints.  It is computed
    by the library, never here; pass the bytes ``fetch_raw`` returned."""
    lens: List[int] = []
    chunks: List[bytes] = []
    for row in rows:
        if len(row) != num_cols:
            raise DqlError(f"a row of {len(row)} cells in a {num_cols}-column result")
        for cell in row:
            if cell is None:
                lens.append(-1)
            else:
                lens.append(len(cell))
                chunks.append(cell)
    data = b"".join(chunks)
    data_buf = ctypes.create_string_buffer(data, len(data)) if data else None
    lens_buf = (ctypes.c_int64 * len(lens))(*lens) if lens else None
    error_out = (c_void_p * 1)()
    ptr = _lib.dql_digest_rows(
        ctypes.cast(data_buf, c_void_p) if data_buf is not None else None,
        len(data),
        lens_buf,
        len(rows),
        num_cols,
        error_out,
    )
    _check_error(error_out)
    if not ptr:
        raise DqlError("dql_digest_rows returned NULL without setting an error")
    try:
        return ctypes.string_at(ptr).decode("ascii")
    finally:
        _lib.dql_free_string(ptr)


def split_queries(dql: str) -> List[str]:
    """Split multi-query DQL source into individual queries using tree-sitter."""
    error_out = (c_void_p * 1)()
    result = _lib.dql_split_queries(dql.encode("utf-8"), error_out)
    _check_error(error_out)
    queries: List[str] = []
    try:
        for i in range(result.num_queries):
            ptr = result.queries[i]
            queries.append(ctypes.string_at(ptr).decode("utf-8"))
    finally:
        _lib.dql_free_split_result(ctypes.byref(result))
    return queries
