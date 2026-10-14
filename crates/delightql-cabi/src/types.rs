// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Types for the C-ABI boundary.
//!
//! - `DqlCabiHandle`: opaque, not repr(C) — only accessed through pointer.
//! - `DqlQueryResult`, `DqlFetchResult`, `DqlColumnInfo`, `DqlCell`: all repr(C).
//! - `FetchBacking`: internal, holds the contiguous byte buffer that cells point into.

use std::collections::HashMap;

use delightql_core::api::{DqlHandle, DqlSession, QueryHandle};

/// Opaque handle owning all DQL state.
///
/// Not `#[repr(C)]` — C callers only see `*mut DqlCabiHandle`.
/// Field order matters: `session` borrows from `handle`, so it must be
/// declared (and therefore dropped) first.
#[doc(hidden)]
pub struct DqlCabiHandle {
    // SAFETY: session borrows handle via lifetime erasure (transmute).
    // Declared first so it drops before handle.
    pub(crate) session: Box<dyn DqlSession + 'static>,
    #[allow(dead_code)]
    pub(crate) handle: Box<dyn DqlHandle>,
    pub(crate) queries: HashMap<u64, QueryHandle>,
    pub(crate) next_query_id: u64,
}

/// What `dql_open_with` is given. Every pointer is borrowed for the call
/// and may be null, which states nothing; `size` is `sizeof(DqlOpenOptions)`
/// as the caller compiled it, so a library that knows more fields than the
/// caller reads only the ones it was given.
#[repr(C)]
pub struct DqlOpenOptions {
    pub size: usize,
    /// The database to mount as `main`: a file path (a SQLite or DuckDB
    /// file, told apart by content and extension) or a `postgres://` URL,
    /// either with an optional `#schema` fragment. Required.
    pub db: *const std::os::raw::c_char,
    /// Retired: a statement compiles and runs in the dialect of the
    /// connection its reads reach, and alpha has no facility to render for
    /// another engine's dialect. Null is the only value that opens; any
    /// text, the database's own engine named included, refuses by name.
    /// The field stays so the struct's layout does not change; it grants
    /// nothing.
    pub dialect: *const std::os::raw::c_char,
    /// The one directory the adapters (`dql-fatboy-<engine>`) are looked
    /// for in: a hard pin for this handle. Null: `DQL_FATBOY_DIR` when set,
    /// else next to the running executable, the adapter store, then PATH.
    pub adapter_dir: *const std::os::raw::c_char,
}

/// Column info returned to C callers.
#[repr(C)]
pub struct DqlColumnInfo {
    /// Null-terminated column name. Owned by the DqlQueryResult.
    pub name: *mut std::os::raw::c_char,
    pub position: usize,
    /// Null-terminated type descriptor (e.g., "INTEGER", "TEXT"). Owned by the DqlQueryResult.
    pub type_name: *mut std::os::raw::c_char,
    /// 1 when the compiler minted `name`, 0 when someone authored it. A
    /// minted name's spelling moves between compilations; do not key on it.
    pub minted: u8,
}

/// Result of dql_query(). Caller must free with dql_free_query_result().
#[repr(C)]
pub struct DqlQueryResult {
    pub query_id: u64,
    pub columns: *mut DqlColumnInfo,
    pub num_columns: usize,
}

/// A single cell value.
#[repr(C)]
pub struct DqlCell {
    /// Pointer into the FetchBacking buffer. NULL means SQL NULL.
    pub data: *const u8,
    pub len: usize,
}

/// Result of dql_fetch(). Caller must free with dql_free_fetch_result().
#[repr(C)]
pub struct DqlFetchResult {
    /// Flat array of cells: rows × columns, row-major.
    pub cells: *mut DqlCell,
    pub num_rows: usize,
    pub num_cols: usize,
    /// True (1) when the server has no more rows.
    pub finished: i32,
    /// Opaque pointer to the backing store. Do not touch.
    pub _backing: *mut FetchBacking,
}

/// Result of dql_split_queries(). Caller must free with dql_free_split_result().
#[repr(C)]
pub struct DqlSplitResult {
    /// Array of null-terminated C strings (individual queries).
    pub queries: *mut *mut std::os::raw::c_char,
    pub num_queries: usize,
}

/// Internal backing store for fetch results.
///
/// Holds a contiguous byte buffer that all DqlCell pointers reference into,
/// plus the cells array itself. One free call reclaims everything.
pub struct FetchBacking {
    pub(crate) _buffer: Vec<u8>,
    pub(crate) _cells: Vec<DqlCell>,
}
