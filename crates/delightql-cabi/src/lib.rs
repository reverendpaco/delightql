// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! C-ABI shared library for DelightQL.
//!
//! Wraps the protocol-level API (DqlHandle / DqlSession) in extern "C"
//! functions suitable for FFI from Python, Swift, Go, etc.

mod factory;
mod types;

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic;
use std::sync::Once;

use delightql_core::api;
use types::{
    DqlCabiHandle, DqlCell, DqlColumnInfo, DqlFetchResult, DqlOpenOptions, DqlQueryResult,
    DqlSplitResult, FetchBacking,
};

// ---------------------------------------------------------------------------
// Stack-safe context
// ---------------------------------------------------------------------------

static STACKSAFE_INIT: Once = Once::new();

fn ensure_stacksafe() {
    STACKSAFE_INIT.call_once(|| {
        stacksafe::set_minimum_stack_size(512 * 1024);
    });
}

/// Run a closure inside a stack-safe context (sets the thread-local
/// `is_protected` flag and grows the stack when needed).
#[stacksafe::stacksafe]
fn with_stacksafe<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    f()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Write an error string into `*error_out` if non-null. Returns a CString
/// that the caller must free with `dql_free_string`.
unsafe fn set_error(error_out: *mut *mut c_char, msg: &str) {
    if !error_out.is_null() {
        match CString::new(msg) {
            Ok(cs) => *error_out = cs.into_raw(),
            // If the message itself contains a null byte, truncate.
            Err(_) => {
                let sanitized = msg.replace('\0', "");
                if let Ok(cs) = CString::new(sanitized) {
                    *error_out = cs.into_raw();
                }
            }
        }
    }
}

/// A C string read as DelightQL source: its bytes up to the terminating
/// NUL, admitted as source text. A malformed sequence refuses the whole
/// input, rendered as every other refusal this library reports.
fn source_text(source: &CStr, input: &str) -> Result<String, String> {
    delightql_types::source::text(source.to_bytes().to_vec(), input).map_err(|refused| {
        delightql_core::api::ApiError::from(delightql_types::DelightQLError::from(refused))
            .to_string()
    })
}

// ---------------------------------------------------------------------------
// dql_open / dql_open_with
// ---------------------------------------------------------------------------

/// Open a DQL handle on the database at `db_path`, stating nothing else:
/// `dql_open_with` with only `db` given.
///
/// On success returns a non-null handle. On failure returns null and
/// writes a message into `*error_out` (free with `dql_free_string`).
#[no_mangle]
pub unsafe extern "C" fn dql_open(
    db_path: *const c_char,
    error_out: *mut *mut c_char,
) -> *mut DqlCabiHandle {
    let options = DqlOpenOptions {
        size: std::mem::size_of::<DqlOpenOptions>(),
        db: db_path,
        dialect: std::ptr::null(),
        adapter_dir: std::ptr::null(),
    };
    dql_open_with(&options, error_out)
}

/// Open a DQL handle as `options` says: the database to mount as `main`
/// and where this handle's adapters are. Each handle is configured on its
/// own; nothing here is process-wide.
///
/// The database is read as a resource: a SQLite file opens in process, a
/// DuckDB file or a `postgres://` URL through its adapter, which the handle
/// spawns on first use and ends when it is destroyed. A file that does not
/// exist refuses: the library creates no databases. An adapter directory
/// that is not a directory refuses. A stated dialect refuses, a same-engine
/// value included: every statement compiles and runs in the dialect of the
/// connection its reads reach, and alpha has no facility to render for
/// another engine's dialect. The field stays for layout; it grants
/// nothing.
///
/// On success returns a non-null handle. On failure returns null and
/// writes a message into `*error_out` (free with `dql_free_string`).
#[no_mangle]
pub unsafe extern "C" fn dql_open_with(
    options: *const DqlOpenOptions,
    error_out: *mut *mut c_char,
) -> *mut DqlCabiHandle {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }
    if options.is_null() {
        set_error(error_out, "options is null");
        return std::ptr::null_mut();
    }
    let known = std::mem::size_of::<DqlOpenOptions>();
    if (*options).size < known {
        set_error(
            error_out,
            &format!(
                "DqlOpenOptions.size is {}, smaller than the {} bytes this library reads: \
                 the header and the library disagree",
                (*options).size,
                known
            ),
        );
        return std::ptr::null_mut();
    }
    let options = &*options;

    /// A C string option as text; `None` when null.
    unsafe fn text(
        field: &str,
        value: *const c_char,
        error_out: *mut *mut c_char,
    ) -> Result<Option<String>, ()> {
        if value.is_null() {
            return Ok(None);
        }
        match CStr::from_ptr(value).to_str() {
            Ok(s) => Ok(Some(s.to_string())),
            Err(e) => {
                set_error(error_out, &format!("invalid UTF-8 in {field}: {e}"));
                Err(())
            }
        }
    }
    let Ok(db) = text("db", options.db, error_out) else {
        return std::ptr::null_mut();
    };
    let Ok(dialect) = text("dialect", options.dialect, error_out) else {
        return std::ptr::null_mut();
    };
    let Ok(adapter_dir) = text("adapter_dir", options.adapter_dir, error_out) else {
        return std::ptr::null_mut();
    };
    let Some(db) = db else {
        set_error(error_out, "db is null");
        return std::ptr::null_mut();
    };
    open_handle(&db, dialect.as_deref(), adapter_dir.as_deref(), error_out)
}

/// The one opening road under both entry points.
unsafe fn open_handle(
    db: &str,
    dialect: Option<&str>,
    adapter_dir: Option<&str>,
    error_out: *mut *mut c_char,
) -> *mut DqlCabiHandle {
    use delightql_fatboy_relay::{classify, split_schema_fragment, AdapterSearch, Route};

    // The resource decides what is checked. A file is required to exist
    // (the library creates no databases; a missing file would otherwise
    // reach the engine's error road, which has corrupted the heap on an
    // invalid path). A worldly URL is the adapter's to reach. The one
    // thing never accepted is a DQL expression where a resource belongs.
    let (base, _schema) = split_schema_fragment(db);
    let route = match classify(&base, None) {
        Ok(route) => route,
        Err(e) => {
            set_error(error_out, &e.to_string());
            return std::ptr::null_mut();
        }
    };
    match &route {
        Route::Sqlite(path) | Route::DuckdbFatboy(path) => {
            if path.contains('!') {
                set_error(
                    error_out,
                    "db contains '!' — expected a file path, not a DQL expression",
                );
                return std::ptr::null_mut();
            }
            if !std::path::Path::new(path).exists() {
                set_error(error_out, &format!("database file does not exist: {}", path));
                return std::ptr::null_mut();
            }
        }
        Route::PostgresFatboy { .. } => {}
        Route::Siso { .. } => {
            set_error(
                error_out,
                "delightql-siso:// names a pipe coprocess, a mechanism of the dql command; \
                 the library has none. Mount the Postgres or DuckDB resource directly.",
            );
            return std::ptr::null_mut();
        }
    }
    // Only the embedding process knows its working directory, and it may
    // change it after this call, so the library reads it once, here: it is
    // the session's base directory for relative resources, and the
    // directory a relative adapter pin is bound to before the pin is
    // validated or stored. A pin bound at spawn would follow the later
    // directory, where the adapter is a different program or none.
    let opened_from = std::env::current_dir().ok();
    let search = match adapter_dir {
        None => AdapterSearch::Ambient,
        Some(dir) => {
            let dir = std::path::Path::new(dir);
            let search = match &opened_from {
                Some(base) => AdapterSearch::pinned_in(base, dir),
                None if dir.is_absolute() => AdapterSearch::Directory(dir.to_path_buf()),
                None => {
                    set_error(
                        error_out,
                        &format!(
                            "adapter_dir is relative ({}) and the working directory \
                             cannot be read; state an absolute directory",
                            dir.display()
                        ),
                    );
                    return std::ptr::null_mut();
                }
            };
            let bound = search.pin().expect("a pinned search names its directory");
            if !bound.is_dir() {
                set_error(
                    error_out,
                    &format!("adapter_dir is not a directory: {}", bound.display()),
                );
                return std::ptr::null_mut();
            }
            search
        }
    };

    // The session's own SQLite boots through the API-level factory; the
    // types-level factory powers mount!/import! of the user's resources,
    // each finding its adapter as this handle says.
    let factory = Box::new(factory::CabiConnectionFactory::new(search.clone()));
    let mount_factory = Box::new(factory::CabiConnectionFactory::new(search));
    // A stated dialect governs nothing: execution takes each connection's
    // own, and no road renders for a dialect no connection speaks. It is
    // refused rather than silently ignored, whatever its value.
    if let Some(dialect) = dialect {
        set_error(
            error_out,
            &format!(
                "the dialect option ('{dialect}') is retired: a statement compiles and runs in the dialect \
                 of the connection its reads reach, and forced-dialect transpilation is not an alpha \
                 facility — open without it; to see another engine's SQL, open a database of that engine"
            ),
        );
        return std::ptr::null_mut();
    }
    let base_directory = opened_from
        .as_deref()
        .and_then(|dir| dir.to_str().map(str::to_string));
    let boot = api::BootSettings::new().state(api::BASE_DIRECTORY, base_directory.as_deref());
    let mut handle: Box<dyn api::DqlHandle> = match api::open(factory, Some(mount_factory), boot) {
        Ok(h) => h,
        Err(e) => {
            set_error(error_out, &api::ApiError::from(e).to_string());
            return std::ptr::null_mut();
        }
    };

    // Create session (borrows handle).
    let session = match handle.session() {
        Ok(s) => s,
        Err(e) => {
            set_error(error_out, &e.to_string());
            return std::ptr::null_mut();
        }
    };

    // SAFETY: Erase the session lifetime. The session borrows handle, and we
    // guarantee drop order (session field declared before handle field in
    // DqlCabiHandle, so it drops first).
    let session: Box<dyn api::DqlSession + 'static> = std::mem::transmute(session);

    let mut cabi = Box::new(DqlCabiHandle {
        session,
        handle,
        queries: HashMap::new(),
        next_query_id: 1,
    });

    // Send mount! to attach the user database as main.
    ensure_stacksafe();
    let mount_query = format!("mount!(\"{}\", \"main\")(*)", db.replace('"', "\\\""));
    let mount_result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        with_stacksafe(|| {
            cabi.session
                .query(&delightql_cst::prompt_wrap(&mount_query))
        })
    }));
    match mount_result {
        Ok(Ok(result)) => {
            // Close the mount query handle immediately.
            let _ = cabi.session.close(result.handle);
        }
        Ok(Err(e)) => {
            set_error(error_out, &format!("mount failed: {}", e));
            return std::ptr::null_mut();
        }
        Err(_) => {
            set_error(error_out, "mount panicked (internal error)");
            return std::ptr::null_mut();
        }
    }

    Box::into_raw(cabi)
}

// ---------------------------------------------------------------------------
// dql_query
// ---------------------------------------------------------------------------

/// Execute a DQL query. Returns column metadata and a query_id for fetching.
/// `dql` is what a user typed at a prompt: this host writes the prompt wrap.
///
/// On failure, returns a zeroed result and writes `*error_out`.
#[no_mangle]
pub unsafe extern "C" fn dql_query(
    h: *mut DqlCabiHandle,
    dql: *const c_char,
    error_out: *mut *mut c_char,
) -> DqlQueryResult {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }

    let zero = DqlQueryResult {
        query_id: 0,
        columns: std::ptr::null_mut(),
        num_columns: 0,
    };

    if h.is_null() {
        set_error(error_out, "null handle");
        return zero;
    }
    if dql.is_null() {
        set_error(error_out, "query is null");
        return zero;
    }

    let text = match source_text(CStr::from_ptr(dql), "the query") {
        Ok(text) => text,
        Err(refused) => {
            set_error(error_out, &refused);
            return zero;
        }
    };

    let cabi = &mut *h;

    ensure_stacksafe();
    let result = match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        with_stacksafe(|| cabi.session.query(&delightql_cst::prompt_wrap(&text)))
    })) {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            set_error(error_out, &e.to_string());
            return zero;
        }
        Err(_) => {
            set_error(error_out, "query panicked (internal error)");
            return zero;
        }
    };

    // Intern the protocol QueryHandle behind a u64 ID.
    let query_id = cabi.next_query_id;
    cabi.next_query_id += 1;
    cabi.queries.insert(query_id, result.handle);

    // Build column info array.
    let num_columns = result.columns.len();
    let mut col_infos: Vec<DqlColumnInfo> = Vec::with_capacity(num_columns);
    for col in &result.columns {
        let name = CString::new(col.name.as_str()).unwrap_or_default();
        let type_name = CString::new(col.descriptor.as_str()).unwrap_or_default();
        col_infos.push(DqlColumnInfo {
            name: name.into_raw(),
            position: col.position,
            type_name: type_name.into_raw(),
            minted: u8::from(col.naming == delightql_core::api::Naming::Minted),
        });
    }

    let columns_ptr = if num_columns > 0 {
        let ptr = col_infos.as_mut_ptr();
        std::mem::forget(col_infos);
        ptr
    } else {
        std::ptr::null_mut()
    };

    DqlQueryResult {
        query_id,
        columns: columns_ptr,
        num_columns,
    }
}

// ---------------------------------------------------------------------------
// dql_fetch
// ---------------------------------------------------------------------------

/// Fetch up to `count` rows from an open query.
///
/// On failure, returns a zeroed result and writes `*error_out`.
#[no_mangle]
pub unsafe extern "C" fn dql_fetch(
    h: *mut DqlCabiHandle,
    query_id: u64,
    count: u64,
    error_out: *mut *mut c_char,
) -> DqlFetchResult {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }

    let zero = DqlFetchResult {
        cells: std::ptr::null_mut(),
        num_rows: 0,
        num_cols: 0,
        finished: 0,
        _backing: std::ptr::null_mut(),
    };

    if h.is_null() {
        set_error(error_out, "null handle");
        return zero;
    }

    let cabi = &mut *h;

    let qh = match cabi.queries.get(&query_id) {
        Some(qh) => qh,
        None => {
            set_error(error_out, "unknown query_id");
            return zero;
        }
    };

    let result = match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        with_stacksafe(|| cabi.session.fetch(qh, count))
    })) {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            set_error(error_out, &e.to_string());
            return zero;
        }
        Err(_) => {
            set_error(error_out, "fetch panicked (internal error)");
            return zero;
        }
    };

    let num_rows = result.rows.len();
    let num_cols = if num_rows > 0 {
        result.rows[0].len()
    } else {
        0
    };

    // Pack all cell data into one contiguous buffer.
    let mut buffer: Vec<u8> = Vec::new();
    // Offsets: (start, len) for each cell. usize::MAX means NULL.
    let mut offsets: Vec<(usize, usize)> = Vec::with_capacity(num_rows * num_cols);

    for row in &result.rows {
        for cell in row {
            match cell {
                Some(data) => {
                    let start = buffer.len();
                    buffer.extend_from_slice(data);
                    offsets.push((start, data.len()));
                }
                None => {
                    offsets.push((usize::MAX, 0));
                }
            }
        }
    }

    // Build DqlCell array with placeholder pointers (corrected after move into Box).
    let mut cells: Vec<DqlCell> = Vec::with_capacity(offsets.len());
    for &(start, len) in &offsets {
        if start == usize::MAX {
            cells.push(DqlCell {
                data: std::ptr::null(),
                len: 0,
            });
        } else {
            // Placeholder — will be corrected below.
            cells.push(DqlCell {
                data: std::ptr::null(),
                len,
            });
        }
    }

    // Move buffer + cells into a heap-allocated backing so pointers are stable.
    let backing = Box::new(FetchBacking {
        _buffer: buffer,
        _cells: cells,
    });
    let backing_ptr = Box::into_raw(backing);

    // Patch cell data pointers to reference the backing's buffer.
    let buf_ptr = (*backing_ptr)._buffer.as_ptr();
    for (cell, &(start, _)) in (*backing_ptr)._cells.iter_mut().zip(offsets.iter()) {
        if start != usize::MAX {
            cell.data = buf_ptr.add(start);
        }
    }

    let cells_ptr = if (*backing_ptr)._cells.is_empty() {
        std::ptr::null_mut()
    } else {
        (*backing_ptr)._cells.as_mut_ptr()
    };

    DqlFetchResult {
        cells: cells_ptr,
        num_rows,
        num_cols,
        finished: if result.finished { 1 } else { 0 },
        _backing: backing_ptr,
    }
}

// ---------------------------------------------------------------------------
// dql_close_query
// ---------------------------------------------------------------------------

/// Close an open query handle, releasing server-side resources.
///
/// Returns 0 on success, -1 on error.
#[no_mangle]
pub unsafe extern "C" fn dql_close_query(
    h: *mut DqlCabiHandle,
    query_id: u64,
    error_out: *mut *mut c_char,
) -> i32 {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }

    if h.is_null() {
        set_error(error_out, "null handle");
        return -1;
    }

    let cabi = &mut *h;

    let qh = match cabi.queries.remove(&query_id) {
        Some(qh) => qh,
        None => {
            set_error(error_out, "unknown query_id");
            return -1;
        }
    };

    match panic::catch_unwind(panic::AssertUnwindSafe(|| cabi.session.close(qh))) {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => {
            set_error(error_out, &e.to_string());
            -1
        }
        Err(_) => {
            set_error(error_out, "close_query panicked (internal error)");
            -1
        }
    }
}

// ---------------------------------------------------------------------------
// dql_destroy
// ---------------------------------------------------------------------------

/// Destroy the DQL handle, closing the session and database connection.
///
/// After this call, `h` is dangling — do not use it.
#[no_mangle]
pub unsafe extern "C" fn dql_destroy(h: *mut DqlCabiHandle) {
    if !h.is_null() {
        // Box::from_raw reclaims ownership; drop order in DqlCabiHandle
        // ensures session drops before handle.
        let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            let _ = Box::from_raw(h);
        }));
    }
}

// ---------------------------------------------------------------------------
// Free helpers
// ---------------------------------------------------------------------------

/// Free a string previously returned in an `error_out` parameter.
#[no_mangle]
pub unsafe extern "C" fn dql_free_string(s: *mut c_char) {
    if !s.is_null() {
        let _ = CString::from_raw(s);
    }
}

/// Free a DqlQueryResult returned by `dql_query`.
#[no_mangle]
pub unsafe extern "C" fn dql_free_query_result(result: *mut DqlQueryResult) {
    if result.is_null() {
        return;
    }
    let r = &*result;
    if !r.columns.is_null() && r.num_columns > 0 {
        // Free each column name CString.
        let columns = Vec::from_raw_parts(r.columns, r.num_columns, r.num_columns);
        for col in columns {
            if !col.name.is_null() {
                let _ = CString::from_raw(col.name);
            }
            if !col.type_name.is_null() {
                let _ = CString::from_raw(col.type_name);
            }
        }
    }
    // Zero out the struct so double-free is harmless.
    (*result).columns = std::ptr::null_mut();
    (*result).num_columns = 0;
    (*result).query_id = 0;
}

/// Free a DqlFetchResult returned by `dql_fetch`.
#[no_mangle]
pub unsafe extern "C" fn dql_free_fetch_result(result: *mut DqlFetchResult) {
    if result.is_null() {
        return;
    }
    let r = &*result;
    if !r._backing.is_null() {
        let _ = Box::from_raw(r._backing);
    }
    // Zero out the struct so double-free is harmless.
    (*result).cells = std::ptr::null_mut();
    (*result).num_rows = 0;
    (*result).num_cols = 0;
    (*result)._backing = std::ptr::null_mut();
}

// ---------------------------------------------------------------------------
// dql_split_queries
// ---------------------------------------------------------------------------

/// Split DQL source into individual query strings using tree-sitter.
///
/// On success, returns a `DqlSplitResult` with an array of C strings.
/// On failure (parse error, DDL annotation, etc.), returns a zeroed result
/// and writes a message into `*error_out`.
///
/// Free with `dql_free_split_result`.
#[no_mangle]
pub unsafe extern "C" fn dql_split_queries(
    source: *const c_char,
    error_out: *mut *mut c_char,
) -> DqlSplitResult {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }

    let zero = DqlSplitResult {
        queries: std::ptr::null_mut(),
        num_queries: 0,
    };

    if source.is_null() {
        set_error(error_out, "source is null");
        return zero;
    }

    let text = match source_text(CStr::from_ptr(source), "the source") {
        Ok(text) => text,
        Err(refused) => {
            set_error(error_out, &refused);
            return zero;
        }
    };

    let result = panic::catch_unwind(panic::AssertUnwindSafe(|| split_queries_impl(&text)));

    match result {
        Ok(Ok(queries)) => {
            let num = queries.len();
            let array = queries
                .into_iter()
                .map(|q| CString::new(q).unwrap_or_default().into_raw())
                .collect::<Vec<*mut c_char>>();
            let ptr = Box::into_raw(array.into_boxed_slice()) as *mut *mut c_char;
            DqlSplitResult {
                queries: ptr,
                num_queries: num,
            }
        }
        Ok(Err(e)) => {
            set_error(error_out, &e.to_string());
            zero
        }
        Err(_) => {
            set_error(error_out, "split_queries panicked (internal error)");
            zero
        }
    }
}

/// Free a `DqlSplitResult` returned by `dql_split_queries`.
#[no_mangle]
pub unsafe extern "C" fn dql_free_split_result(result: *mut DqlSplitResult) {
    if result.is_null() {
        return;
    }
    let r = &*result;
    if !r.queries.is_null() && r.num_queries > 0 {
        let slice = std::slice::from_raw_parts(r.queries, r.num_queries);
        for &ptr in slice {
            if !ptr.is_null() {
                let _ = CString::from_raw(ptr);
            }
        }
        // Reconstruct the boxed slice and drop it.
        let _ = Box::from_raw(std::slice::from_raw_parts_mut(r.queries, r.num_queries));
    }
    (*result).queries = std::ptr::null_mut();
    (*result).num_queries = 0;
}

// ---------------------------------------------------------------------------
// Result digest
// ---------------------------------------------------------------------------

/// The name of the digest framing `dql_digest_rows` computes: a static
/// NUL-terminated string. Do not free it.
#[no_mangle]
pub extern "C" fn dql_digest_version() -> *const c_char {
    static VERSION: std::sync::OnceLock<CString> = std::sync::OnceLock::new();
    VERSION
        .get_or_init(|| CString::new(delightql_protocol::digest::VERSION).unwrap_or_default())
        .as_ptr()
}

/// The data digest of `num_rows` rows of `num_cols` cells, as lowercase hex.
///
/// The cells are laid out row-major. `cell_lens[i]` is the length of cell `i`,
/// or -1 when the cell is SQL NULL; the present cells' bytes are concatenated,
/// in order, in `data` (`data_len` bytes, which may be null when zero). This
/// is the same digest the CLI's `-f hash` prints and the ball runner pins, so
/// a host passes the bytes it fetched, never a decoding of them.
///
/// On success returns a string to free with `dql_free_string`. On failure
/// returns null and writes `*error_out`.
#[no_mangle]
pub unsafe extern "C" fn dql_digest_rows(
    data: *const u8,
    data_len: usize,
    cell_lens: *const i64,
    num_rows: usize,
    num_cols: usize,
    error_out: *mut *mut c_char,
) -> *mut c_char {
    if !error_out.is_null() {
        *error_out = std::ptr::null_mut();
    }
    let Some(num_cells) = num_rows.checked_mul(num_cols) else {
        set_error(error_out, "num_rows * num_cols overflows");
        return std::ptr::null_mut();
    };
    if (data.is_null() && data_len > 0) || (cell_lens.is_null() && num_cells > 0) {
        set_error(error_out, "null buffer with a nonzero length");
        return std::ptr::null_mut();
    }
    let data: &[u8] = if data_len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(data, data_len)
    };
    let lens: &[i64] = if num_cells == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(cell_lens, num_cells)
    };

    let mut observation = delightql_protocol::digest::Observation::new();
    let mut offset = 0usize;
    for row in lens.chunks(num_cols.max(1)).take(num_rows) {
        let mut cells: Vec<Option<&[u8]>> = Vec::with_capacity(num_cols);
        for &len in row {
            if len < 0 {
                cells.push(None);
                continue;
            }
            let end = match offset.checked_add(len as usize) {
                Some(end) if end <= data.len() => end,
                _ => {
                    set_error(error_out, "cell lengths exceed data_len");
                    return std::ptr::null_mut();
                }
            };
            cells.push(Some(&data[offset..end]));
            offset = end;
        }
        observation.row(cells);
    }
    // A zero-width result still has rows; `chunks` yields none for them.
    if num_cols == 0 {
        for _ in 0..num_rows {
            observation.row([]);
        }
    }
    if offset != data.len() {
        set_error(error_out, "data_len exceeds the cells' lengths");
        return std::ptr::null_mut();
    }
    match CString::new(observation.data().hex()) {
        Ok(hex) => hex.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

// ---------------------------------------------------------------------------
// Tree-sitter query splitting (internal)
// ---------------------------------------------------------------------------

/// The one splitter, reached through the core's public API.
fn split_queries_impl(source: &str) -> Result<Vec<String>, String> {
    delightql_core::api::split_queries(source)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;


    #[test]
    fn round_trip_open_query_fetch_close_destroy() {
        // Self-contained fixture.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("roundtrip.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (user_id INTEGER, name TEXT, age INTEGER);
             INSERT INTO users VALUES (1, 'ada', 36), (2, 'alan', 41);",
        )
        .unwrap();
        drop(conn);
        let db_path = CString::new(path.to_str().unwrap()).unwrap();

        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();

            // Open
            let h = dql_open(db_path.as_ptr(), &mut err);
            if h.is_null() {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                panic!("dql_open failed: {}", msg);
            }

            // Query
            let query = CString::new("users(*)").unwrap();
            let qr = dql_query(h, query.as_ptr(), &mut err);
            if qr.query_id == 0 {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                dql_destroy(h);
                panic!("dql_query failed: {}", msg);
            }
            assert!(qr.num_columns > 0, "expected at least one column");

            // Fetch
            let fr = dql_fetch(h, qr.query_id, 100, &mut err);
            if !err.is_null() {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                dql_free_query_result(&qr as *const _ as *mut _);
                dql_destroy(h);
                panic!("dql_fetch failed: {}", msg);
            }
            assert!(fr.num_rows > 0, "expected at least one row");

            // Close query
            let rc = dql_close_query(h, qr.query_id, &mut err);
            assert_eq!(rc, 0, "dql_close_query failed");

            // Free results
            dql_free_fetch_result(&fr as *const _ as *mut _);
            dql_free_query_result(&qr as *const _ as *mut _);

            // Destroy
            dql_destroy(h);
        }
    }

    /// Open through `dql_open_with` with the given options, each `None`
    /// a null pointer. Answers the handle, or the error text.
    unsafe fn open_with(
        db: &str,
        dialect: Option<&str>,
        adapter_dir: Option<&str>,
    ) -> Result<*mut DqlCabiHandle, String> {
        let db = CString::new(db).unwrap();
        let dialect = dialect.map(|d| CString::new(d).unwrap());
        let adapter_dir = adapter_dir.map(|d| CString::new(d).unwrap());
        let options = DqlOpenOptions {
            size: std::mem::size_of::<DqlOpenOptions>(),
            db: db.as_ptr(),
            dialect: dialect.as_ref().map_or(std::ptr::null(), |d| d.as_ptr()),
            adapter_dir: adapter_dir.as_ref().map_or(std::ptr::null(), |d| d.as_ptr()),
        };
        let mut err: *mut c_char = std::ptr::null_mut();
        let h = dql_open_with(&options, &mut err);
        if h.is_null() {
            let msg = CStr::from_ptr(err).to_string_lossy().to_string();
            dql_free_string(err);
            return Err(msg);
        }
        assert!(err.is_null());
        Ok(h)
    }

    /// Run one query to completion: the column names and every row, each
    /// cell its text or `None` for NULL.
    unsafe fn run(h: *mut DqlCabiHandle, dql: &str) -> Result<(Vec<String>, Vec<Vec<Option<String>>>), String> {
        let query = CString::new(dql).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let qr = dql_query(h, query.as_ptr(), &mut err);
        if qr.query_id == 0 {
            let msg = CStr::from_ptr(err).to_string_lossy().to_string();
            dql_free_string(err);
            return Err(msg);
        }
        let columns: Vec<String> = (0..qr.num_columns)
            .map(|i| CStr::from_ptr((*qr.columns.add(i)).name).to_string_lossy().to_string())
            .collect();
        let mut rows = Vec::new();
        loop {
            let fr = dql_fetch(h, qr.query_id, 64, &mut err);
            if !err.is_null() {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                dql_free_query_result(&qr as *const _ as *mut _);
                return Err(msg);
            }
            for r in 0..fr.num_rows {
                let mut row = Vec::new();
                for c in 0..fr.num_cols {
                    let cell = &*fr.cells.add(r * fr.num_cols + c);
                    row.push(if cell.data.is_null() {
                        None
                    } else {
                        Some(
                            String::from_utf8_lossy(std::slice::from_raw_parts(cell.data, cell.len))
                                .to_string(),
                        )
                    });
                }
                rows.push(row);
            }
            let finished = fr.finished != 0;
            dql_free_fetch_result(&fr as *const _ as *mut _);
            if finished {
                break;
            }
        }
        let _ = dql_close_query(h, qr.query_id, &mut err);
        dql_free_query_result(&qr as *const _ as *mut _);
        Ok((columns, rows))
    }

    fn sqlite_fixture(dir: &std::path::Path) -> String {
        let path = dir.join("fixture.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (user_id INTEGER, name TEXT);
             INSERT INTO users VALUES (1, 'ada'), (2, 'alan');",
        )
        .unwrap();
        path.to_str().unwrap().to_string()
    }

    /// The options-bearing open refuses a stated dialect, known or not and
    /// the connection's own engine included, before any connection exists:
    /// a statement runs in its connection's dialect, and no third argument
    /// of `sys::execution.compile` renders for another. `dql_open` is the
    /// same road with nothing stated.
    #[test]
    fn open_with_refuses_a_stated_dialect() {
        let dir = tempfile::tempdir().unwrap();
        let db = sqlite_fixture(dir.path());
        unsafe {
            for stated in ["sqlite", "duckdb", "oracle"] {
                let refused = open_with(&db, Some(stated), None)
                    .err()
                    .expect("a stated dialect refuses");
                assert!(
                    refused.contains("dialect") && refused.contains("retired"),
                    "{refused}"
                );
                assert!(!refused.contains("sys::execution.compile"), "{refused}");
            }

            let h = open_with(&db, None, None).expect("nothing stated opens");
            let (columns, rows) = run(h, "users(*) |> #(user_id)").unwrap();
            assert_eq!(columns, vec!["user_id", "name"]);
            assert_eq!(rows.len(), 2);
            let (_, rendered) = run(
                h,
                "sys::execution.compile(\"sql\", \"users(*) |> (name)\") |> (representation)",
            )
            .expect("the connection's own rendering answers");
            assert_eq!(rendered.len(), 1);
            assert!(
                rendered[0][0].as_deref().unwrap_or("").contains("SELECT"),
                "{rendered:?}"
            );
            let refused = run(
                h,
                "sys::execution.compile(\"sql\", \"users(*) |> (name)\", \"duckdb\") |> (representation)",
            )
            .err()
            .expect("the retired third argument refuses");
            assert!(
                refused.contains("retired") && refused.contains("third argument"),
                "{refused}"
            );
            dql_destroy(h);
        }
    }

    /// An adapter directory is a hard pin for the handle; one that is not a
    /// directory refuses at open, before anything is mounted.
    #[test]
    fn open_with_refuses_an_adapter_directory_that_is_not_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = sqlite_fixture(dir.path());
        let missing = dir.path().join("no-such-dir");
        unsafe {
            let refused = open_with(&db, None, Some(missing.to_str().unwrap()))
                .err()
                .expect("a missing adapter directory refuses");
            assert!(refused.contains("adapter_dir is not a directory"), "{refused}");
            // A real directory is accepted even when a SQLite handle never
            // needs an adapter.
            let h = open_with(&db, None, Some(dir.path().to_str().unwrap())).expect("opens");
            dql_destroy(h);
        }
    }

    /// A file URL opens the file its decoded path names. With a file
    /// carrying the encoded spelling also present, the URL opens the
    /// intended one and never the other; the plain spelling of the other,
    /// which is not decoded, opens it.
    #[test]
    fn a_file_url_opens_the_database_its_decoded_path_names() {
        let dir = tempfile::tempdir().unwrap();
        let intended = dir.path().join("has space.db");
        let decoy = dir.path().join("has%20space.db");
        for (path, table) in [(&intended, "witness"), (&decoy, "decoy")] {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE {table}(x INTEGER); INSERT INTO {table} VALUES (1);"
            ))
            .unwrap();
        }
        let mut spelled = intended
            .display()
            .to_string()
            .replace('\\', "/")
            .replace(' ', "%20");
        if !spelled.starts_with('/') {
            spelled.insert(0, '/');
        }
        let url = format!("file://{spelled}");
        unsafe {
            let h = open_with(&url, None, None).expect("the URL opens the file it names");
            let (_, rows) = run(h, "witness(*)").expect("the intended database answers");
            assert_eq!(rows, vec![vec![Some("1".into())]]);
            assert!(run(h, "decoy(*)").is_err(), "the encoded spelling's file is not what opened");
            dql_destroy(h);

            let h = open_with(decoy.to_str().unwrap(), None, None)
                .expect("a plain path is a file name as written");
            assert!(run(h, "decoy(*)").is_ok());
            dql_destroy(h);
        }
    }

    /// A relative adapter pin is bound to the directory the handle was
    /// opened from, once: after the embedding process changes directory, a
    /// mount on the handle still spawns from the directory validated at
    /// open, and two handles opened from two directories keep two. The
    /// adapter here is a shell script that records where it ran from and
    /// exits before the handshake; no engine is involved.
    #[cfg(unix)]
    #[test]
    fn a_relative_adapter_pin_is_bound_where_the_handle_was_opened() {
        use std::os::unix::fs::PermissionsExt;
        /// Puts the process back where it was, panic or not.
        struct Cwd(std::path::PathBuf);
        impl Drop for Cwd {
            fn drop(&mut self) {
                let _ = std::env::set_current_dir(&self.0);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = sqlite_fixture(dir.path());
        let name = delightql_fatboy_relay::fatboy_name("postgres");
        let exe = |side: &str| dir.path().join(side).join("adapters").join(&name);
        for side in ["A", "B"] {
            std::fs::create_dir_all(exe(side).parent().unwrap()).unwrap();
            std::fs::write(&exe(side), "#!/bin/sh\nprintf '%s' \"$0\" > \"$(dirname \"$0\")/spawned\"\n")
                .unwrap();
            std::fs::set_permissions(&exe(side), std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let spawned = |side: &str| {
            std::fs::read_to_string(exe(side).with_file_name("spawned")).ok()
        };
        let _restore = Cwd(std::env::current_dir().unwrap());
        unsafe {
            std::env::set_current_dir(dir.path().join("A")).unwrap();
            let from_a = open_with(&db, None, Some("./adapters")).expect("a relative pin that exists opens");
            std::env::set_current_dir(dir.path().join("B")).unwrap();
            let from_b = open_with(&db, None, Some("./adapters")).expect("opens from B too");
            // Neither handle's directory: a pin resolved now would miss.
            std::env::set_current_dir(dir.path()).unwrap();

            let mount = r#"mount!("postgres:///nowhere", "pg")(*)"#;
            run(from_a, mount).err().expect("the stand-in adapter is no protocol peer");
            assert_eq!(spawned("A").as_deref(), exe("A").to_str(), "A's handle spawned A's adapter");
            assert_eq!(spawned("B"), None);
            run(from_b, mount).err().expect("the stand-in adapter is no protocol peer");
            assert_eq!(spawned("B").as_deref(), exe("B").to_str(), "B's handle spawned B's adapter");
            dql_destroy(from_a);
            dql_destroy(from_b);

            // Validation is of the bound directory, named in the refusal.
            let refused = open_with(&db, None, Some("./adapters"))
                .err()
                .expect("no adapters here");
            assert!(refused.contains("adapter_dir is not a directory"), "{refused}");
            assert!(refused.contains(dir.path().to_str().unwrap()), "{refused}");
        }
    }

    /// The library has no pipe coprocess: a siso locator refuses and says
    /// whose mechanism it is.
    #[test]
    fn open_with_a_siso_locator_refuses_in_the_library() {
        unsafe {
            let refused = open_with("delightql-siso://osqueryi", None, None)
                .err()
                .expect("siso refuses");
            assert!(refused.contains("dql command"), "{refused}");
        }
    }

    /// An options block smaller than this library's refuses: header and
    /// library disagree.
    #[test]
    fn open_with_refuses_a_smaller_options_block() {
        let db = CString::new("x.db").unwrap();
        let options = DqlOpenOptions {
            size: std::mem::size_of::<usize>(),
            db: db.as_ptr(),
            dialect: std::ptr::null(),
            adapter_dir: std::ptr::null(),
        };
        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let h = dql_open_with(&options, &mut err);
            assert!(h.is_null());
            let msg = CStr::from_ptr(err).to_string_lossy().to_string();
            dql_free_string(err);
            assert!(msg.contains("DqlOpenOptions.size"), "{msg}");
        }
    }

    // ── DuckDB through the adapter ────────────────────────────────────────
    //
    // Optional local checks, ignored by default so a run without the
    // adapter counts them as ignored, never as passed:
    //
    //   DQL_FATBOY_DIR=<dir holding dql-fatboy-duckdb> \
    //     cargo test -p delightql-cabi --lib -- --include-ignored
    //
    // (`cargo build -p delightql-duckdb` writes the adapter.) Included
    // without the directory, each fails and says so. This unit lane does
    // not validate the separately installed library and adapter packages.

    /// The DuckDB lane runs one test at a time: the child-process count it
    /// asserts is the whole test process's, so two handles in two tests at
    /// once would be counted together.
    static DUCKDB_LANE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// The adapter directory an included adapter test runs against. Absent,
    /// the test fails by name: it was asked for and did not run.
    fn adapter_dir(test: &str) -> String {
        let Ok(dir) = std::env::var("DQL_FATBOY_DIR") else {
            panic!("{test}: DQL_FATBOY_DIR is unset; this adapter witness cannot run");
        };
        let adapter = std::path::Path::new(&dir).join(delightql_fatboy_relay::fatboy_name("duckdb"));
        assert!(adapter.is_file(), "{test}: no dql-fatboy-duckdb in DQL_FATBOY_DIR={dir}");
        dir
    }

    /// A copy of the committed DuckDB fixture: probe(id, label, big,
    /// missing), three rows, an integer past 2^53 and NULLs among them.
    fn duckdb_fixture(dir: &std::path::Path) -> String {
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../new_test_suite/databases/probe.duckdb");
        let path = dir.join("probe.duckdb");
        std::fs::copy(&source, &path).expect("the committed DuckDB fixture");
        path.to_str().unwrap().to_string()
    }

    /// The adapter children of this process, by name: the processes the
    /// handle spawned and must have ended when it is destroyed.
    #[cfg(target_os = "linux")]
    fn adapter_children() -> Vec<u32> {
        let me = std::process::id();
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else { continue };
            let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else { continue };
            // `pid (comm) state ppid ...`; comm may hold spaces, so split at
            // the last ')'.
            let Some(close) = stat.rfind(')') else { continue };
            let comm = &stat[stat.find('(').map_or(0, |i| i + 1)..close];
            let ppid: u32 = stat[close + 1..]
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            if ppid == me && comm.starts_with("dql-fatboy-duck") {
                found.push(pid);
            }
        }
        found
    }

    /// A DuckDB `main` answers through the adapter with NO dialect stated:
    /// the handle's one mount speaks DuckDB and the session's own SQLite
    /// does not vote. Cells reach the caller as the adapter's text, the
    /// integer past 2^53 exact; a DuckDB NULL arrives absent, as SQL NULL
    /// does on every other road. Destroying the handle ends the adapter it
    /// spawned.
    #[test]
    #[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
    fn duckdb_main_answers_through_the_adapter_and_its_child_ends_with_the_handle() {
        let _lane = DUCKDB_LANE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let adapters =
            adapter_dir("duckdb_main_answers_through_the_adapter_and_its_child_ends_with_the_handle");
        let dir = tempfile::tempdir().unwrap();
        let db = duckdb_fixture(dir.path());
        unsafe {
            let h = open_with(&db, None, Some(&adapters)).expect("a DuckDB main opens unstated");
            let (columns, rows) = run(h, "probe(*) |> #(id)").expect("the probe answers");
            assert_eq!(columns, vec!["id", "label", "big", "missing"]);
            assert_eq!(
                rows,
                vec![
                    vec![Some("1".into()), Some("alpha".into()), Some("9007199254740993".into()), None],
                    vec![Some("2".into()), Some("beta".into()), Some("-9223372036854775808".into()), Some("7".into())],
                    vec![Some("3".into()), None, Some("0".into()), None],
                ]
            );
            #[cfg(target_os = "linux")]
            assert_eq!(adapter_children().len(), 1, "one adapter child serves the handle");
            dql_destroy(h);
            #[cfg(target_os = "linux")]
            {
                // The transport reaps the child on drop; give the kernel a
                // moment to retire the process entry.
                let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while !adapter_children().is_empty() && std::time::Instant::now() < until {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                assert!(adapter_children().is_empty(), "no adapter child outlives its handle");
            }
        }
    }

    /// One statement's columns, each `(name, type_name)`, and its cells as
    /// `dql_fetch` hands them over: the bytes at `data` for `len`, or `None`
    /// for a null `data`.
    #[allow(clippy::type_complexity)]
    unsafe fn run_raw(
        h: *mut DqlCabiHandle,
        dql: &str,
    ) -> Result<(Vec<(String, String)>, Vec<Vec<Option<Vec<u8>>>>), String> {
        let query = CString::new(dql).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let qr = dql_query(h, query.as_ptr(), &mut err);
        if qr.query_id == 0 {
            let msg = CStr::from_ptr(err).to_string_lossy().to_string();
            dql_free_string(err);
            return Err(msg);
        }
        let columns = (0..qr.num_columns)
            .map(|i| {
                let column = &*qr.columns.add(i);
                (
                    CStr::from_ptr(column.name).to_string_lossy().to_string(),
                    CStr::from_ptr(column.type_name)
                        .to_string_lossy()
                        .to_string(),
                )
            })
            .collect();
        let mut rows = Vec::new();
        loop {
            let fr = dql_fetch(h, qr.query_id, 64, &mut err);
            if !err.is_null() {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                dql_free_query_result(&qr as *const _ as *mut _);
                return Err(msg);
            }
            for r in 0..fr.num_rows {
                let row = (0..fr.num_cols)
                    .map(|c| {
                        let cell = &*fr.cells.add(r * fr.num_cols + c);
                        (!cell.data.is_null())
                            .then(|| std::slice::from_raw_parts(cell.data, cell.len).to_vec())
                    })
                    .collect();
                rows.push(row);
            }
            let finished = fr.finished != 0;
            dql_free_fetch_result(&fr as *const _ as *mut _);
            if finished {
                break;
            }
        }
        let _ = dql_close_query(h, qr.query_id, &mut err);
        dql_free_query_result(&qr as *const _ as *mut _);
        Ok((columns, rows))
    }

    /// A DuckDB `main`'s cells reach `dql_fetch` as the adapter sent them:
    /// absence, the empty BLOB, the bytes spelling NULL, UTF-8, an embedded
    /// NUL, and bytes that are not UTF-8 — `00 01 FF`, `00 01 FE` and
    /// `00 01 EF BF BD` stay three values, `FF` and `C3` two. Each column's
    /// `type_name` is the descriptor the adapter stated, which for DuckDB is
    /// none: the empty string, not one chosen for it.
    #[test]
    #[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
    fn duckdb_cells_reach_dql_fetch_as_the_adapter_sent_them() {
        let _lane = DUCKDB_LANE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let adapters = adapter_dir("duckdb_cells_reach_dql_fetch_as_the_adapter_sent_them");
        let dir = tempfile::tempdir().unwrap();
        let db = duckdb_fixture(dir.path());
        let witnesses: [(&str, Option<&[u8]>); 10] = [
            ("w01", None),
            ("w02", Some(b"")),
            ("w03", Some(b"NULL")),
            ("w04", Some("h\u{e9}llo".as_bytes())),
            ("w05", Some(&[0x61, 0x00, 0x62])),
            ("w06", Some(&[0x00, 0x01, 0xff])),
            ("w07", Some(&[0x00, 0x01, 0xfe])),
            ("w08", Some(&[0x00, 0x01, 0xef, 0xbf, 0xbd])),
            ("w09", Some(&[0xff])),
            ("w10", Some(&[0xc3])),
        ];
        let grid = witnesses
            .iter()
            .map(|(k, cell)| match cell {
                None => format!("\"{k}\", null"),
                Some(bytes) => {
                    let hex: String = bytes.iter().map(|b| format!("{b:02X}")).collect();
                    format!("\"{k}\", \"{hex}\"")
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        unsafe {
            let h = open_with(&db, None, Some(&adapters)).expect("a DuckDB main opens");
            let (columns, rows) = run_raw(
                h,
                &format!("_(k, h ---- {grid}) |> (k, unhex:(h) as v) |> #(k)"),
            )
            .expect("the witnesses answer");
            assert_eq!(
                columns,
                vec![
                    ("k".to_string(), String::new()),
                    ("v".to_string(), String::new())
                ]
            );
            let expected: Vec<Vec<Option<Vec<u8>>>> = witnesses
                .iter()
                .map(|(k, cell)| vec![Some(k.as_bytes().to_vec()), cell.map(<[u8]>::to_vec)])
                .collect();
            assert_eq!(rows, expected);
            dql_destroy(h);
        }
    }

    /// Two handles in one process are configured independently: one pinned
    /// to a directory without the adapter refuses, naming the adapter and
    /// the directory it was given, while the other answers.
    #[test]
    #[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
    fn two_handles_find_their_adapters_independently() {
        let _lane = DUCKDB_LANE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let adapters = adapter_dir("two_handles_find_their_adapters_independently");
        let dir = tempfile::tempdir().unwrap();
        let db = duckdb_fixture(dir.path());
        let empty = dir.path().join("no-adapters");
        std::fs::create_dir(&empty).unwrap();
        unsafe {
            let refused = open_with(&db, None, Some(empty.to_str().unwrap()))
                .err()
                .expect("a handle pinned to an empty directory refuses");
            assert!(refused.contains("dql-fatboy-duckdb"), "{refused}");
            assert!(refused.contains("this handle was opened with"), "{refused}");
            assert!(refused.contains(empty.to_str().unwrap()), "{refused}");
            let h = open_with(&db, None, Some(&adapters)).expect("the other handle answers");
            let (_, rows) = run(h, "probe(*) |> #(id) |> (label)").unwrap();
            assert_eq!(rows.len(), 3);
            dql_destroy(h);
        }
    }

    /// SQLite TEXT need not be UTF-8: a stored TEXT cell reaches
    /// `dql_fetch` as its bytes, still described as TEXT — in the first
    /// row and in a row the relay reads in a later batch — and the handle
    /// that read it answers the next statement.
    #[test]
    fn sqlite_text_that_is_not_utf8_reaches_dql_fetch_as_its_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("text.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE tt(t TEXT);
             INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT)), (NULL), (''), (CAST(x'c3' AS TEXT));
             CREATE TABLE deep(n INTEGER, t TEXT);
             WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1500)
             INSERT INTO deep SELECT n, CASE WHEN n = 1500 THEN CAST(x'00fe' AS TEXT) ELSE 'ok' END FROM s;",
        )
        .unwrap();
        drop(conn);
        unsafe {
            let h = open_with(path.to_str().unwrap(), None, None).expect("the database opens");
            let (columns, rows) = run_raw(h, "tt(*)").expect("the TEXT cells answer");
            assert_eq!(columns, vec![("t".to_string(), "TEXT".to_string())]);
            assert_eq!(
                rows,
                vec![
                    vec![Some(vec![0x00, 0x01, 0xff])],
                    vec![None],
                    vec![Some(vec![])],
                    vec![Some(vec![0xc3])],
                ]
            );
            let (_, rows) = run_raw(h, "deep(*) |> (t)").expect("the whole column answers");
            assert_eq!(rows.len(), 1500);
            assert_eq!(rows[1499], vec![Some(vec![0x00, 0xfe])]);
            let (_, rows) = run_raw(h, "_(x ---- 7)").expect("the handle answers on");
            assert_eq!(rows, vec![vec![Some(b"7".to_vec())]]);
            dql_destroy(h);
        }
    }

    /// `dql_query`'s bytes are source: a malformed sequence refuses the
    /// whole query under `parse/encoding`, naming where it starts, and
    /// nothing in it runs — each byte sits in a string an insert would
    /// write, so a replacing decoder would have run it. The handle answers
    /// on; a written U+FFFD is an ordinary character and is inserted.
    #[test]
    fn a_query_that_is_not_utf8_refuses_and_runs_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t(x TEXT);")
            .unwrap();
        let insert = |inside: &[u8]| -> CString {
            let mut text = b"_(x @ \"a".to_vec();
            text.extend_from_slice(inside);
            text.extend_from_slice(b"b\") |> insert!(t(*))(*)");
            CString::new(text).unwrap()
        };
        unsafe {
            let h = open_with(path.to_str().unwrap(), None, None).expect("the database opens");
            for (inside, at) in [
                (&b"\x80"[..], "0x80 at byte offset 8 (line 1, column 9)"),
                (&b"\xff"[..], "0xFF at byte offset 8 (line 1, column 9)"),
                (
                    &b"\xe2\x82"[..],
                    "0xE2 0x82 at byte offset 8 (line 1, column 9)",
                ),
                (&b"\n\xc3"[..], "0xC3 at byte offset 9 (line 2, column 1)"),
            ] {
                let query = insert(inside);
                let mut err: *mut c_char = std::ptr::null_mut();
                let qr = dql_query(h, query.as_ptr(), &mut err);
                assert_eq!(qr.query_id, 0, "{inside:?} must refuse");
                let message = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                assert!(
                    message.starts_with("[delightql-error://parse/encoding] Syntax: Parse error: the query is not UTF-8: "),
                    "{message}"
                );
                assert!(message.contains(at), "{inside:?}: {message}");
            }
            let (_, rows) = run_raw(h, "t(*)").expect("the handle answers on");
            assert!(rows.is_empty(), "nothing in a refused query ran: {rows:?}");
            run_raw(h, "_(x @ \"a\u{FFFD}b\") |> insert!(t(*))(*)")
                .expect("a written U+FFFD is text");
            let (_, rows) = run_raw(h, "t(*)").unwrap();
            assert_eq!(rows, vec![vec![Some("a\u{FFFD}b".as_bytes().to_vec())]]);
            let mut err: *mut c_char = std::ptr::null_mut();
            let qr = dql_query(h, std::ptr::null(), &mut err);
            assert_eq!(qr.query_id, 0);
            assert_eq!(CStr::from_ptr(err).to_str().unwrap(), "query is null");
            dql_free_string(err);
            dql_destroy(h);
        }
        let split = CString::new(b"_(x ---- 1)\n_(y ---- \"\xff\")".to_vec()).unwrap();
        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let result = dql_split_queries(split.as_ptr(), &mut err);
            assert_eq!(result.num_queries, 0);
            let message = CStr::from_ptr(err).to_string_lossy().to_string();
            dql_free_string(err);
            assert!(
                message.contains("parse/encoding")
                    && message.contains(
                        "the source is not UTF-8: 0xFF at byte offset 22 (line 2, column 11)"
                    ),
                "{message}"
            );
        }
    }

    #[test]
    fn open_schemaless_valid_db_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        // A VALID SQLite database with no tables. A bare rusqlite open
        // leaves a 0-byte file, which mount! REFUSES (mount! is
        // attach-only and rejects missing/empty/invalid files) — write
        // the header so the file is a real database, the same way
        // mount_new! provisions one.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA user_version = 1;").unwrap();
        drop(conn);
        let db_path = CString::new(path.to_str().unwrap()).unwrap();

        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let h = dql_open(db_path.as_ptr(), &mut err);
            if h.is_null() {
                let msg = CStr::from_ptr(err).to_string_lossy().to_string();
                dql_free_string(err);
                panic!("dql_open failed on valid schemaless db: {}", msg);
            }
            dql_destroy(h);
        }
    }

    #[test]
    fn open_zero_byte_file_refuses() {
        // A 0-byte file is not a database; mount! (via dql_open) refuses it.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.db");
        rusqlite::Connection::open(&path).unwrap();
        let db_path = CString::new(path.to_str().unwrap()).unwrap();

        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let h = dql_open(db_path.as_ptr(), &mut err);
            assert!(h.is_null(), "0-byte file must refuse to mount");
            assert!(!err.is_null());
            dql_free_string(err);
        }
    }

    /// Every committed vector, marshalled the way a host marshals fetched
    /// cells, answers the shared digest's value.
    #[test]
    fn digest_rows_answers_the_committed_vectors() {
        let doc: serde_json::Value = serde_json::from_str(include_str!(
            "../../delightql-protocol/src/digest/vectors.json"
        ))
        .unwrap();
        unsafe {
            let version = CStr::from_ptr(dql_digest_version()).to_str().unwrap();
            assert_eq!(version, doc["version"]);
        }
        for vector in doc["vectors"].as_array().unwrap() {
            let rows = vector["rows"].as_array().unwrap();
            let num_cols = vector["heading"].as_array().unwrap().len();
            let mut data = Vec::new();
            let mut lens = Vec::new();
            for row in rows {
                for cell in row.as_array().unwrap() {
                    match cell.as_str() {
                        None => lens.push(-1i64),
                        Some(hex) => {
                            let bytes: Vec<u8> = (0..hex.len())
                                .step_by(2)
                                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                                .collect();
                            lens.push(bytes.len() as i64);
                            data.extend(bytes);
                        }
                    }
                }
            }
            unsafe {
                let mut err: *mut c_char = std::ptr::null_mut();
                let hex = dql_digest_rows(
                    data.as_ptr(),
                    data.len(),
                    lens.as_ptr(),
                    rows.len(),
                    num_cols,
                    &mut err,
                );
                assert!(!hex.is_null(), "{}", vector["name"]);
                assert_eq!(
                    CStr::from_ptr(hex).to_str().unwrap(),
                    vector["data"],
                    "{}",
                    vector["name"]
                );
                dql_free_string(hex);
            }
        }
    }

    #[test]
    fn digest_rows_refuses_lengths_that_disagree_with_the_data() {
        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let hex = dql_digest_rows(b"ab".as_ptr(), 2, [3i64].as_ptr(), 1, 1, &mut err);
            assert!(hex.is_null());
            assert!(!err.is_null());
            dql_free_string(err);
            let hex = dql_digest_rows(b"ab".as_ptr(), 2, [1i64].as_ptr(), 1, 1, &mut err);
            assert!(hex.is_null());
            assert!(!err.is_null());
            dql_free_string(err);
        }
    }

    #[test]
    fn null_handle_returns_error() {
        unsafe {
            let mut err: *mut c_char = std::ptr::null_mut();
            let query = CString::new("users(*)").unwrap();
            let qr = dql_query(std::ptr::null_mut(), query.as_ptr(), &mut err);
            assert_eq!(qr.query_id, 0);
            assert!(!err.is_null());
            dql_free_string(err);
        }
    }
}
