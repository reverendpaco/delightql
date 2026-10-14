// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! DelightQL WASM Bridge
//!
//! Provides WebAssembly bindings for DelightQL using the protocol/session API.
//!
//! # Architecture
//!
//! Uses the same API boundary as native builds:
//!   open(factory) → DqlHandle → session() → DqlSession → query/fetch/close
//!
//! The page's database is a SQLite image the page hands in as bytes. The
//! module deserializes it into its own SQLite connection — the same rusqlite
//! build the session catalog runs on — so the page database, the catalog and
//! the native product are served by one SQLite source and configuration.
//! JavaScript supplies bytes in (`init_delightql`, `reset_delightql`) and
//! takes bytes out (`export_database`); it executes no SQL.

// dlmalloc with "global" feature sets itself as the module's one global allocator
// (more robust than wee_alloc for tree-sitter's memory management)

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use delightql_backends::sqlite::error::engine_refusal;
use delightql_backends::sqlite::result;
use delightql_backends::sqlite::{
    engine_error, DynamicSqliteSchema, SqliteConnection, SqliteIntrospector,
};
use delightql_core::api;
use delightql_protocol::{
    resolve_projection, ByteSeq, Cell, ClientTerm, Dimension, Handle, Handler, MetaItem,
    Orientation, Projection, ServerTerm, WireError,
};
use delightql_types::diagnostic::Sqlite;
use delightql_types::{DatabaseConnection, DelightQLError, Result};
use rusqlite::{Connection, MAIN_DB};
use serde::Serialize;
use wasm_bindgen::prelude::*;

// ============================================================================
// The page database: one SQLite connection in the module
// ============================================================================

thread_local! {
    /// The connection the page's database image was deserialized into. Both
    /// factories serve it, so the primary connection and the `main` mount are
    /// one SQLite connection, as the CLI's `--db` is.
    static PAGE_DATABASE: RefCell<Option<Arc<Mutex<Connection>>>> = const { RefCell::new(None) };
}

/// Open a fresh in-memory connection and deserialize `image` into its `main`
/// schema, writable and resizeable. The image is copied into memory SQLite
/// owns; the page's buffer is not referenced afterwards.
fn open_page_database(image: &[u8]) -> Result<Arc<Mutex<Connection>>> {
    let mut connection = Connection::open_in_memory()
        .map_err(|error| engine_error("open the page database connection", error))?;
    connection
        .deserialize_read_exact(MAIN_DB, image, image.len(), false)
        .map_err(|error| engine_error("deserialize the page database image", error))?;
    Ok(Arc::new(Mutex::new(connection)))
}

fn page_database() -> Result<Arc<Mutex<Connection>>> {
    PAGE_DATABASE.with(|page| {
        page.borrow().clone().ok_or_else(|| {
            DelightQLError::from(Sqlite::Engine {
                message: "the page database is not open — call init_delightql(image) first"
                    .to_string(),
            })
        })
    })
}

/// The page connection behind the shared `DatabaseConnection` contract.
fn page_connection(connection: &Arc<Mutex<Connection>>) -> Arc<Mutex<dyn DatabaseConnection>> {
    Arc::new(Mutex::new(SqliteConnection::new(connection.clone())))
}

// ============================================================================
// WasmParty — implements Handler (eager execution, no threads)
// ============================================================================

struct BufferedCursor {
    columns: Vec<String>,
    rows: VecDeque<Vec<Cell>>,
    /// An engine failure met while stepping, after the heading went out: the
    /// native relay answers rows, then the error; so does this cursor.
    pending_error: Option<DelightQLError>,
}

/// The buffered browser party: one SQL statement runs to completion on the
/// module's SQLite and its rows are served from memory. The native relay
/// streams through a worker thread; a browser has no threads, so this party
/// buffers, and otherwise answers as the relay does — the same heading
/// descriptors, the same error identities, the same `affected_rows`
/// synthesis.
pub struct WasmParty {
    connection: Arc<Mutex<Connection>>,
    handles: HashMap<Handle, BufferedCursor>,
    next_handle_id: u64,
}

/// The one projection of a party diagnostic onto the wire.
fn wire(diagnostic: Sqlite) -> ServerTerm {
    ServerTerm::Error(WireError::of(&diagnostic.into()))
}

fn error_term(diagnostic: DelightQLError) -> ServerTerm {
    ServerTerm::Error(WireError::of(&diagnostic))
}

/// Append the DQL-side remedy to an engine message that has one, keeping
/// the identity the engine's code determined (the native relay's `teach`).
fn teach(diagnostic: DelightQLError) -> DelightQLError {
    use delightql_types::diagnostic::{SqliteNative, Target};
    match diagnostic {
        DelightQLError::Target(Target::Sqlite(Sqlite::Native(native))) => {
            let taught = delightql_types::teach_runtime_message(native.message().to_string());
            match SqliteNative::new(native.extended_code(), taught) {
                Some(native) => Sqlite::Native(native).into(),
                None => Sqlite::Native(native).into(),
            }
        }
        DelightQLError::Target(Target::Sqlite(Sqlite::Engine { message })) => Sqlite::Engine {
            message: delightql_types::teach_runtime_message(message),
        }
        .into(),
        other => other,
    }
}

/// An engine refusal as the wire sees it from the native relay.
fn engine_term(error: rusqlite::Error) -> ServerTerm {
    error_term(teach(engine_refusal(error)))
}

/// One statement run to completion: heading, descriptors, rows, and the
/// error that stopped the rows if one did.
struct Answered {
    columns: Vec<String>,
    descriptors: Vec<String>,
    rows: Vec<Vec<Cell>>,
    pending_error: Option<DelightQLError>,
}

fn run_statement(connection: &Connection, sql: &str) -> std::result::Result<Answered, ServerTerm> {
    let mut stmt = connection.prepare(sql).map_err(engine_term)?;

    // DML (INSERT/UPDATE/DELETE without RETURNING) has column_count == 0.
    // Query (SELECT, or DML with RETURNING) has column_count > 0.
    if stmt.column_count() == 0 {
        stmt.execute([]).map_err(engine_term)?;
        let affected = connection.changes();
        return Ok(Answered {
            columns: vec!["affected_rows".to_string()],
            descriptors: vec!["INTEGER".to_string()],
            rows: vec![vec![Some((affected as i64).to_string().into_bytes())]],
            pending_error: None,
        });
    }

    // The native relay's reading, buffered: the same cells and the same
    // descriptor election, so a column is described the same on both hosts.
    let answered = result::answer(&mut stmt).map_err(engine_term)?;
    Ok(Answered {
        columns: answered.columns,
        descriptors: answered.descriptors,
        rows: answered.rows,
        pending_error: answered.stopped.map(|e| teach(engine_refusal(e))),
    })
}

impl WasmParty {
    pub fn new(connection: Arc<Mutex<Connection>>) -> Self {
        WasmParty {
            connection,
            handles: HashMap::new(),
            next_handle_id: 1,
        }
    }

    fn handle_query(&mut self, text: ByteSeq) -> ServerTerm {
        let sql = match String::from_utf8(text) {
            Ok(s) => s,
            Err(e) => {
                return wire(Sqlite::ProtocolText {
                    message: format!("invalid UTF-8: {}", e),
                })
            }
        };

        let conn = match self.connection.lock() {
            Ok(connection) => connection,
            Err(error) => {
                return wire(Sqlite::Engine {
                    message: format!("browser SQLite connection lock was poisoned: {error}"),
                })
            }
        };

        let answered = match run_statement(&conn, &sql) {
            Ok(answered) => answered,
            Err(term) => return term,
        };
        drop(conn);

        let handle_id = self.next_handle_id;
        self.next_handle_id += 1;
        let handle: Handle = format!("wasm{}", handle_id).into_bytes();

        let dimensions: Vec<Dimension> = answered
            .columns
            .iter()
            .zip(answered.descriptors.iter())
            .enumerate()
            .map(|(i, (name, dtype))| Dimension {
                position: (i + 1) as u64,
                name: name.as_bytes().to_vec(),
                descriptor: dtype.as_bytes().to_vec(),
                naming: delightql_protocol::Naming::Authored,
            })
            .collect();

        self.handles.insert(
            handle.clone(),
            BufferedCursor {
                columns: answered.columns,
                rows: answered.rows.into(),
                pending_error: answered.pending_error,
            },
        );

        ServerTerm::Header { handle, dimensions }
    }

    fn handle_fetch(
        &mut self,
        handle: Handle,
        projection: Projection,
        count: u64,
        orientation: Orientation,
    ) -> ServerTerm {
        let state = match self.handles.get_mut(&handle) {
            Some(s) => s,
            None => return wire(Sqlite::UnknownHandle),
        };

        let count = count as usize;
        let n = std::cmp::min(count, state.rows.len());
        if n == 0 {
            return match state.pending_error.take() {
                Some(error) => error_term(error),
                None => ServerTerm::End,
            };
        }

        let rows: Vec<Vec<Cell>> = state.rows.drain(..n).collect();
        let col_indices = resolve_projection(&projection, &state.columns);

        let cells: Vec<Vec<Cell>> = match orientation {
            Orientation::Rows => {
                let mut projected = Vec::with_capacity(rows.len());
                for row in &rows {
                    let mut cells = Vec::with_capacity(col_indices.len());
                    for &column in &col_indices {
                        let Some(cell) = row.get(column) else {
                            return wire(Sqlite::ProtocolText {
                                message: format!(
                                    "cursor row has {} cells but projection requested column {}",
                                    row.len(),
                                    column
                                ),
                            });
                        };
                        cells.push(cell.clone());
                    }
                    projected.push(cells);
                }
                projected
            }
            Orientation::Columns => {
                return wire(Sqlite::Orientation {
                    message: "orientation Columns not supported".to_string(),
                })
            }
        };

        ServerTerm::Data { cells }
    }

    fn handle_stat(&self, handle: Handle) -> ServerTerm {
        if !self.handles.contains_key(&handle) {
            return wire(Sqlite::UnknownHandle);
        }
        ServerTerm::Metadata {
            items: vec![MetaItem::Backend(b"wasm".to_vec(), b"wasm-party".to_vec())],
        }
    }

    fn handle_close(&mut self, handle: Handle) -> ServerTerm {
        if self.handles.remove(&handle).is_some() {
            ServerTerm::Ok { count_hint: 0 }
        } else {
            wire(Sqlite::UnknownHandle)
        }
    }
}

impl Handler for WasmParty {
    fn handle(&mut self, term: ClientTerm) -> ServerTerm {
        match term {
            ClientTerm::Version {
                max_message_size,
                protocol_version,
                lease_ms,
                orientations,
            } => {
                if let Some(refusal) = delightql_protocol::version_refusal(&protocol_version) {
                    return ServerTerm::Error(delightql_protocol::WireError::of(&refusal));
                }
                let supported = vec![Orientation::Rows];
                let agreed: Vec<Orientation> = orientations
                    .iter()
                    .copied()
                    .filter(|o| supported.contains(o))
                    .collect();
                if agreed.is_empty() {
                    wire(Sqlite::Orientation {
                        message: "no common orientation".to_string(),
                    })
                } else {
                    ServerTerm::Version {
                        max_message_size,
                        protocol_version,
                        lease_ms,
                        orientations: agreed,
                    }
                }
            }

            ClientTerm::Query { text } => self.handle_query(text),

            ClientTerm::Fetch {
                handle,
                projection,
                count,
                orientation,
            } => self.handle_fetch(handle, projection, count, orientation),

            ClientTerm::Stat { handle } => self.handle_stat(handle),

            ClientTerm::Close { handle } => self.handle_close(handle),

            ClientTerm::Prepare { .. } => wire(Sqlite::Unimplemented {
                message: "Prepare not implemented in WasmParty".to_string(),
            }),

            ClientTerm::Offer { .. } => wire(Sqlite::Unimplemented {
                message: "Offer not implemented in WasmParty".to_string(),
            }),
        }
    }
}

// ============================================================================
// WasmConnectionFactory — implements api::ConnectionFactory
// ============================================================================

pub struct WasmConnectionFactory;

impl api::ConnectionFactory for WasmConnectionFactory {
    fn create(
        &self,
        _uri: &str,
    ) -> std::result::Result<api::CreatedConnection, delightql_types::DelightQLError> {
        let page = page_database()?;
        let arc = page_connection(&page);

        let handler: Box<dyn Handler + Send> = Box::new(WasmParty::new(page.clone()));

        let handler_factory: Box<dyn Fn() -> Box<dyn Handler + Send> + Send + Sync> = {
            let page = page.clone();
            Box::new(move || Box::new(WasmParty::new(page.clone())) as Box<dyn Handler + Send>)
        };

        Ok(api::CreatedConnection {
            handler,
            handler_factory,
            connection: arc,
            introspector: Box::new(SqliteIntrospector::new(page)),
            db_type: "sqlite".to_string(),
        })
    }
}

// ============================================================================
// The page's database, mounted as `main`
// ============================================================================

/// The locator the page's SQLite database is mounted under. The session
/// catalog starts with an empty `main`; this host fills it with one
/// `mount!`, as the CLI does for `--db`.
const PAGE_DATABASE_LOCATOR: &str = "delightql-browser://page";

/// Answers the page-database locator with components over the page
/// connection; the browser has no other database to mount.
struct WasmMountFactory;

impl delightql_types::ConnectionFactory for WasmMountFactory {
    fn create(
        &self,
        uri: &str,
    ) -> std::result::Result<delightql_types::ConnectionComponents, DelightQLError> {
        if uri != PAGE_DATABASE_LOCATOR {
            return Err(delightql_types::diagnostic::Runtime::Unsupported {
                message: format!(
                    "cannot mount '{uri}': the browser mounts only its page database \
                     ({PAGE_DATABASE_LOCATOR})"
                ),
            }
            .into());
        }
        let page = page_database()?;
        Ok(delightql_types::ConnectionComponents {
            schema: Box::new(DynamicSqliteSchema::new(page.clone())),
            connection: page_connection(&page),
            introspector: Box::new(SqliteIntrospector::new(page)),
            db_type: "sqlite".to_string(),
            mechanism: "in-process".to_string(),
            identity: Some(PAGE_DATABASE_LOCATOR.to_string()),
            mounted_schema: None,
        })
    }
}

/// Run one prompt statement to completion and discard its rows.
fn run_to_completion(
    handle: &mut Box<dyn api::DqlHandle>,
    statement: &str,
) -> std::result::Result<(), JsValue> {
    let mut session = handle
        .session()
        .map_err(|e| JsValue::from_str(&e.to_string()))?;
    let result = session
        .query(&delightql_cst::prompt_wrap(statement))
        .map_err(|e| JsValue::from_str(&e.to_string()))?;
    loop {
        let fetch = session
            .fetch(&result.handle, 1000)
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        if fetch.finished {
            break;
        }
    }
    let _ = session.close(result.handle);
    Ok(())
}

// ============================================================================
// Global handle (thread_local for WASM — single-threaded)
// ============================================================================

struct WasmState {
    handle: Option<Box<dyn api::DqlHandle>>,
    instance_id: String,
    initialization_count: u64,
    execution_count: u64,
}

impl Default for WasmState {
    fn default() -> Self {
        Self {
            handle: None,
            instance_id: format!(
                "wasm-{:x}-{:x}",
                js_sys::Date::now().to_bits(),
                (js_sys::Math::random() * u64::MAX as f64) as u64
            ),
            initialization_count: 0,
            execution_count: 0,
        }
    }
}

thread_local! {
    static DQL_STATE: RefCell<WasmState> = RefCell::new(WasmState::default());
}

// ============================================================================
// WASM Entry Points
// ============================================================================

/// Initialize the DelightQL WASM module over a SQLite database image.
///
/// Must be called once before any queries. Deserializes `image` into the
/// module's SQLite, creates the protocol stack and bootstraps the DQL
/// system with that database mounted as `main`. A previous session and its
/// database are released.
#[wasm_bindgen]
pub fn init_delightql(image: &[u8]) -> std::result::Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    let page = open_page_database(image)
        .map_err(|e| JsValue::from_str(&api::ApiError::from(e).to_string()))?;
    // The old session (and its connection over the old image) is dropped
    // before the new one is published, so a failed boot leaves no session.
    DQL_STATE.with(|state| state.borrow_mut().handle = None);
    PAGE_DATABASE.with(|slot| *slot.borrow_mut() = Some(page));

    let factory = Box::new(WasmConnectionFactory);
    // A browser has no filesystem: it states that it has no base directory,
    // so a relative path refuses.
    let boot = api::BootSettings::new().state(api::BASE_DIRECTORY, None);
    let mut handle = api::open(factory, Some(Box::new(WasmMountFactory)), boot)
        .map_err(|e| JsValue::from_str(&api::ApiError::from(e).to_string()))?;
    run_to_completion(
        &mut handle,
        &format!("mount!(\"{PAGE_DATABASE_LOCATOR}\", \"main\")(*)"),
    )?;

    DQL_STATE.with(|state| {
        let mut state = state.borrow_mut();
        state.handle = Some(handle);
        state.initialization_count += 1;
    });

    Ok(())
}

/// Execute a DelightQL query and return results as JSON. `query` is what a
/// user typed at a prompt: this host writes the prompt wrap.
///
/// Returns a JSON string: `{"columns": [...], "minted": [...], "rows":
/// [[...], ...]}`. `minted[i]` is true when the compiler minted
/// `columns[i]`: its spelling moves between compilations, so a caller must
/// not key on it.
#[wasm_bindgen]
pub fn execute_dql(query: &str) -> std::result::Result<String, JsValue> {
    DQL_STATE.with(|state| {
        let mut state = state.borrow_mut();
        state.execution_count += 1;
        let handle = state
            .handle
            .as_mut()
            .ok_or_else(|| JsValue::from_str("Not initialized — call init_delightql() first"))?;

        let mut session = handle
            .session()
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        let result = session
            .query(&delightql_cst::prompt_wrap(query))
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        let columns: Vec<String> = result.columns.iter().map(|c| c.name.clone()).collect();
        let minted: Vec<bool> = result
            .columns
            .iter()
            .map(|c| c.naming == delightql_core::api::Naming::Minted)
            .collect();

        let mut all_rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        loop {
            let fetch = session
                .fetch(&result.handle, 1000)
                .map_err(|e| JsValue::from_str(&e.to_string()))?;
            all_rows.extend(fetch.rows);
            if fetch.finished {
                break;
            }
        }

        let _ = session.close(result.handle);

        let json_rows: Vec<Vec<serde_json::Value>> = all_rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| match cell {
                        None => serde_json::Value::Null,
                        Some(bytes) => {
                            let text = String::from_utf8_lossy(bytes);
                            serde_json::Value::String(text.to_string())
                        }
                    })
                    .collect()
            })
            .collect();

        let response = serde_json::json!({
            "columns": columns,
            "minted": minted,
            "rows": json_rows,
        });

        serde_json::to_string(&response)
            .map_err(|e| JsValue::from_str(&format!("JSON serialization error: {}", e)))
    })
}

/// Reset the DelightQL session over a database image while retaining the
/// current WebAssembly module instance and its monotonic execution count.
#[wasm_bindgen]
pub fn reset_delightql(image: &[u8]) -> std::result::Result<(), JsValue> {
    init_delightql(image)
}

/// The page database as a SQLite image: `main` serialized by the engine,
/// every committed change included. Loading it back through
/// `init_delightql` or `reset_delightql` restores this state.
#[wasm_bindgen]
pub fn export_database() -> std::result::Result<Vec<u8>, JsValue> {
    let page = page_database().map_err(|e| JsValue::from_str(&e.to_string()))?;
    let connection = page.lock().map_err(|error| {
        JsValue::from_str(&format!("the page database lock was poisoned: {error}"))
    })?;
    let image = connection
        .serialize(MAIN_DB)
        .map_err(|error| JsValue::from_str(&engine_error("serialize the page database", error).to_string()))?;
    Ok(image.to_vec())
}

#[derive(Serialize)]
struct RuntimeIdentity<'a> {
    delightql_version: &'a str,
    delightql_build: &'a str,
    profile: &'a str,
    tree_sitter_runtime: &'a str,
    grammar_fingerprint: &'a str,
    sqlite_version: &'a str,
    instance_id: String,
    initialization_count: u64,
    execution_count: u64,
}

/// Product and module-lifetime identity consumed by the browser harness and
/// included in downloadable transcripts.
#[wasm_bindgen]
pub fn runtime_identity() -> std::result::Result<String, JsValue> {
    DQL_STATE.with(|state| {
        let state = state.borrow();
        serde_json::to_string(&RuntimeIdentity {
            delightql_version: env!("CARGO_PKG_VERSION"),
            delightql_build: option_env!("DQL_BUILD_IDENT").unwrap_or("unidentified"),
            profile: if cfg!(debug_assertions) { "dev" } else { "release" },
            tree_sitter_runtime: delightql_cst::PARSER_RUNTIME,
            grammar_fingerprint: delightql_cst::GRAMMAR_FINGERPRINT,
            sqlite_version: rusqlite::version(),
            instance_id: state.instance_id.clone(),
            initialization_count: state.initialization_count,
            execution_count: state.execution_count,
        })
        .map_err(|error| JsValue::from_str(&format!("identity serialization error: {error}")))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn party() -> WasmParty {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE tt(t TEXT);
                 INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT)), (NULL), (''), ('héllo');",
            )
            .unwrap();
        WasmParty::new(Arc::new(Mutex::new(connection)))
    }

    fn read(party: &mut WasmParty, sql: &str) -> (Vec<Vec<u8>>, Vec<Vec<Cell>>) {
        let handle = match party.handle(ClientTerm::Query {
            text: sql.as_bytes().to_vec(),
        }) {
            ServerTerm::Header { handle, dimensions } => {
                let descriptors = dimensions.into_iter().map(|d| d.descriptor).collect();
                (handle, descriptors)
            }
            other => panic!("expected a Header, got {other:?}"),
        };
        let (handle, descriptors) = handle;
        match party.handle(ClientTerm::Fetch {
            handle,
            projection: Projection::All,
            count: 100,
            orientation: Orientation::Rows,
        }) {
            ServerTerm::Data { cells } => (descriptors, cells),
            other => panic!("expected Data, got {other:?}"),
        }
    }

    /// SQLite TEXT need not be UTF-8: the browser party reads it as its
    /// bytes, describes it as TEXT, and answers the next statement.
    #[test]
    fn text_that_is_not_utf8_crosses_as_its_bytes() {
        let mut party = party();
        let (descriptors, cells) = read(&mut party, "SELECT t FROM tt");
        assert_eq!(descriptors, [b"TEXT".to_vec()]);
        assert_eq!(
            cells,
            [
                vec![Some(vec![0x00, 0x01, 0xff])],
                vec![None],
                vec![Some(vec![])],
                vec![Some("héllo".as_bytes().to_vec())],
            ]
        );
        let (descriptors, cells) = read(&mut party, "SELECT CAST(x'c3' AS TEXT) AS t");
        assert_eq!(descriptors, [b"TEXT".to_vec()]);
        assert_eq!(cells, [vec![Some(vec![0xc3])]]);
        let (_, cells) = read(&mut party, "SELECT 7 AS x");
        assert_eq!(cells, [vec![Some(b"7".to_vec())]]);
    }
}
