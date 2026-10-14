// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! DuckParty — the DuckDB fatboy's protocol handler.
//!
//! Pattern replication of `PgParty` (delightql-postgres) — the second
//! fatboy, proving `dql-fatboy-<target>` is a pattern and not a
//! one-off. Differences from postgres, all deliberate:
//!
//! - **Cells are the engine's values**: the `delightql-backends` DuckDB
//!   executor reads each cell as a `DbValue`, and the party sends it as
//!   `DbValue::into_wire_bytes` spells it — SQL NULL an absent cell, never
//!   the text `NULL` (`result-observation-law: THE WIRE CELL IS THE
//!   DIGEST'S EVIDENCE`), a blob its bytes, a number its exact digits.
//! - **No server**: DuckDB is a file database. `connect` is fail-closed
//!   (a DuckParty whose database doesn't exist never exists) but LAZY:
//!   the file is not opened until the first Query. dql spawns two
//!   children per session on the same file (the idle spare from
//!   make_connection plus the mount's worker), and a
//!   writable open takes DuckDB's exclusive lock (it excludes
//!   ALL other opens, even read-only) — an eager open would deadlock
//!   the pair. Lazy, only the party that actually speaks takes the
//!   lock; pinned by `connect_does_not_take_the_file_lock`.
//! - **Writable by default**. `connect_readonly` opens read-only —
//!   concurrent read-only opens across processes, every write refused
//!   by the engine; the binary's `--readonly` flag reaches it (pinned by
//!   tests/readonly_flag.rs).
//! - **Descriptors are empty**: the backends executor abstracts
//!   the statement away.
//! - **No load path**: Prepare/Offer answer unimplemented, like
//!   SqlParty. DuckDB bulk loading wants the Appender API.

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use delightql_backends::duckdb::executor::QueryResult;
use delightql_backends::{DuckDBConnectionManager, DuckDBExecutor, DuckDBExecutorImpl};
use delightql_protocol::{
    resolve_projection, Cell, ClientTerm, Dimension, Handle, Handler, MetaItem, Orientation,
    Projection, ServerTerm, WireError,
};
use delightql_types::diagnostic::DuckDb;
use delightql_types::DbValue;

struct ResultState {
    columns: Vec<String>,
    rows: VecDeque<Vec<Cell>>,
    exec_ms: u64,
}

/// The database behind the party: verified at connect, opened at first
/// use. Lazy because dql runs TWO fatboy children on one file per
/// session (the idle spare + the mount's worker) and a
/// writable open takes DuckDB's exclusive lock — eager opens would make
/// the spare starve the worker. Pinned by
/// `connect_does_not_take_the_file_lock`.
enum DbState {
    Closed { path: String, readonly: bool },
    Open(DuckDBConnectionManager),
}

pub struct DuckParty {
    db: DbState,
    handles: HashMap<Handle, ResultState>,
    next_handle_id: u64,
}

impl DuckParty {
    /// Connect WRITABLE (the default),
    /// fail-closed (the file must already exist) and lazy (the file —
    /// and DuckDB's exclusive write lock — is not taken until the
    /// first Query).
    pub fn connect(db_path: &str) -> Result<Self, String> {
        Self::connect_mode(db_path, false)
    }

    /// Connect READ-ONLY, an explicit opt-in. Read-only opens can share
    /// one file across processes (all openers must be read-only); the
    /// engine refuses every write. Pinned by
    /// `connect_readonly_still_refuses_writes`.
    pub fn connect_readonly(db_path: &str) -> Result<Self, String> {
        Self::connect_mode(db_path, true)
    }

    fn connect_mode(db_path: &str, readonly: bool) -> Result<Self, String> {
        // Fail-closed at connect, WITHOUT opening: a DuckParty whose
        // database doesn't exist never exists, but taking the lock
        // waits for the first Query (see DbState).
        if db_path != ":memory:" && !std::path::Path::new(db_path).exists() {
            return Err(format!("Database file '{}' does not exist.", db_path));
        }
        Ok(Self {
            db: DbState::Closed {
                path: db_path.to_string(),
                readonly,
            },
            handles: HashMap::new(),
            next_handle_id: 1,
        })
    }

    /// The open connection, opening it (and taking the lock, when
    /// writable) on first use. A lock conflict or late corruption
    /// surfaces here as a Query-time error rather than at connect —
    /// the price of laziness, and the error still travels the protocol.
    fn manager(&mut self) -> Result<&DuckDBConnectionManager, String> {
        if let DbState::Closed { path, readonly } = &self.db {
            let manager = if path == ":memory:" {
                DuckDBConnectionManager::new_memory()
            } else if *readonly {
                DuckDBConnectionManager::new_file_readonly(path)
            } else {
                DuckDBConnectionManager::new_file_existing(path)
            }
            .map_err(|e| e.to_string())?;
            self.db = DbState::Open(manager);
        }
        match &self.db {
            DbState::Open(m) => Ok(m),
            DbState::Closed { .. } => unreachable!("just opened above"),
        }
    }

    fn handle_query(&mut self, text: Vec<u8>) -> ServerTerm {
        let sql = match String::from_utf8(text) {
            Ok(s) => s,
            Err(_) => {
                return error(DuckDb::ProtocolText {
                    message: "query is not UTF-8".to_string(),
                })
            }
        };

        let started = Instant::now();
        let manager = match self.manager() {
            Ok(m) => m,
            Err(message) => return error(DuckDb::Connect { message }),
        };
        let mut executor = DuckDBExecutorImpl::new(manager);
        let result = match executor.execute_query(&sql) {
            Ok(r) => r,
            Err(e) => {
                return error(DuckDb::Engine {
                    message: e.to_string(),
                })
            }
        };
        let exec_ms = started.elapsed().as_millis() as u64;

        // DML/DDL with no result columns: the spec-appendix relation.
        let (columns, cells) = match shape_result(result) {
            Ok(cr) => cr,
            Err(message) => return error(DuckDb::Engine { message }),
        };

        let handle_id = self.next_handle_id;
        self.next_handle_id += 1;
        let handle: Handle = format!("duck{}", handle_id).into_bytes();

        let dimensions: Vec<Dimension> = columns
            .iter()
            .enumerate()
            .map(|(i, name)| Dimension {
                position: (i + 1) as u64,
                name: name.as_bytes().to_vec(),
                descriptor: Vec::new(), // v1: no foreign descriptors
                naming: delightql_protocol::Naming::Authored,
            })
            .collect();

        self.handles.insert(
            handle.clone(),
            ResultState {
                columns,
                rows: cells.into(),
                exec_ms,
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
        if orientation != Orientation::Rows {
            return error(DuckDb::Orientation {
                message: "orientation Columns not supported".to_string(),
            });
        }
        let state = match self.handles.get_mut(&handle) {
            Some(s) => s,
            None => return unknown_handle(),
        };
        let n = std::cmp::min(count as usize, state.rows.len());
        if n == 0 {
            return ServerTerm::End;
        }
        let drained: Vec<Vec<Cell>> = state.rows.drain(..n).collect();
        let idx = resolve_projection(&projection, &state.columns);
        let cells = drained
            .iter()
            .map(|row| idx.iter().map(|&i| row[i].clone()).collect())
            .collect();
        ServerTerm::Data { cells }
    }

    fn handle_stat(&self, handle: Handle) -> ServerTerm {
        match self.handles.get(&handle) {
            None => unknown_handle(),
            Some(state) => ServerTerm::Metadata {
                items: vec![
                    MetaItem::Backend(b"duckdb".to_vec(), b"duck-fatboy".to_vec()),
                    MetaItem::ExecutionTime(state.exec_ms),
                ],
            },
        }
    }

    fn handle_close(&mut self, handle: Handle) -> ServerTerm {
        if self.handles.remove(&handle).is_some() {
            ServerTerm::Ok { count_hint: 0 }
        } else {
            unknown_handle()
        }
    }
}

/// Shape an executor result into the relay's (columns, cells) relation.
///
/// A result WITH columns passes through, each value as its wire cell. A
/// result with NO columns is a DML/DDL outcome and becomes the
/// spec-appendix `affected_rows` relation — from the executor's count. Note that
/// today's DuckDB `execute_query` surfaces DML counts as a `Count`
/// column (so DML takes the pass-through arm) and NEVER populates
/// `affected_rows`; if the no-columns arm is reached without a count,
/// that is a LOUD error — fabricating 0 would let the receipts
/// feature read a YES as a NO and silently skip downstream work.
/// Pinned by `missing_affected_count_is_a_loud_error`.
fn shape_result(result: QueryResult) -> Result<(Vec<String>, Vec<Vec<Cell>>), String> {
    if result.columns.is_empty() {
        match result.affected_rows {
            Some(n) => Ok((
                vec!["affected_rows".to_string()],
                vec![vec![Some(n.to_string().into_bytes())]],
            )),
            None => Err(
                "executor returned no result columns and no affected-rows count; \
                 refusing to fabricate affected_rows = 0"
                    .to_string(),
            ),
        }
    } else {
        let cells = result
            .rows
            .into_iter()
            .map(|row| row.into_iter().map(DbValue::into_wire_bytes).collect())
            .collect();
        Ok((result.columns, cells))
    }
}

/// The one projection of an adapter diagnostic onto the wire: identity,
/// class and prose all come from the typed leaf.
fn error(diagnostic: DuckDb) -> ServerTerm {
    ServerTerm::Error(WireError::of(&diagnostic.into()))
}

fn unknown_handle() -> ServerTerm {
    error(DuckDb::UnknownHandle)
}

impl Handler for DuckParty {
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
                let supported = [Orientation::Rows];
                let agreed: Vec<Orientation> = orientations
                    .iter()
                    .copied()
                    .filter(|o| supported.contains(o))
                    .collect();
                if agreed.is_empty() {
                    error(DuckDb::Orientation {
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
            ClientTerm::Fetch { handle, projection, count, orientation } => {
                self.handle_fetch(handle, projection, count, orientation)
            }
            ClientTerm::Stat { handle } => self.handle_stat(handle),
            ClientTerm::Close { handle } => self.handle_close(handle),

            ClientTerm::Prepare { .. } | ClientTerm::Offer { .. } => error(DuckDb::Unimplemented {
                message: "load path not implemented for the duckdb fatboy (Appender API is a later slice)"
                    .to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use delightql_protocol::{
        Client as RelayClient, DirectTransport, FetchResponse, QueryResponse, VersionResult,
    };

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    /// Self-contained: build a temp duckdb file via the backends
    /// manager, close it, hand it to DuckParty. No container, no
    /// network — this fatboy's tests run anywhere.
    fn temp_db() -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "duckparty-test-{}-{}.duckdb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mgr = DuckDBConnectionManager::new_file(path.to_str().unwrap()).unwrap();
            let mut ex = DuckDBExecutorImpl::new(&mgr);
            ex.execute_query("CREATE TABLE t (id INTEGER, name TEXT)")
                .ok();
            ex.execute_query("INSERT INTO t VALUES (1, 'alpha'), (2, 'beta')")
                .ok();
        } // manager dropped: single-writer lock released
        path
    }

    #[test]
    fn duckparty_full_query_path() {
        let path = temp_db();
        let party = DuckParty::connect(path.to_str().unwrap()).unwrap();
        let client = RelayClient::new(DirectTransport::new(party));
        let VersionResult::Accepted(mut session) = client
            .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
            .unwrap()
        else {
            panic!("handshake should succeed")
        };
        let rows_o = session.agreed_orientation(Orientation::Rows).unwrap();

        let QueryResponse::Header { handle, dimensions } =
            session.query(b("SELECT name FROM t ORDER BY id")).unwrap()
        else {
            panic!("expected Header")
        };
        assert_eq!(dimensions[0].name, b("name"));

        match session
            .fetch(&handle, Projection::All, 100, rows_o)
            .unwrap()
        {
            FetchResponse::Data { cells } => {
                assert_eq!(cells, vec![vec![Some(b("alpha"))], vec![Some(b("beta"))]]);
            }
            other => panic!("expected Data, got {:?}", other),
        }
        assert!(matches!(
            session
                .fetch(&handle, Projection::All, 100, rows_o)
                .unwrap(),
            FetchResponse::End
        ));
        session.close(handle).unwrap();
        let _ = std::fs::remove_file(&path);
    }

    /// Task 1.7: the executor's `affected_rows` is an Option defaulted
    /// None and `execute_query` never populates it. A no-columns result
    /// without a count must be a LOUD error — never a fabricated
    /// `affected_rows = 0`, which the receipts feature would read as a
    /// NO and silently skip downstream work.
    #[test]
    fn missing_affected_count_is_a_loud_error() {
        let missing = QueryResult::new(vec![], vec![]);
        match shape_result(missing) {
            Err(msg) => {
                assert!(
                    msg.contains("affected"),
                    "error should name the missing count, got: {}",
                    msg
                );
            }
            Ok((columns, rows)) => panic!(
                "missing count must not shape into a relation, got columns={:?} rows={:?}",
                columns, rows
            ),
        }
    }

    /// Companion pin: a count the executor DID supply still becomes the
    /// spec-appendix `affected_rows` relation.
    #[test]
    fn populated_affected_count_becomes_the_relation() {
        let populated = QueryResult::new(vec![], vec![]).with_affected_rows(3);
        let (columns, rows) = shape_result(populated).expect("populated count must shape");
        assert_eq!(columns, vec!["affected_rows".to_string()]);
        assert_eq!(rows, vec![vec![Some(b("3"))]]);
    }

    /// DuckDB surfaces DML counts as a `Count` column through
    /// `execute_query` (verified empirically, task 1.7); the relay must
    /// pass that relation through, not error on it.
    #[test]
    fn dml_count_relation_passes_through() {
        let mgr = DuckDBConnectionManager::new_memory().unwrap();
        let mut ex = DuckDBExecutorImpl::new(&mgr);
        ex.execute_query("CREATE TABLE t (id INTEGER, name TEXT)")
            .unwrap();
        let result = ex
            .execute_query("INSERT INTO t VALUES (3, 'gamma')")
            .unwrap();
        assert_eq!(
            result.affected_rows, None,
            "executor does not populate the Option (task 1.7 finding)"
        );
        let (columns, rows) = shape_result(result).expect("Count relation passes through");
        assert_eq!(columns, vec!["Count".to_string()]);
        assert_eq!(rows, vec![vec![Some(b("1"))]]);
    }

    /// Every cell of `sql`'s result, after `setup` ran on the same
    /// in-memory party, as the wire carries it.
    fn wire_cells(setup: &[&str], sql: &str) -> Vec<Vec<Cell>> {
        fn drain<T: delightql_protocol::Transport>(
            session: &mut delightql_protocol::Session<T>,
            rows_o: delightql_protocol::AgreedOrientation,
            statement: &str,
        ) -> Vec<Vec<Cell>> {
            let QueryResponse::Header { handle, .. } = session.query(b(statement)).unwrap() else {
                panic!("{statement} must answer")
            };
            let mut rows = Vec::new();
            loop {
                match session
                    .fetch(&handle, Projection::All, 100, rows_o)
                    .unwrap()
                {
                    FetchResponse::Data { cells } => rows.extend(cells),
                    FetchResponse::End => break,
                    other => panic!("{statement}: expected Data or End, got {:?}", other),
                }
            }
            session.close(handle).unwrap();
            rows
        }
        let party = DuckParty::connect(":memory:").unwrap();
        let client = RelayClient::new(DirectTransport::new(party));
        let VersionResult::Accepted(mut session) = client
            .version(
                1_000_000,
                delightql_protocol::PROTOCOL_VERSION.to_vec(),
                300_000,
                vec![Orientation::Rows],
            )
            .unwrap()
        else {
            panic!("handshake should succeed")
        };
        let rows_o = session.agreed_orientation(Orientation::Rows).unwrap();
        for statement in setup {
            drain(&mut session, rows_o, statement);
        }
        drain(&mut session, rows_o, sql)
    }

    /// The kinds the core relay's own routes carry, in the same order:
    /// absent, the text that spells absence, empty text, an integer, a
    /// real, a blob whose bytes read as text, and a blob that is not text.
    /// Absence is the one spelling of SQL NULL on the wire.
    #[test]
    fn every_value_kind_reaches_the_wire_as_itself() {
        let cells = wire_cells(
            &[],
            "SELECT NULL AS absent, 'NULL' AS text_null, '' AS empty, 7 AS whole, \
             CAST(0.5 AS DOUBLE) AS fractional, CAST('NULL' AS BLOB) AS blob_text, \
             '\\x00\\x01\\xFF'::BLOB AS blob_bytes",
        );
        assert_eq!(
            cells,
            vec![vec![
                None,
                Some(b("NULL")),
                Some(Vec::new()),
                Some(b("7")),
                Some(b("0.5")),
                Some(b("NULL")),
                Some(vec![0x00, 0x01, 0xff]),
            ]]
        );
    }

    /// The row the CLI's compile-stage inspection reads, in both of its
    /// shapes: a compilation leaves `error` and `error_message` absent, a
    /// refusal leaves `representation` absent. A present `NULL` text in
    /// either absent field reads as the other shape.
    #[test]
    fn the_inspection_rows_keep_their_absent_fields_absent() {
        assert_eq!(
            wire_cells(
                &[],
                "SELECT 'SELECT 1 AS x' AS representation, NULL AS error, NULL AS error_message"
            ),
            vec![vec![Some(b("SELECT 1 AS x")), None, None]]
        );
        assert_eq!(
            wire_cells(
                &[],
                "SELECT NULL AS representation, 'delightql-error://semantic/resolution/table' AS error, \
                 'Table not found: nosuch' AS error_message"
            ),
            vec![vec![
                None,
                Some(b("delightql-error://semantic/resolution/table")),
                Some(b("Table not found: nosuch")),
            ]]
        );
    }

    /// Stored values keep the same distinctions, in a typed column: a
    /// NULL, the text `NULL`, empty text and ordinary text are four
    /// different cells.
    #[test]
    fn stored_null_text_null_and_empty_text_stay_distinct() {
        let cells = wire_cells(
            &[
                "CREATE TABLE t (n INTEGER, v VARCHAR)",
                "INSERT INTO t VALUES (1, NULL), (2, 'NULL'), (3, ''), (4, 'x')",
            ],
            "SELECT v FROM t ORDER BY n",
        );
        assert_eq!(
            cells,
            vec![
                vec![None],
                vec![Some(b("NULL"))],
                vec![Some(Vec::new())],
                vec![Some(b("x"))]
            ]
        );
    }

    /// Numbers wider than 64 bits, exact decimals and enums reach the wire
    /// as the engine's values: the digits of the number, the decimal's own
    /// spelling with its scale, the enum's label.
    #[test]
    fn wide_numbers_decimals_and_enums_keep_the_engines_values() {
        let cells = wire_cells(
            &[],
            "SELECT CAST('9223372036854775808' AS HUGEINT), CAST('18446744073709551615' AS UBIGINT), \
             CAST('2' AS DECIMAL(4,2)), 1.5, CAST('b' AS ENUM('a', 'b'))",
        );
        assert_eq!(
            cells,
            vec![vec![
                Some(b("9223372036854775808")),
                Some(b("18446744073709551615")),
                Some(b("2.00")),
                Some(b("1.5")),
                Some(b("b")),
            ]]
        );
    }

    #[test]
    fn connect_is_fail_closed() {
        assert!(DuckParty::connect("/nonexistent/nope.duckdb").is_err());
    }

    /// Drive one SQL statement through a fresh relay session over the
    /// given party; Ok(handle columns) on Header, Err(message) on Error.
    fn run_sql(party: DuckParty, sql: &str) -> Result<Vec<String>, String> {
        let client = RelayClient::new(DirectTransport::new(party));
        let VersionResult::Accepted(mut session) = client
            .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
            .unwrap()
        else {
            panic!("handshake should succeed")
        };
        match session.query(b(sql)).unwrap() {
            QueryResponse::Header { dimensions, .. } => Ok(dimensions
                .iter()
                .map(|d| String::from_utf8_lossy(&d.name).into_owned())
                .collect()),
            QueryResponse::Error(error) => {
                Err(String::from_utf8_lossy(error.message()).into_owned())
            }
        }
    }

    /// Read one scalar back from the file via a fresh read-only manager
    /// (a separate open — proves the write PERSISTED, not that it merely
    /// succeeded in a session).
    fn reopen_and_read(path: &std::path::Path, sql: &str) -> String {
        let mgr = DuckDBConnectionManager::new_file_readonly(path.to_str().unwrap()).unwrap();
        let mut ex = DuckDBExecutorImpl::new(&mgr);
        let result = ex.execute_query(sql).unwrap();
        result.rows[0][0].as_wire_text().expect("a present value")
    }

    /// DuckDB is WRITABLE: a plain INSERT through the party against a FILE
    /// connection must succeed and persist across a reopen.
    #[test]
    fn file_insert_persists_across_reopen() {
        let path = temp_db();
        let party = DuckParty::connect(path.to_str().unwrap()).unwrap();
        run_sql(party, "INSERT INTO t VALUES (3, 'gamma')")
            .expect("INSERT through the party must succeed (writable ruling)");
        // Party dropped: lock released. Reopen the FILE and read back.
        assert_eq!(reopen_and_read(&path, "SELECT count(*) FROM t"), "3");
        let _ = std::fs::remove_file(&path);
    }

    /// CREATE TABLE (durable DDL) through the party persists across a
    /// reopen.
    #[test]
    fn file_create_table_persists_across_reopen() {
        let path = temp_db();
        {
            let party = DuckParty::connect(path.to_str().unwrap()).unwrap();
            let client = RelayClient::new(DirectTransport::new(party));
            let VersionResult::Accepted(mut session) = client
                .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
                .unwrap()
            else {
                panic!("handshake should succeed")
            };
            for sql in [
                "CREATE TABLE made (x INTEGER)",
                "INSERT INTO made VALUES (7)",
            ] {
                match session.query(b(sql)).unwrap() {
                    QueryResponse::Header { .. } => {}
                    QueryResponse::Error(error) => panic!(
                        "{} must succeed (writable ruling), got: {}",
                        sql,
                        String::from_utf8_lossy(error.message())
                    ),
                }
            }
        }
        assert_eq!(reopen_and_read(&path, "SELECT x FROM made"), "7");
        let _ = std::fs::remove_file(&path);
    }

    /// The explicit read-only opt-in: the engine refuses the write;
    /// reads still work.
    #[test]
    fn connect_readonly_still_refuses_writes() {
        let path = temp_db();
        let party = DuckParty::connect_readonly(path.to_str().unwrap()).unwrap();
        let err = run_sql(party, "INSERT INTO t VALUES (9, 'nope')")
            .expect_err("read-only opt-in must refuse the INSERT");
        assert!(
            err.contains("read-only"),
            "refusal should name read-only mode, got: {}",
            err
        );
        let party = DuckParty::connect_readonly(path.to_str().unwrap()).unwrap();
        run_sql(party, "SELECT * FROM t").expect("read-only still reads");
        assert_eq!(reopen_and_read(&path, "SELECT count(*) FROM t"), "2");
        let _ = std::fs::remove_file(&path);
    }

    /// The double-spawn constraint: one dql session spawns TWO
    /// fatboy children on the same file (the idle spare from
    /// make_connection plus the mount's worker), and a
    /// writable open takes DuckDB's EXCLUSIVE lock. So `connect`
    /// must NOT open the file; the first Query does. Pin: two live
    /// parties on one file, and the one that actually speaks can write.
    #[test]
    fn connect_does_not_take_the_file_lock() {
        let path = temp_db();
        let idle_spare =
            DuckParty::connect(path.to_str().unwrap()).expect("first connect (the idle spare)");
        let worker = DuckParty::connect(path.to_str().unwrap())
            .expect("second connect must succeed while the spare is alive");
        run_sql(worker, "INSERT INTO t VALUES (4, 'delta')")
            .expect("the worker (second-connected) party must hold the write lock");
        drop(idle_spare);
        assert_eq!(reopen_and_read(&path, "SELECT count(*) FROM t"), "3");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn erroring_query_carries_identity() {
        let path = temp_db();
        let party = DuckParty::connect(path.to_str().unwrap()).unwrap();
        let client = RelayClient::new(DirectTransport::new(party));
        let VersionResult::Accepted(mut session) = client
            .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
            .unwrap()
        else {
            panic!("handshake should succeed")
        };
        match session.query(b("SELECT * FROM no_such_table")).unwrap() {
            QueryResponse::Error(error) => {
                assert_eq!(error.identity(), b("delightql-error://target/duckdb/error"));
            }
            QueryResponse::Header { .. } => panic!("expected Error"),
        }
        let _ = std::fs::remove_file(&path);
    }
}
