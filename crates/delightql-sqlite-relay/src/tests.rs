// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
// SqlParty Integration Tests
//
// Each test builds a SELF-CONTAINED in-memory database — a test reaching
// for a shared fixture tree rots in silence the day that tree moves —
// wraps it in SqlParty + DirectTransport + Client, does a version
// handshake to obtain a Session, and runs a protocol conversation with
// raw SQL (not DQL).

use std::sync::{Arc, Mutex};

use delightql_protocol::{
    Client, CloseResponse, DirectTransport, FetchResponse, Orientation, Projection, QueryResponse,
    Session, VersionResult,
};

use crate::SqlParty;

/// The fixture: users with 10 columns and
/// 15 rows, first row (1, 'John', ...).
fn fixture_conn() -> rusqlite::Connection {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE users (
             id INTEGER, first_name TEXT, last_name TEXT, email TEXT,
             age INTEGER, city TEXT, country TEXT, score REAL,
             active INTEGER, notes TEXT
         );",
    )
    .unwrap();
    let names = [
        "John", "Jane", "Ada", "Grace", "Alan", "Edsger", "Barbara", "Donald", "Tony", "Leslie",
        "Ken", "Dennis", "Bjarne", "Guido", "Anders",
    ];
    for (i, name) in names.iter().enumerate() {
        conn.execute(
            "INSERT INTO users VALUES (?1, ?2, 'X', 'x@example.com', 30,
                                       'Town', 'Land', 1.5, 1, NULL)",
            rusqlite::params![i as i64 + 1, name],
        )
        .unwrap();
    }
    conn
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn text_cell(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

fn int_cell(n: i64) -> Option<Vec<u8>> {
    Some(n.to_string().into_bytes())
}

fn null_cell() -> Option<Vec<u8>> {
    None
}

/// Decode a cell to its text string for assertion comparisons.
fn cell_text(cell: &Option<Vec<u8>>) -> String {
    match cell {
        Some(bytes) => String::from_utf8_lossy(bytes).to_string(),
        None => "NULL".to_string(),
    }
}

fn make_sql_session() -> Session<DirectTransport<SqlParty>> {
    let conn = fixture_conn();
    let adapter = SqlParty::new(Arc::new(Mutex::new(conn)));
    let transport = DirectTransport::new(adapter);
    let client = Client::new(transport);

    match client
        .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
        .expect("version handshake failed")
    {
        VersionResult::Accepted(s) => s,
        VersionResult::Rejected(error) => {
            panic!("version rejected: {}", error.message_str())
        }
    }
}

// --- Test 1: SELECT * FROM users ---

#[test]
fn raw_sql_select_star() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session.query(b("SELECT * FROM users")).unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions.len(), 10);
            assert_eq!(dimensions[0].name, b("id"));
            assert_eq!(dimensions[1].name, b("first_name"));
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    // Fetch all rows (15 users in test db)
    let resp = session
        .fetch(&handle, Projection::All, 10000, rows)
        .unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 15);
            assert_eq!(cell_text(&cells[0][0]), "1");
            assert_eq!(cell_text(&cells[0][1]), "John");
        }
        other => panic!("expected Data, got {:?}", other),
    }

    // Next fetch should be End
    let resp = session
        .fetch(&handle, Projection::All, 10000, rows)
        .unwrap();
    assert_eq!(resp, FetchResponse::End);

    let resp = session.close(handle).unwrap();
    assert_eq!(resp, CloseResponse::Ok);
}

// --- Test 2: Streaming batches ---

#[test]
fn raw_sql_streaming_batches() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session.query(b("SELECT * FROM users")).unwrap();
    let handle = match resp {
        QueryResponse::Header { handle, .. } => handle,
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    // Fetch 10 at a time: 15 users → 10, 5, End
    let mut total = 0;
    let mut batch_sizes = Vec::new();

    loop {
        let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
        match resp {
            FetchResponse::Data { cells } => {
                batch_sizes.push(cells.len());
                total += cells.len();
            }
            FetchResponse::End => break,
            FetchResponse::Error(error) => {
                let message = error.message().to_vec();
                panic!("unexpected error: {}", String::from_utf8_lossy(&message));
            }
        }
    }

    assert_eq!(total, 15);
    assert_eq!(batch_sizes, vec![10, 5]);

    session.close(handle).unwrap();
}

// --- Test 3: NULL fidelity ---

#[test]
fn raw_sql_null_fidelity() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session.query(b("SELECT NULL, 'hello'")).unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions.len(), 2);
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 1);
            assert_eq!(cells[0][0], null_cell());
            assert_eq!(cells[0][1], text_cell("hello"));
        }
        other => panic!("expected Data, got {:?}", other),
    }

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    assert_eq!(resp, FetchResponse::End);

    session.close(handle).unwrap();
}

// --- Test 4: SQL error ---

#[test]
fn raw_sql_error() {
    let mut session = make_sql_session();

    let resp = session.query(b("SELECT * FROM nonexistent_table")).unwrap();
    match resp {
        QueryResponse::Error(error) => {
            assert_eq!(error.kind(), delightql_protocol::ErrorKind::Syntax);
            assert!(error
                .identity_str()
                .starts_with("delightql-error://target/sqlite/syntax/"));
        }
        QueryResponse::Header { .. } => {
            panic!("expected Error, got Header");
        }
    }
}

// --- Test 5: Close mid-stream (no leak) ---

#[test]
fn raw_sql_close_mid_stream() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session.query(b("SELECT * FROM users")).unwrap();
    let handle = match resp {
        QueryResponse::Header { handle, .. } => handle,
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    // Fetch just one batch (10 of 15 rows)
    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 10);
        }
        other => panic!("expected Data, got {:?}", other),
    }

    let resp = session.close(handle).unwrap();
    assert_eq!(resp, CloseResponse::Ok);
}

// --- Test 6: Empty result ---

#[test]
fn raw_sql_empty_result() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session.query(b("SELECT * FROM users WHERE 1=0")).unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions.len(), 10);
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    // Immediate End — no data
    let resp = session
        .fetch(&handle, Projection::All, 10000, rows)
        .unwrap();
    assert_eq!(resp, FetchResponse::End);

    session.close(handle).unwrap();
}

// --- Test 7: DML returns affected_rows relation ---

#[test]
fn raw_sql_dml_affected_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("dml_test.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER, name TEXT);
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');",
    )
    .unwrap();

    let adapter = SqlParty::new(Arc::new(Mutex::new(conn)));
    let transport = DirectTransport::new(adapter);
    let client = Client::new(transport);

    let mut session = match client
        .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
        .unwrap()
    {
        VersionResult::Accepted(s) => s,
        VersionResult::Rejected(error) => {
            panic!("version rejected: {}", error.message_str())
        }
    };
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    // DELETE 2 of 3 rows
    let resp = session.query(b("DELETE FROM t WHERE id > 1")).unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions.len(), 1);
            assert_eq!(dimensions[0].name, b("affected_rows"));
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 1);
            assert_eq!(cells[0][0], int_cell(2)); // deleted 2 rows
        }
        other => panic!("expected Data, got {:?}", other),
    }

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    assert_eq!(resp, FetchResponse::End);

    session.close(handle).unwrap();
}

// --- Test 8: DML insert then verify ---

#[test]
fn raw_sql_dml_insert_then_select() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("insert_test.db");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch("CREATE TABLE t (id INTEGER, name TEXT);")
        .unwrap();

    let adapter = SqlParty::new(Arc::new(Mutex::new(conn)));
    let transport = DirectTransport::new(adapter);
    let client = Client::new(transport);

    let mut session = match client
        .version(1_000_000, delightql_protocol::PROTOCOL_VERSION.to_vec(), 300_000, vec![Orientation::Rows])
        .unwrap()
    {
        VersionResult::Accepted(s) => s,
        VersionResult::Rejected(error) => {
            panic!("version rejected: {}", error.message_str())
        }
    };
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    // INSERT 3 rows
    let resp = session
        .query(b("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')"))
        .unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions[0].name, b("affected_rows"));
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!("insert error: {}", String::from_utf8_lossy(&message));
        }
    };

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells[0][0], int_cell(3)); // inserted 3 rows
        }
        other => panic!("expected Data, got {:?}", other),
    }
    session.fetch(&handle, Projection::All, 10, rows).unwrap();
    session.close(handle).unwrap();

    let resp = session.query(b("SELECT * FROM t ORDER BY id")).unwrap();
    let handle = match resp {
        QueryResponse::Header { handle, .. } => handle,
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!("select error: {}", String::from_utf8_lossy(&message));
        }
    };

    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 3);
            assert_eq!(cells[0][0], int_cell(1));
            assert_eq!(cells[0][1], text_cell("a"));
            assert_eq!(cells[2][0], int_cell(3));
            assert_eq!(cells[2][1], text_cell("c"));
        }
        other => panic!("expected Data, got {:?}", other),
    }

    session.fetch(&handle, Projection::All, 10, rows).unwrap();
    session.close(handle).unwrap();
}

// --- Test 9: Columns orientation not agreed ---
//
// With typestate enforcement, the client can't even send a Columns fetch
// if Columns wasn't agreed in the version handshake. This test verifies
// that agreed_orientation() correctly rejects unagreed orientations.

#[test]
fn columns_orientation_not_agreed() {
    let session = make_sql_session();
    // Only Rows was agreed in version handshake
    assert!(session.agreed_orientation(Orientation::Rows).is_some());
    assert!(session.agreed_orientation(Orientation::Columns).is_none());
}

// --- Test 10: descriptor fallback for undeclared columns ---
//
// sqlite reports decl_type only for real table columns; expressions,
// aggregates, and anonymous tables (SELECT 1 AS x) report none, which
// downstream renders as stringly JSON (count(*) over a real table has
// the same disease). For undeclared
// columns the relay peeks the first row and uses the engine's own
// storage class as the declaration. NULL declares nothing.

#[test]
fn expression_descriptors_fall_back_to_storage_class() {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();

    let resp = session
        .query(b(
            "SELECT id, count(*) AS c, 1.5 AS f, 'x' AS t, NULL AS n FROM users",
        ))
        .unwrap();
    let handle = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            assert_eq!(dimensions[0].descriptor, b("INTEGER")); // declared on the table
            assert_eq!(dimensions[1].descriptor, b("INTEGER")); // aggregate: storage class
            assert_eq!(dimensions[2].descriptor, b("REAL")); // literal: storage class
            assert_eq!(dimensions[3].descriptor, b("TEXT"));
            assert_eq!(dimensions[4].descriptor, b("")); // NULL declares nothing
            handle
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            );
        }
    };

    // The peeked first row must still arrive as data — peeking must
    // not eat it.
    let resp = session.fetch(&handle, Projection::All, 10, rows).unwrap();
    match resp {
        FetchResponse::Data { cells } => {
            assert_eq!(cells.len(), 1);
            assert_eq!(cell_text(&cells[0][1]), "15"); // count(*) over 15 users
        }
        other => panic!("expected Data, got {:?}", other),
    }
    session.close(handle).unwrap();
}

// --- Tests 11–16: first-non-NULL descriptor election ---
//
// An undeclared column (expression / CTE result) elects its storage class
// from its FIRST NON-NULL value within the first DESCRIPTOR_PEEK_ROWS (64)
// rows, not from row 0 blindly. This removes the null-first asymmetry
// (`_(x @ 5; null)` vs `_(x @ null; 5)`: reversed rows, identical data,
// must not differ in JSON type) while preserving streaming (bounded
// peek). Election
// is per-column-independent and bounded; the CLI's round-trip demote guard
// still governs per-value rendering downstream (unchanged).

/// Run SQL over a fresh single-column session and return the descriptor of
/// the last (only) column plus every fetched cell for that column, in order.
fn probe(sql: &str) -> (String, Vec<Option<Vec<u8>>>) {
    let mut session = make_sql_session();
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();
    let resp = session.query(b(sql)).unwrap();
    let (handle, descriptor) = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => {
            let last = dimensions.last().unwrap();
            (
                handle,
                String::from_utf8_lossy(&last.descriptor).to_string(),
            )
        }
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!(
                "expected Header, got Error: {}",
                String::from_utf8_lossy(&message)
            )
        }
    };
    let mut collected = Vec::new();
    loop {
        match session
            .fetch(&handle, Projection::All, 10000, rows)
            .unwrap()
        {
            FetchResponse::Data { cells } => {
                for row in cells {
                    collected.push(row.last().unwrap().clone());
                }
            }
            FetchResponse::End => break,
            FetchResponse::Error(error) => {
                let message = error.message().to_vec();
                panic!("fetch error: {}", String::from_utf8_lossy(&message))
            }
        }
    }
    session.close(handle).unwrap();
    (descriptor, collected)
}

// (a) A NULL-leading undeclared column elects INTEGER from its first
// non-NULL value (row 2). A first-row-only peek answers "" here, because
// NULL declares nothing.
#[test]
fn descriptor_elects_from_first_non_null_not_row_zero() {
    let (desc, cells) =
        probe("SELECT column2 AS x FROM (VALUES (1, NULL), (2, 5)) ORDER BY column1");
    assert_eq!(desc, "INTEGER", "null-then-5 must elect INTEGER");
    // The buffered NULL row must still arrive as data — peeking must not eat it.
    assert_eq!(cells.len(), 2);
    assert_eq!(cells[0], null_cell());
    assert_eq!(cell_text(&cells[1]), "5");
}

// (b) Reversed-row pairs — identical data, opposite order — must produce
// IDENTICAL descriptors. Under a first-row-only peek `5;null` gives INTEGER and
// `null;5` gave "" — RED.
#[test]
fn descriptor_is_row_order_independent() {
    let (fwd, _) = probe("SELECT column2 AS x FROM (VALUES (1, 5), (2, NULL)) ORDER BY column1");
    let (rev, _) = probe("SELECT column2 AS x FROM (VALUES (1, NULL), (2, 5)) ORDER BY column1");
    assert_eq!(fwd, "INTEGER");
    assert_eq!(rev, "INTEGER");
    assert_eq!(
        fwd, rev,
        "reversed rows, identical data → identical descriptor"
    );
}

// (c) An all-NULL undeclared column has no non-NULL value to elect from and
// stays undeclared ("") — the current NULL behavior, preserved.
#[test]
fn descriptor_all_null_column_stays_undeclared() {
    let (desc, cells) =
        probe("SELECT column2 AS x FROM (VALUES (1, NULL), (2, NULL)) ORDER BY column1");
    assert_eq!(desc, "", "no non-NULL in window → declares nothing");
    assert_eq!(cells.len(), 2);
}

// (d) Bounds pin. The peek window is DESCRIPTOR_PEEK_ROWS = 64 rows,
// inclusive: a first non-NULL AT row 64 elects; a first non-NULL at row 65
// (beyond the window) does NOT — stays "". This pins the bound so it can't
// silently drift to a full scan (which would break streaming).
#[test]
fn descriptor_election_is_bounded_to_the_peek_window() {
    // First non-NULL at row 64 → within window → elects.
    let (in_window, _) = probe(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 64) \
         SELECT CASE WHEN n = 64 THEN 5 END AS x FROM seq ORDER BY n",
    );
    assert_eq!(
        in_window, "INTEGER",
        "non-NULL at row 64 is inside the window"
    );

    // First non-NULL at row 65 → beyond the window → does NOT elect.
    let (out_window, cells) = probe(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 65) \
         SELECT CASE WHEN n = 65 THEN 5 END AS x FROM seq ORDER BY n",
    );
    assert_eq!(
        out_window, "",
        "non-NULL at row 65 is beyond the 64-row window"
    );
    assert_eq!(cells.len(), 65, "all rows still stream through");
    assert_eq!(
        cell_text(&cells[64]),
        "5",
        "the row-65 value still arrives as data"
    );
}

// (e) Election is not INTEGER-only: a TEXT-leading undeclared column elects
// TEXT (numeric-looking '007' stays TEXT storage class → the CLI's per-value
// round-trip guard then keeps it a string; that guard is unchanged).
#[test]
fn descriptor_elects_text_storage_class() {
    let (desc, _) =
        probe("SELECT column2 AS x FROM (VALUES (1, NULL), (2, '007')) ORDER BY column1");
    assert_eq!(desc, "TEXT", "first non-NULL is TEXT → TEXT descriptor");
}

// Per-column independence: column A may elect from row 1 while column B
// elects from a later row. Column a is non-NULL at row 1; column b is NULL
// until row 2. Both elect INTEGER; the buffer scans until the last-electing
// column is satisfied, then closes.
#[test]
fn descriptor_election_is_per_column_independent() {
    let mut session = make_sql_session();
    session.agreed_orientation(Orientation::Rows).unwrap();
    let resp = session
        .query(b("SELECT column2 AS a, column3 AS b \
             FROM (VALUES (1, 10, NULL), (2, 20, 30)) ORDER BY column1"))
        .unwrap();
    let (handle, descs) = match resp {
        QueryResponse::Header {
            handle, dimensions, ..
        } => (
            handle,
            dimensions
                .iter()
                .map(|d| String::from_utf8_lossy(&d.descriptor).to_string())
                .collect::<Vec<_>>(),
        ),
        QueryResponse::Error(error) => {
            let message = error.message().to_vec();
            panic!("error: {}", String::from_utf8_lossy(&message))
        }
    };
    assert_eq!(descs[0], "INTEGER", "column a elects from row 1");
    assert_eq!(descs[1], "INTEGER", "column b elects from row 2");
    session.close(handle).unwrap();
}

// --- TEXT that is not UTF-8 ---
//
// SQLite TEXT is whatever bytes the engine holds (`CAST(x'0001ff' AS TEXT)`
// is TEXT). The party reads it as those bytes: it is not decoded, not
// replaced, not re-described as BLOB, and reading it leaves the party able
// to answer the next statement.

/// Every result of one statement on `session`: its descriptors and every
/// fetched row, or the error text the party answered.
fn read_all(
    session: &mut Session<DirectTransport<SqlParty>>,
    sql: &str,
) -> Result<(Vec<String>, Vec<Vec<Option<Vec<u8>>>>), String> {
    let rows_orientation = session.agreed_orientation(Orientation::Rows).unwrap();
    let handle = match session.query(b(sql)).unwrap() {
        QueryResponse::Header {
            handle, dimensions, ..
        } => (
            handle,
            dimensions
                .iter()
                .map(|d| String::from_utf8_lossy(&d.descriptor).to_string())
                .collect::<Vec<_>>(),
        ),
        QueryResponse::Error(error) => {
            return Err(String::from_utf8_lossy(error.message()).to_string())
        }
    };
    let (handle, descriptors) = handle;
    let mut rows = Vec::new();
    loop {
        match session
            .fetch(&handle, Projection::All, 700, rows_orientation)
            .unwrap()
        {
            FetchResponse::Data { cells } => rows.extend(cells),
            FetchResponse::End => break,
            FetchResponse::Error(error) => {
                return Err(String::from_utf8_lossy(error.message()).to_string())
            }
        }
    }
    session.close(handle).unwrap();
    Ok((descriptors, rows))
}

fn texts_session() -> Session<DirectTransport<SqlParty>> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE tt(t TEXT);
         INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT)), (''), (NULL), ('héllo'),
                               (CAST(x'610062' AS TEXT)), (CAST(x'0001fe' AS TEXT));
         CREATE TABLE deep(n INTEGER, t TEXT);
         WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 2000)
         INSERT INTO deep SELECT n, CASE WHEN n = 1500 THEN CAST(x'c3' AS TEXT) ELSE 'ok' END FROM s;",
    )
    .unwrap();
    let client = Client::new(DirectTransport::new(SqlParty::new(Arc::new(Mutex::new(
        conn,
    )))));
    match client
        .version(
            1_000_000,
            delightql_protocol::PROTOCOL_VERSION.to_vec(),
            300_000,
            vec![Orientation::Rows],
        )
        .expect("version handshake failed")
    {
        VersionResult::Accepted(s) => s,
        VersionResult::Rejected(error) => panic!("version rejected: {}", error.message_str()),
    }
}

/// A declared TEXT column's first row: the streaming road with no
/// election. The cells are the stored bytes, the descriptor stays TEXT,
/// and the same party answers the next statement.
#[test]
fn text_that_is_not_utf8_crosses_as_its_bytes_and_the_party_answers_on() {
    let mut session = texts_session();
    let (descriptors, rows) = read_all(&mut session, "SELECT t FROM tt").unwrap();
    assert_eq!(descriptors, ["TEXT"]);
    let cells: Vec<Option<Vec<u8>>> = rows.into_iter().map(|row| row[0].clone()).collect();
    assert_eq!(
        cells,
        [
            Some(vec![0x00, 0x01, 0xff]),
            Some(vec![]),
            None,
            Some("héllo".as_bytes().to_vec()),
            Some(b"a\0b".to_vec()),
            Some(vec![0x00, 0x01, 0xfe]),
        ]
    );
    let (_, next) = read_all(&mut session, "SELECT 7 AS x").unwrap();
    assert_eq!(next, [[int_cell(7)]]);
}

/// An undeclared column elects over the held-back leading rows: a value
/// that is not UTF-8 elects TEXT (never BLOB), from the row it is in, and
/// every held row still arrives.
#[test]
fn text_that_is_not_utf8_elects_text_inside_the_window() {
    let (desc, cells) = probe(
        "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 20) \
         SELECT CASE WHEN n = 10 THEN CAST(x'00ff' AS TEXT) END AS t FROM s ORDER BY n",
    );
    assert_eq!(desc, "TEXT");
    assert_eq!(cells.len(), 20);
    assert_eq!(cells[9], Some(vec![0x00, 0xff]));
    assert!(cells.iter().enumerate().all(|(i, c)| i == 9 || c.is_none()));
}

/// Past the election window (row 70: the column declares nothing) and past
/// the first 1024-row batch (row 1500 of a declared TEXT column): the rows
/// read after the held-back ones carry the stored bytes too, and the party
/// answers the next statement.
#[test]
fn text_that_is_not_utf8_crosses_after_the_window_and_the_first_batch() {
    let mut session = texts_session();
    let (descriptors, rows) = read_all(
        &mut session,
        "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 80) \
         SELECT CASE WHEN n = 70 THEN CAST(x'0001ff' AS TEXT) END AS t FROM s ORDER BY n",
    )
    .unwrap();
    assert_eq!(descriptors, [""]);
    assert_eq!(rows.len(), 80);
    assert_eq!(rows[69][0], Some(vec![0x00, 0x01, 0xff]));

    let (descriptors, rows) = read_all(&mut session, "SELECT n, t FROM deep ORDER BY n").unwrap();
    assert_eq!(descriptors, ["INTEGER", "TEXT"]);
    assert_eq!(rows.len(), 2000);
    assert_eq!(rows[1499], [int_cell(1500), Some(vec![0xc3])]);
    assert_eq!(rows[1500], [int_cell(1501), text_cell("ok")]);

    let (_, next) = read_all(&mut session, "SELECT 7 AS x").unwrap();
    assert_eq!(next, [[int_cell(7)]]);
}
