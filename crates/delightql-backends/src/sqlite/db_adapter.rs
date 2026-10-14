// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
// SQLite adapter implementing DelightQL database traits
//
// This module adapts rusqlite to work with DelightQL's DatabaseConnection trait.

use super::engine_error;
use delightql_types::diagnostic::Runtime;
use delightql_types::{
    ConnectionAnswer, DatabaseConnection, DbValue, Result as DelightQLResult, StatedColumn,
    StoredValue,
};
use rusqlite::{Connection, Error as RusqliteError};
use std::sync::{Arc, Mutex};

/// Convert rusqlite ValueRef to DbValue
fn rusqlite_value_to_db_value(value: rusqlite::types::ValueRef<'_>) -> DbValue {
    use rusqlite::types::ValueRef;

    match value {
        ValueRef::Null => DbValue::Null,
        ValueRef::Integer(i) => DbValue::Integer(i),
        ValueRef::Real(f) => DbValue::Real(f),
        ValueRef::Text(s) => DbValue::Text(String::from_utf8_lossy(s).to_string()),
        ValueRef::Blob(b) => DbValue::Blob(b.to_vec()),
    }
}

/// Convert DbValue to rusqlite Value for parameter binding
fn db_value_to_rusqlite(value: &DbValue) -> rusqlite::types::Value {
    match value {
        DbValue::Null => rusqlite::types::Value::Null,
        DbValue::Integer(i) => rusqlite::types::Value::Integer(*i),
        DbValue::Real(f) => rusqlite::types::Value::Real(*f),
        DbValue::Text(s) => rusqlite::types::Value::Text(s.clone()),
        DbValue::Blob(b) => rusqlite::types::Value::Blob(b.clone()),
    }
}

/// SQLite database connection adapter
pub struct SqliteConnection {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteConnection {
    /// Create a new SQLite connection adapter
    pub fn new(conn: Arc<Mutex<Connection>>) -> Self {
        SqliteConnection { conn }
    }

    /// Create from a database path
    pub fn open(path: &str) -> DelightQLResult<Self> {
        let conn =
            Connection::open(path).map_err(|e| engine_error("Failed to open database", e))?;

        Ok(SqliteConnection {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Get the underlying Arc<Mutex<Connection>>
    pub fn get_connection_arc(&self) -> Arc<Mutex<Connection>> {
        self.conn.clone()
    }
}

impl DatabaseConnection for SqliteConnection {
    fn execute(&self, sql: &str, params: &[DbValue]) -> DelightQLResult<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        let rusqlite_params: Vec<rusqlite::types::Value> =
            params.iter().map(db_value_to_rusqlite).collect();

        let params_refs: Vec<&dyn rusqlite::ToSql> = rusqlite_params
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();

        conn.execute(sql, params_refs.as_slice())
            .map_err(|e| engine_error("Execute failed", e))
    }

    fn last_insert_rowid(&self) -> DelightQLResult<i64> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        Ok(conn.last_insert_rowid())
    }

    /// `delightql-bytes://` mounts attach a fresh in-memory schema and
    /// deserialize a static SQLite image into it, read-only, referencing
    /// the `include_bytes!` buffer in place — zero copies, zero disk. On
    /// deserialize failure the alias is detached so nothing is left
    /// behind.
    fn attach_static_bytes(&self, schema_alias: &str, bytes: &'static [u8]) -> DelightQLResult<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        conn.execute(
            &format!("ATTACH DATABASE ':memory:' AS '{}'", schema_alias),
            [],
        )
        .map_err(|e| {
            engine_error(
                &format!("Failed to attach in-memory schema '{}'", schema_alias),
                e,
            )
        })?;

        if let Err(e) = conn.deserialize_bytes(schema_alias, bytes) {
            let _ = conn.execute(&format!("DETACH DATABASE '{}'", schema_alias), []);
            return Err(engine_error(
                &format!(
                    "Failed to deserialize static image into schema '{}'",
                    schema_alias
                ),
                e,
            ));
        }
        Ok(())
    }

    /// Owned-buffer variant: the image is copied into SQLite-allocated
    /// memory (`deserialize_read_exact`: sqlite3_malloc + FREEONCLOSE).
    /// For runtime-built images like the CLI surface database.
    ///
    /// Deliberately WRITABLE at the engine level (unlike the static
    /// variant): `BEGIN IMMEDIATE` acquires locks on EVERY attached
    /// database, and a READONLY deserialized member makes every such
    /// transaction on the connection fail with SQLITE_READONLY — which
    /// would break imprint! (and any other IMMEDIATE user) for the whole
    /// session. The not-for-writing contract on this schema is the
    /// host's convention, not a SQLite-level guarantee. (A
    /// delightql-level DML gate on bytes-mounted namespaces is the
    /// recorded follow-up.)
    fn attach_bytes_copied(&self, schema_alias: &str, bytes: &[u8]) -> DelightQLResult<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        conn.execute(
            &format!("ATTACH DATABASE ':memory:' AS '{}'", schema_alias),
            [],
        )
        .map_err(|e| {
            engine_error(
                &format!("Failed to attach in-memory schema '{}'", schema_alias),
                e,
            )
        })?;

        if let Err(e) = conn.deserialize_read_exact(schema_alias, bytes, bytes.len(), false) {
            let _ = conn.execute(&format!("DETACH DATABASE '{}'", schema_alias), []);
            return Err(engine_error(
                &format!("Failed to deserialize image into schema '{}'", schema_alias),
                e,
            ));
        }
        Ok(())
    }

    fn query_row_values(
        &self,
        sql: &str,
        params: &[DbValue],
    ) -> DelightQLResult<Option<Vec<DbValue>>> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        let rusqlite_params: Vec<rusqlite::types::Value> =
            params.iter().map(db_value_to_rusqlite).collect();

        let params_refs: Vec<&dyn rusqlite::ToSql> = rusqlite_params
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();

        match conn.query_row(sql, params_refs.as_slice(), |row| {
            let column_count = row.as_ref().column_count();
            let mut values = Vec::with_capacity(column_count);

            for i in 0..column_count {
                let value = row.get_ref(i).map_err(|e| {
                    RusqliteError::ToSqlConversionFailure(Box::new(engine_error(
                        "Failed to get column value",
                        e,
                    )))
                })?;
                values.push(rusqlite_value_to_db_value(value));
            }

            Ok(values)
        }) {
            Ok(values) => Ok(Some(values)),
            Err(RusqliteError::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(engine_error("Query failed", e)),
        }
    }

    fn query_all_rows(
        &self,
        sql: &str,
        params: &[DbValue],
    ) -> DelightQLResult<(Vec<String>, Vec<Vec<DbValue>>)> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;

        let rusqlite_params: Vec<rusqlite::types::Value> =
            params.iter().map(db_value_to_rusqlite).collect();
        let params_refs: Vec<&dyn rusqlite::ToSql> = rusqlite_params
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();

        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| engine_error("Failed to prepare query", e))?;

        let column_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();

        let rows = stmt
            .query_map(params_refs.as_slice(), |row| {
                let mut values = Vec::with_capacity(column_names.len());
                for idx in 0..column_names.len() {
                    values.push(rusqlite_value_to_db_value(row.get_ref(idx)?));
                }
                Ok(values)
            })
            .map_err(|e| engine_error("Query execution failed", e))?;

        let mut result_rows = Vec::new();
        for row_result in rows {
            result_rows.push(row_result.map_err(|e| engine_error("Failed to fetch row", e))?);
        }

        Ok((column_names, result_rows))
    }

    /// Every row as SQLite stored each value (`super::result::stored`): TEXT
    /// stays its bytes, so a reader admitting text judges what the engine
    /// holds. `query_all_rows` decodes TEXT and would replace bytes that are
    /// not UTF-8 before any admission saw them.
    fn query_stored_rows(
        &self,
        sql: &str,
    ) -> DelightQLResult<(Vec<String>, Vec<Vec<StoredValue>>)> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| engine_error("Failed to prepare query", e))?;
        let column_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
        let rows = stmt
            .query_map([], |row| {
                (0..column_names.len())
                    .map(|idx| Ok(super::result::stored(row.get_ref(idx)?)))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|e| engine_error("Query execution failed", e))?;
        let mut result_rows = Vec::new();
        for row_result in rows {
            result_rows.push(row_result.map_err(|e| engine_error("Failed to fetch row", e))?);
        }
        Ok((column_names, result_rows))
    }

    /// A statement's result as the engine answers it, read as the relay
    /// party reads one (`super::result`): every TEXT cell its stored bytes,
    /// every column its declared type or elected storage class. A value
    /// reading (`query_all_rows`) would decode TEXT and lose bytes that are
    /// not UTF-8.
    fn query_answer(&self, sql: &str) -> DelightQLResult<ConnectionAnswer> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| Runtime::poisoned("Connection mutex poisoned", e))?;
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| engine_error("Failed to prepare query", e))?;
        let answered = super::result::answer(&mut stmt)
            .map_err(|e| engine_error("Query execution failed", e))?;
        if let Some(e) = answered.stopped {
            return Err(engine_error("Failed to fetch row", e));
        }
        let columns = answered
            .columns
            .into_iter()
            .zip(answered.descriptors)
            .enumerate()
            .map(|(index, (name, descriptor))| StatedColumn {
                position: index as u64 + 1,
                name: name.into_bytes(),
                descriptor: descriptor.into_bytes(),
                minted: false,
            })
            .collect();
        Ok(ConnectionAnswer::Cells {
            columns,
            rows: answered.rows,
        })
    }
}

// Note: DatabaseConnectionExt is automatically implemented for SqliteConnection
// via the blanket implementation in delightql_types::db_traits.
// The blanket impl provides query_row() and query() methods using query_row_values().

#[cfg(test)]
mod tests {
    use super::*;

    /// A statement's result on this connection is the engine's own cells:
    /// TEXT that is not UTF-8 stays its bytes and is described as TEXT;
    /// a declared type is the descriptor; NULL stays absent.
    #[test]
    fn a_statement_result_is_the_engines_cells() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE tt(t TEXT, v VARCHAR(5));
             INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT), 'a'), (NULL, NULL), ('', 'héllo');",
        )
        .unwrap();
        let connection = SqliteConnection::new(Arc::new(Mutex::new(conn)));
        let ConnectionAnswer::Cells { columns, rows } = connection
            .query_answer("SELECT t, v, CAST(x'c3' AS TEXT) AS e FROM tt")
            .unwrap()
        else {
            panic!("a SQLite statement result is answered as cells");
        };
        let stated: Vec<(u64, &[u8], &[u8])> = columns
            .iter()
            .map(|c| (c.position, c.name.as_slice(), c.descriptor.as_slice()))
            .collect();
        assert_eq!(
            stated,
            [
                (1, &b"t"[..], &b"TEXT"[..]),
                (2, &b"v"[..], &b"VARCHAR(5)"[..]),
                (3, &b"e"[..], &b"TEXT"[..]),
            ]
        );
        assert_eq!(
            rows,
            [
                vec![
                    Some(vec![0x00, 0x01, 0xff]),
                    Some(b"a".to_vec()),
                    Some(vec![0xc3])
                ],
                vec![None, None, Some(vec![0xc3])],
                vec![
                    Some(vec![]),
                    Some("héllo".as_bytes().to_vec()),
                    Some(vec![0xc3])
                ],
            ]
        );
    }

    /// A statement without columns runs and answers an empty result, as the
    /// value reading did; an engine refusal keeps its identity.
    #[test]
    fn a_statement_without_columns_runs_and_a_refusal_keeps_its_identity() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE n(x INTEGER);").unwrap();
        let connection = SqliteConnection::new(Arc::new(Mutex::new(conn)));
        let ConnectionAnswer::Cells { columns, rows } =
            connection.query_answer("INSERT INTO n VALUES (1)").unwrap()
        else {
            panic!("cells");
        };
        assert!(columns.is_empty() && rows.is_empty());
        let (_, counted) = connection
            .query_all_rows("SELECT count(*) FROM n", &[])
            .unwrap();
        assert!(
            matches!(counted.as_slice(), [row] if matches!(row.as_slice(), [DbValue::Integer(1)]))
        );
        let refused = connection
            .query_answer("SELECT * FROM missing")
            .unwrap_err();
        assert!(
            refused.to_string().contains("no such table: missing"),
            "{refused}"
        );
    }

    /// The stored reading keeps each value's class as SQLite reports it and
    /// TEXT as its bytes: TEXT that is not UTF-8 is still TEXT, and nothing
    /// is replaced. The typed reading of the same row decodes it.
    #[test]
    fn the_stored_reading_keeps_text_as_its_bytes() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE s(a, b, c, d, e);
             INSERT INTO s VALUES (CAST(x'5fff29' AS TEXT), x'00ff', 7, 1.5, NULL), ('é', 'ok', NULL, NULL, NULL);",
        )
        .unwrap();
        let connection = SqliteConnection::new(Arc::new(Mutex::new(conn)));
        let (columns, rows) = connection.query_stored_rows("SELECT * FROM s").unwrap();
        assert_eq!(columns, ["a", "b", "c", "d", "e"]);
        assert_eq!(
            rows,
            [
                vec![
                    StoredValue::Text(vec![0x5f, 0xff, 0x29]),
                    StoredValue::Blob(vec![0x00, 0xff]),
                    StoredValue::Integer(7),
                    StoredValue::Real(1.5),
                    StoredValue::Null,
                ],
                vec![
                    StoredValue::Text("é".as_bytes().to_vec()),
                    StoredValue::Text(b"ok".to_vec()),
                    StoredValue::Null,
                    StoredValue::Null,
                    StoredValue::Null,
                ],
            ]
        );
        let (_, decoded) = connection
            .query_all_rows("SELECT a FROM s LIMIT 1", &[])
            .unwrap();
        assert!(matches!(decoded[0][0], DbValue::Text(ref s) if s == "_\u{FFFD})"));
    }
}
