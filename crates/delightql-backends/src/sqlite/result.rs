// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! A statement's result as SQLite answers it: every cell absent (SQL NULL)
//! or the engine's own bytes, and every column described by its declared
//! type or, lacking one, by the storage class of its first non-NULL value.
//!
//! The one reading every SQLite result road takes: the streaming relay
//! party, the browser's buffered party, and a SQLite connection answering
//! a statement's result on core's imported road.

use rusqlite::types::ValueRef;

/// One result cell: `None` is SQL NULL, a present cell is bytes.
pub type Cell = Option<Vec<u8>>;

/// Undeclared-column descriptor election window. An undeclared column
/// (expression, aggregate, CTE result — SQLite reports no declared type)
/// elects its storage class from its FIRST NON-NULL value; at most this
/// many leading rows are examined looking for one. A column with no
/// non-NULL value inside the window declares nothing. Bounding the window
/// is what lets a streaming reader hold back only that many rows.
pub const DESCRIPTOR_PEEK_ROWS: usize = 64;

/// One SQLite value as a result cell, with the storage class SQLite reports
/// for it ("" for NULL: a null declares nothing about its column).
///
/// TEXT is the bytes the engine holds. SQLite does not promise they are
/// UTF-8 (`CAST(x'0001ff' AS TEXT)` is TEXT), so they are never decoded
/// here: a TEXT cell that is not UTF-8 is still TEXT, and a reader that
/// wants characters decodes at its own boundary.
pub fn cell(value: ValueRef<'_>) -> (Cell, &'static str) {
    match value {
        ValueRef::Null => (None, ""),
        ValueRef::Integer(n) => (Some(n.to_string().into_bytes()), "INTEGER"),
        ValueRef::Real(f) => (Some(f.to_string().into_bytes()), "REAL"),
        ValueRef::Text(bytes) => (Some(bytes.to_vec()), "TEXT"),
        ValueRef::Blob(bytes) => (Some(bytes.to_vec()), "BLOB"),
    }
}

/// One SQLite value with the storage class SQLite reports for it, TEXT as
/// the bytes the engine holds: [`cell`]'s reading for a reader that admits
/// text itself, with numbers as numbers.
pub fn stored(value: ValueRef<'_>) -> delightql_types::StoredValue {
    use delightql_types::StoredValue;
    match value {
        ValueRef::Null => StoredValue::Null,
        ValueRef::Integer(n) => StoredValue::Integer(n),
        ValueRef::Real(f) => StoredValue::Real(f),
        ValueRef::Text(bytes) => StoredValue::Text(bytes.to_vec()),
        ValueRef::Blob(bytes) => StoredValue::Blob(bytes.to_vec()),
    }
}

/// Every cell of one row, with each value's storage class.
pub fn row_cells(row: &rusqlite::Row<'_>) -> rusqlite::Result<Vec<(Cell, &'static str)>> {
    let count = row.as_ref().column_count();
    (0..count)
        .map(|index| Ok(cell(row.get_ref(index)?)))
        .collect()
}

/// A prepared statement's column names and declared types, "" where the
/// engine reports none.
pub fn heading(statement: &rusqlite::Statement<'_>) -> (Vec<String>, Vec<String>) {
    let names = statement
        .column_names()
        .iter()
        .map(|name| name.to_string())
        .collect();
    let declared = statement
        .columns()
        .iter()
        .map(|column| column.decl_type().unwrap_or("").to_string())
        .collect();
    (names, declared)
}

/// The descriptor election over a result's leading rows.
///
/// A declared type wins. An undeclared column takes the storage class of
/// its first non-NULL value among the first [`DESCRIPTOR_PEEK_ROWS`] rows,
/// independently of every other column; NULL declares nothing, so a
/// NULL-leading column does not inherit "" from its first row. Electing on
/// the first row regardless would make `_(x @ 5; null)` and
/// `_(x @ null; 5)` describe one relation two ways.
pub struct Election {
    descriptors: Vec<String>,
    open: usize,
    rows: usize,
}

impl Election {
    pub fn new(declared: Vec<String>) -> Self {
        let open = declared.iter().filter(|d| d.is_empty()).count();
        Election {
            descriptors: declared,
            open,
            rows: 0,
        }
    }

    /// Whether the election is over: every column described, or the
    /// window spent.
    pub fn settled(&self) -> bool {
        self.open == 0 || self.rows >= DESCRIPTOR_PEEK_ROWS
    }

    /// One more leading row. A row past the window elects nothing.
    pub fn observe(&mut self, row: &[(Cell, &'static str)]) {
        if self.settled() {
            return;
        }
        self.rows += 1;
        for (descriptor, (_, class)) in self.descriptors.iter_mut().zip(row) {
            if descriptor.is_empty() && !class.is_empty() {
                *descriptor = class.to_string();
                self.open -= 1;
            }
        }
    }

    pub fn descriptors(self) -> Vec<String> {
        self.descriptors
    }
}

/// A statement's whole result, read to its end or to the engine's refusal
/// of a row.
pub struct Answered {
    pub columns: Vec<String>,
    pub descriptors: Vec<String>,
    pub rows: Vec<Vec<Cell>>,
    /// The engine's refusal of a row after the heading was known: the rows
    /// before it are read, and the result ends in it.
    pub stopped: Option<rusqlite::Error>,
}

/// Run a prepared statement to completion and read its result: the
/// buffered reading. A statement with no columns runs and answers no rows.
pub fn answer(statement: &mut rusqlite::Statement<'_>) -> rusqlite::Result<Answered> {
    let (columns, declared) = heading(statement);
    let mut election = Election::new(declared);
    let mut rows = Vec::new();
    let mut stopped = None;
    let mut stepping = statement.query([])?;
    loop {
        match stepping.next() {
            Ok(Some(row)) => match row_cells(row) {
                Ok(read) => {
                    election.observe(&read);
                    rows.push(read.into_iter().map(|(cell, _)| cell).collect());
                }
                Err(error) => {
                    stopped = Some(error);
                    break;
                }
            },
            Ok(None) => break,
            Err(error) => {
                stopped = Some(error);
                break;
            }
        }
    }
    Ok(Answered {
        columns,
        descriptors: election.descriptors(),
        rows,
        stopped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answered(sql: &str) -> Answered {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE tt(t TEXT);
                 INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT)), (''), (NULL),
                                       (CAST(x'68c3a96c6c6f' AS TEXT)), (CAST(x'610062' AS TEXT));
                 CREATE TABLE late(n INTEGER, t);
                 WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 70)
                 INSERT INTO late SELECT n, CASE WHEN n >= 66 THEN CAST(x'c3' AS TEXT) END FROM s;",
            )
            .unwrap();
        let mut statement = connection.prepare(sql).unwrap();
        answer(&mut statement).unwrap()
    }

    /// TEXT is the engine's bytes, whatever they are: not decoded, not
    /// replaced, and still described as TEXT.
    #[test]
    fn text_cells_are_the_bytes_the_engine_holds() {
        let result = answered("SELECT t FROM tt");
        assert_eq!(result.descriptors, ["TEXT"]);
        let cells: Vec<Cell> = result.rows.into_iter().map(|row| row[0].clone()).collect();
        assert_eq!(
            cells,
            [
                Some(vec![0x00, 0x01, 0xff]),
                Some(vec![]),
                None,
                Some("héllo".as_bytes().to_vec()),
                Some(b"a\0b".to_vec()),
            ]
        );
        assert!(result.stopped.is_none());
    }

    /// An undeclared column elects TEXT from a value that is not UTF-8,
    /// never BLOB: the storage class is the engine's, not a guess from the
    /// bytes.
    #[test]
    fn invalid_utf8_text_elects_text() {
        let result = answered("SELECT CAST(x'0001ff' AS TEXT) AS t, x'0001ff' AS b");
        assert_eq!(result.descriptors, ["TEXT", "BLOB"]);
        assert_eq!(
            result.rows,
            [[Some(vec![0x00, 0x01, 0xff]), Some(vec![0x00, 0x01, 0xff])]]
        );
    }

    /// The window is a bound on election, not on reading: a first non-NULL
    /// past it elects nothing, and its row still arrives as its bytes.
    #[test]
    fn a_value_past_the_window_is_read_but_elects_nothing() {
        let result = answered("SELECT n, t FROM late ORDER BY n");
        assert_eq!(result.descriptors, ["INTEGER", ""]);
        assert_eq!(result.rows.len(), 70);
        assert_eq!(result.rows[64][1], None);
        assert_eq!(result.rows[65][1], Some(vec![0xc3]));
    }
}
