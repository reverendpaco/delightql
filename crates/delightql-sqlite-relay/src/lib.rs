// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
// SqlParty — Back-End Seam
//
// Receives raw SQL, executes it against rusqlite with a live cursor,
// and streams results in batches through protocol terms. No full
// materialization — a worker thread owns the cursor and sends batches
// through a bounded channel.
//
// The self-referential struct problem (Statement<'conn> borrows Connection,
// Rows<'stmt> borrows Statement) is solved by spawning one worker thread
// per query. The thread owns the MutexGuard, Statement, and Rows iterator.
// The main thread holds the Receiver.

use std::collections::{HashMap, VecDeque};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use delightql_protocol::{
    resolve_projection, ByteSeq, Cell, ClientTerm, Dimension, Handle, Handler, MetaItem,
    Orientation, Projection, ServerTerm, WireError,
};
use delightql_types::diagnostic::{DelightQLError, Sqlite, SqliteNative};

pub mod siso;

#[cfg(test)]
mod tests;

const BATCH_SIZE: usize = 1024;

// --- StreamBatch ---

enum StreamBatch {
    Rows(Vec<Vec<Cell>>),
    Done,
    Error(DelightQLError),
}

// --- CursorState ---

struct CursorState {
    columns: Vec<String>,
    buffer: VecDeque<Vec<Cell>>,
    receiver: mpsc::Receiver<StreamBatch>,
    exhausted: bool,
}

// --- SqlParty ---

pub struct SqlParty {
    connection: Arc<Mutex<rusqlite::Connection>>,
    handles: HashMap<Handle, CursorState>,
    next_handle_id: u64,
}

use delightql_backends::sqlite::error::engine_refusal as engine_error;
use delightql_backends::sqlite::result;

/// Append the DQL-side remedy to an engine message that has one, keeping
/// the identity the engine's code determined.
fn teach(diagnostic: DelightQLError) -> DelightQLError {
    match diagnostic {
        DelightQLError::Target(delightql_types::diagnostic::Target::Sqlite(Sqlite::Native(
            native,
        ))) => {
            let taught = delightql_types::teach_runtime_message(native.message().to_string());
            match SqliteNative::new(native.extended_code(), taught) {
                Some(native) => Sqlite::Native(native).into(),
                None => Sqlite::Native(native).into(),
            }
        }
        DelightQLError::Target(delightql_types::diagnostic::Target::Sqlite(Sqlite::Engine {
            message,
        })) => Sqlite::Engine {
            message: delightql_types::teach_runtime_message(message),
        }
        .into(),
        other => other,
    }
}

fn error_term(diagnostic: DelightQLError) -> ServerTerm {
    ServerTerm::Error(WireError::of(&diagnostic))
}

impl SqlParty {
    pub fn new(connection: Arc<Mutex<rusqlite::Connection>>) -> Self {
        SqlParty {
            connection,
            handles: HashMap::new(),
            next_handle_id: 1,
        }
    }

    fn handle_query(&mut self, text: ByteSeq) -> ServerTerm {
        let sql = match String::from_utf8(text) {
            Ok(s) => s,
            Err(e) => {
                return error_term(
                    Sqlite::ProtocolText {
                        message: format!("invalid UTF-8: {}", e),
                    }
                    .into(),
                )
            }
        };

        let (tx, rx) = mpsc::sync_channel::<StreamBatch>(2);
        // Oneshot for column metadata (sync handshake)
        let (col_tx, col_rx) =
            mpsc::sync_channel::<Result<(Vec<String>, Vec<String>), DelightQLError>>(1);

        let conn = Arc::clone(&self.connection);
        thread::spawn(move || {
            let guard = conn.lock().unwrap();
            let mut stmt = match guard.prepare(&sql) {
                Ok(s) => s,
                Err(e) => {
                    let _ = col_tx.send(Err(engine_error(e)));
                    return;
                }
            };

            // DML (INSERT/UPDATE/DELETE without RETURNING) has column_count == 0.
            // Query (SELECT, or DML with RETURNING) has column_count > 0.
            if stmt.column_count() == 0 {
                // DML: execute and synthesize affected_rows relation
                match stmt.execute([]) {
                    Ok(_) => {
                        let affected = guard.changes();
                        if col_tx
                            .send(Ok((
                                vec!["affected_rows".to_string()],
                                vec!["INTEGER".to_string()],
                            )))
                            .is_err()
                        {
                            return;
                        }
                        let v = (affected as i64).to_string().into_bytes();
                        let _ = tx.send(StreamBatch::Rows(vec![vec![Some(v)]]));
                        let _ = tx.send(StreamBatch::Done);
                    }
                    Err(e) => {
                        let _ = col_tx.send(Err(engine_error(e)));
                    }
                }
                return;
            }

            // Query: extract column names and declared types, then stream rows.
            let (columns, declared_types) = result::heading(&stmt);

            let mut rows = match stmt.query([]) {
                Ok(r) => r,
                Err(e) => {
                    let _ = col_tx.send(Err(engine_error(e)));
                    return;
                }
            };

            // An undeclared column elects its descriptor over the leading
            // rows (`result::Election`); those rows are held back until the
            // election settles, then flush ahead of the rest. The window
            // bounds what is held: the all-non-NULL common case holds one
            // row, and streaming is kept.
            let mut election = result::Election::new(declared_types);
            let mut buffer: VecDeque<Vec<Cell>> = VecDeque::new();
            let mut stream_done = false;
            let mut refused = None;
            while !election.settled() {
                match rows
                    .next()
                    .and_then(|row| row.map(result::row_cells).transpose())
                {
                    Ok(Some(read)) => {
                        election.observe(&read);
                        buffer.push_back(read.into_iter().map(|(cell, _)| cell).collect());
                    }
                    Ok(None) => {
                        stream_done = true;
                        break;
                    }
                    Err(e) => {
                        // First-step failure: headers go out, then the error —
                        // same shape as a mid-stream step failure.
                        refused = Some(e);
                        break;
                    }
                }
            }
            if col_tx.send(Ok((columns, election.descriptors()))).is_err() {
                return; // receiver dropped
            }
            if let Some(e) = refused {
                let _ = tx.send(StreamBatch::Error(engine_error(e)));
                return;
            }

            loop {
                let mut batch = Vec::with_capacity(BATCH_SIZE);
                // Flush buffered peek rows first, then pull fresh ones.
                while batch.len() < BATCH_SIZE {
                    match buffer.pop_front() {
                        Some(row) => batch.push(row),
                        None => break,
                    }
                }
                while !stream_done && batch.len() < BATCH_SIZE {
                    match rows
                        .next()
                        .and_then(|row| row.map(result::row_cells).transpose())
                    {
                        Ok(Some(read)) => {
                            batch.push(read.into_iter().map(|(cell, _)| cell).collect());
                        }
                        Ok(None) => stream_done = true,
                        Err(e) => {
                            let _ = tx.send(StreamBatch::Error(engine_error(e)));
                            return;
                        }
                    }
                }

                if batch.is_empty() {
                    let _ = tx.send(StreamBatch::Done);
                    return;
                }

                let is_last = stream_done && buffer.is_empty();
                if tx.send(StreamBatch::Rows(batch)).is_err() {
                    return; // receiver dropped (Close)
                }
                if is_last {
                    let _ = tx.send(StreamBatch::Done);
                    return;
                }
            }
        });

        // Wait for column metadata from worker
        let (columns, declared_types) = match col_rx.recv() {
            Ok(Ok(meta)) => meta,
            Ok(Err(e)) => return error_term(e),
            Err(_) => {
                return error_term(
                    Sqlite::Worker {
                        message: "worker thread died before sending columns".to_string(),
                    }
                    .into(),
                )
            }
        };

        let handle_id = self.next_handle_id;
        self.next_handle_id += 1;
        let handle: Handle = format!("sql{}", handle_id).into_bytes();

        let dimensions: Vec<Dimension> = columns
            .iter()
            .zip(declared_types.iter())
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
            CursorState {
                columns,
                buffer: VecDeque::new(),
                receiver: rx,
                exhausted: false,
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
            None => return error_term(Sqlite::UnknownHandle.into()),
        };

        let count = count as usize;

        // Fill buffer from channel until we have enough or stream is exhausted
        while state.buffer.len() < count && !state.exhausted {
            match state.receiver.recv() {
                Ok(StreamBatch::Rows(batch)) => {
                    for row in batch {
                        state.buffer.push_back(row);
                    }
                }
                Ok(StreamBatch::Done) => {
                    state.exhausted = true;
                }
                Ok(StreamBatch::Error(diagnostic)) => {
                    // The ENGINE refused a row mid-stream (e.g. a json()
                    // call hit malformed text): its own identity, with the
                    // DQL-side teaching appended where the message has one.
                    return error_term(teach(diagnostic));
                }
                Err(_) => {
                    // The stream ends only on the worker's `Done`: a channel
                    // closed before it is the worker's death, and the rows
                    // already received are not the result.
                    state.exhausted = true;
                    return error_term(
                        Sqlite::Worker {
                            message: "worker thread died before ending its rows".to_string(),
                        }
                        .into(),
                    );
                }
            }
        }

        let n = std::cmp::min(count, state.buffer.len());
        if n == 0 {
            return ServerTerm::End;
        }

        let rows: Vec<Vec<Cell>> = state.buffer.drain(..n).collect();
        let col_indices = resolve_projection(&projection, &state.columns);

        let cells: Vec<Vec<Cell>> = match orientation {
            Orientation::Rows => rows
                .iter()
                .map(|row| col_indices.iter().map(|&ci| row[ci].clone()).collect())
                .collect(),
            Orientation::Columns => {
                return error_term(
                    Sqlite::Orientation {
                        message: "orientation Columns not supported".to_string(),
                    }
                    .into(),
                )
            }
        };

        ServerTerm::Data { cells }
    }

    fn handle_stat(&self, handle: Handle) -> ServerTerm {
        if !self.handles.contains_key(&handle) {
            return error_term(Sqlite::UnknownHandle.into());
        }
        ServerTerm::Metadata {
            items: vec![MetaItem::Backend(
                b"sqlite".to_vec(),
                b"sql-adapter".to_vec(),
            )],
        }
    }

    fn handle_close(&mut self, handle: Handle) -> ServerTerm {
        if self.handles.remove(&handle).is_some() {
            // Receiver dropped → worker thread's send() returns Err → thread exits
            ServerTerm::Ok { count_hint: 0 }
        } else {
            error_term(Sqlite::UnknownHandle.into())
        }
    }
}

impl Handler for SqlParty {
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
                    error_term(
                        Sqlite::Orientation {
                            message: "no common orientation".to_string(),
                        }
                        .into(),
                    )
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

            ClientTerm::Prepare { .. } => error_term(
                Sqlite::Unimplemented {
                    message: "Prepare not implemented in SqlParty".to_string(),
                }
                .into(),
            ),

            ClientTerm::Offer { .. } => error_term(
                Sqlite::Unimplemented {
                    message: "Offer not implemented in SqlParty".to_string(),
                }
                .into(),
            ),
        }
    }
}
