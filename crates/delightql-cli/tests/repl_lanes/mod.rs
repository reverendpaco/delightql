// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! What the in-process REPL lanes (`repl_state_machine`, `repl_faults`)
//! share: a seeded generator, the suite's seed files, a fresh state over a
//! copy of the corpus `core` fixture, and snapshot reads of the client
//! database.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use delightql_cli::client::context::Mode;
use delightql_cli::client::database::ClientDatabase;
use delightql_cli::output_format::OutputFormat;
use delightql_cli::repl::commands::ReplState;
use delightql_cli::repl::config::ReplParserBudgets;
use delightql_cli::repl::parser_worker::ParserWorkerController;

/// A deterministic generator: the seed is the sequence.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    pub fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

pub fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A seed file's texts: the last tab-separated cell, unescaped.
pub fn texts(relative: &str) -> Vec<String> {
    let path = repo().join(relative);
    let body = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    body.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .skip(1)
        .map(|line| {
            let cell = line.rsplit('\t').next().unwrap();
            let mut out = String::new();
            let mut chars = cell.chars();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    match chars.next() {
                        Some('n') => out.push('\n'),
                        Some('t') => out.push('\t'),
                        Some('\\') => out.push('\\'),
                        other => panic!("{relative}: unknown escape {other:?}"),
                    }
                } else {
                    out.push(c);
                }
            }
            out
        })
        .collect()
}

/// The sampled corpus texts whose fixture is `core`, the world these lanes
/// run in.
pub fn core_queries() -> Vec<String> {
    let path = repo().join("new_test_suite/repl/seeds/sample.tsv");
    let body = std::fs::read_to_string(&path).unwrap();
    let all = texts("new_test_suite/repl/seeds/sample.tsv");
    body.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .skip(1)
        .zip(all)
        .filter(|(line, _)| line.split('\t').nth(2) == Some("new_test_suite/databases/core.sqlite"))
        .map(|(_, text)| text)
        .collect()
}

/// A REPL state over a fresh copy of the `core` fixture and a private
/// client database, its parser worker the real `dql` binary.
pub fn fresh_state() -> (ReplState, Arc<ClientDatabase>, tempfile::TempDir) {
    let world = tempfile::tempdir().expect("world");
    let db_path = world.path().join("core.sqlite");
    std::fs::copy(
        repo().join("new_test_suite/databases/core.sqlite"),
        &db_path,
    )
    .expect("the core fixture");
    let repl_db = Arc::new(ClientDatabase::open_on(Mode::Other).unwrap());
    let mut state = ReplState::new_over(
        Some(db_path.to_string_lossy().into_owned()),
        OutputFormat::Table,
        None,
        Some(Arc::clone(&repl_db)),
    )
    .expect("repl state");
    state.parser_worker = Arc::new(controller(&state));
    (state, repl_db, world)
}

/// A parser worker controller as the state's own: its policy and its
/// client database, the real binary.
pub fn controller(state: &ReplState) -> ParserWorkerController {
    ParserWorkerController::new_with_executable(
        PathBuf::from(env!("CARGO_BIN_EXE_dql")),
        ReplParserBudgets::measured_defaults(),
        Arc::clone(state.config().editor_helper_policy()),
        state.repl_db.clone(),
    )
}

/// A read-only copy of the client database.
pub fn snapshot(db: &ClientDatabase) -> rusqlite::Connection {
    let image = db.serialize().expect("serialize");
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.deserialize_read_exact("main", &image[..], image.len(), false)
        .unwrap();
    conn
}

/// `(value, source)` of one option row.
pub fn option_row(db: &ClientDatabase, name: &str) -> (String, String) {
    snapshot(db)
        .query_row(
            "SELECT value, source FROM option WHERE name = ?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap_or_else(|e| panic!("option row {name}: {e}"))
}

/// The summed occurrences of the incidents a WHERE clause selects: rows
/// are deduplicated by specimen, so a repeat counts here, not as a row.
pub fn occurrences(db: &ClientDatabase, filter: &str) -> i64 {
    snapshot(db)
        .query_row(
            &format!("SELECT COALESCE(SUM(occurrence_count), 0) FROM incident WHERE {filter}"),
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// A sequence on its own thread under an outer deadline, so a hang fails
/// with the recorded inputs instead of stalling the harness.
pub fn bounded(
    lane: &str,
    record_name: &str,
    deadline: std::time::Duration,
    run: impl FnOnce(&Path) + Send + 'static,
) {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(lane);
    std::fs::create_dir_all(&dir).unwrap();
    let record = dir.join(record_name);
    let (tx, rx) = std::sync::mpsc::channel();
    let thread_record = record.clone();
    std::thread::Builder::new()
        .name(format!("{lane}-{record_name}"))
        .spawn(move || {
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&thread_record)));
            let _ = tx.send(result.map_err(|p| {
                p.downcast_ref::<String>()
                    .cloned()
                    .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default()
            }));
        })
        .unwrap();
    match rx.recv_timeout(deadline) {
        Ok(Ok(())) => {}
        Ok(Err(why)) => panic!("{why}"),
        Err(_) => panic!(
            "{lane} {record_name} did not finish within {deadline:?}; the inputs so far: {}",
            record.display()
        ),
    }
}
