// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The exit road: the three session files, each a projection of tables,
//! written once per process wherever the process ends — but only into a
//! directory the user named with `DQL_STATE_DIR`. The record holds every
//! input, the arguments and the environment the binary reads, so without
//! that consent nothing reaches disk unless the user asks: `.bug`, or a
//! yes to the REPL's question at exit, which [`reportable`] decides to ask.
//!
//! `error.log.<MS>` is the union of core's `sys::diagnostics.finding` and
//! the client's `repl::errors.incident`. Core's table lives on the
//! bootstrap connection and the client's on its own, and the engine
//! refuses a set operation across connections (`federation-prohibited`),
//! so the two projections are merged here by `occurred_at` — the one
//! place the union is Rust. `context.<MS>` and `replay-script.<MS>` are
//! one query each.
//!
//! Core's table dies with the handle, so the road that owns a handle
//! calls [`finish`] with it while it is alive; `main`'s fallback, with
//! no handle, projects the client's side alone through a fresh handle.
//! The first call wins; every later one is a no-op.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use delightql_core::api::DqlHandle;

use super::context::{process_database, Mode};
use super::database::ClientDatabase;
use crate::exec_ng::{fetch_all_typed, TypedRows};

/// What the road wrote, for the one stderr line and for `.bug`.
#[derive(Debug, Clone)]
pub struct SessionFiles {
    pub stamp: i64,
    pub directory: PathBuf,
    pub error_log: PathBuf,
    pub context: PathBuf,
    pub replay_script: PathBuf,
}

static FINISHED: AtomicBool = AtomicBool::new(false);
static WRITTEN: std::sync::Mutex<Option<SessionFiles>> = std::sync::Mutex::new(None);

/// The directory the user named for the session files, if they named one.
/// Naming it is the consent to write them there at exit.
pub fn named_state_dir() -> Option<PathBuf> {
    std::env::var_os("DQL_STATE_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
}

/// The directory session files land in: the named one, otherwise the
/// platform's state directory (`~/.local/state/delightql` under XDG),
/// falling back to the local data directory where there is no state
/// directory (macOS). Without a name, only a report the user asked for is
/// written here.
pub fn state_dir() -> PathBuf {
    if let Some(dir) = named_state_dir() {
        return dir;
    }
    match directories::ProjectDirs::from("", "", "delightql") {
        Some(dirs) => dirs
            .state_dir()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| dirs.data_local_dir().to_path_buf()),
        None => std::env::temp_dir().join("delightql"),
    }
}

/// Close the session: drain the panic queue, stamp the exit, and, when
/// the user named the directory, write the three files. Interactive
/// sessions always write there. Every other mode writes only when the log
/// carries a client ERROR or a PANIC. A refusal the user just read on
/// stderr adds nothing on disk (a suite run is thousands of those), and
/// neither does a warning about a flag the user chose — both stay rows,
/// said once. Returns what was written, or `None`.
pub fn finish(handle: Option<&mut dyn DqlHandle>, exit_code: i32) -> Option<SessionFiles> {
    if FINISHED.swap(true, Ordering::SeqCst) {
        return None;
    }
    let db = process_database()?;
    // The parser worker is a child of a client that records for it: a
    // worker's panic travels as an answer, its protocol refusals are the
    // parent's incidents. It writes nothing of its own.
    if db.mode() == Mode::Worker {
        return None;
    }
    db.drain_panics();
    db.flush_pending();
    db.record_exit(exit_code);
    // Without a named directory nothing is written at exit: the record
    // stays in memory and dies with the process.
    if named_state_dir().is_none() {
        return None;
    }

    // A handle is needed for the projections. Without one (main's
    // fallback), open a fresh one over the client database: the client's
    // tables are all there; core's findings from the dropped system are
    // not, and the log says nothing false — it simply lacks them.
    let mut fresh;
    let handle: &mut dyn DqlHandle = match handle {
        Some(h) => h,
        None => {
            fresh = crate::connection::SessionProfile::Client(Some(db.clone()))
                .open()
                .ok()?
                .0;
            &mut *fresh
        }
    };
    let mut session = handle.session().ok()?;

    let error_log = error_log_rows(&mut *session);
    let write = db.mode() == Mode::Repl || error_log.rows.iter().any(earns_files);
    if !write {
        return None;
    }

    let context = fetch_all_typed(&mut *session, CONTEXT_QUERY).ok()?;
    let ledger = fetch_all_typed(&mut *session, REPLAY_QUERY).ok()?;

    let files = write_files(&db, &error_log, &context, &ledger)?;
    if let Ok(mut written) = WRITTEN.lock() {
        *written = Some(files.clone());
    }
    Some(files)
}

/// Say what `finish` wrote, once, as the LAST line on stderr — after the
/// error the human is reading, never before it. `main` calls this on
/// every exit road; a road that wrote nothing says nothing.
pub fn announce() {
    let files = WRITTEN.lock().ok().and_then(|mut w| w.take());
    if let Some(files) = files {
        eprintln!(
            "session {}: error.log, context, replay-script → {}/",
            files.stamp,
            files.directory.display()
        );
    }
}

/// The three files for the current state of the session — the `.bug`
/// road, which wants them now, mid-session, with the handle alive.
pub fn snapshot(db: &ClientDatabase, handle: &mut dyn DqlHandle) -> Option<SessionFiles> {
    db.drain_panics();
    db.flush_pending();
    let mut session = handle.session().ok()?;
    let error_log = error_log_rows(&mut *session);
    let context = fetch_all_typed(&mut *session, CONTEXT_QUERY).ok()?;
    let ledger = fetch_all_typed(&mut *session, REPLAY_QUERY).ok()?;
    write_files(db, &error_log, &context, &ledger)
}

/// One row shape for both sides of the log.
const CORE_QUERY: &str = "sys::diagnostics.finding(*) \
    |> (\"core\" as origin, occurred_at, kind, uri, message, input, provider as road) \
    |> #(occurred_at)";
const CLIENT_QUERY: &str = "repl::errors.incident(*) \
    |> (\"client\" as origin, last_seen_at as occurred_at, kind, uri, message, input, road) \
    |> #(occurred_at)";

/// `context.<MS>`: the session row, argv, the environment census and the
/// effective options, as one corresponding union with `relation` naming
/// each row's shape.
const CONTEXT_QUERY: &str = "\
repl::context.session(*) |> (\"session\" as relation, session_id, mode, started_ms, started_at, \
    exited_at, exit_code, pid, cwd, dql_build, stdin_is_tty, stdout_is_tty, editor_road, \
    terminal_columns, terminal_rows) : s
repl::context.argument(*) |> (\"argument\" as relation, ordinal, value) : a
repl::context.environment(*) |> (\"environment\" as relation, name, is_set, value) : e
repl::config.`option`(*) |> (\"option\" as relation, name, value, value_kind, default_value, source, changed_at) : o\n=====
s(*) ; a(*) ; e(*) ; o(*)";

const REPLAY_QUERY: &str = "repl::history.input(*) |> (id, kind, input) |> #(id)";

/// A row of the merged log that earns a non-interactive session its
/// files: a client error, or a panic on either side. The row shape is
/// fixed by `error_log_rows` (origin, occurred_at, kind, …).
fn earns_files(row: &Vec<Option<String>>) -> bool {
    let origin = row.first().and_then(|c| c.as_deref());
    let kind = row.get(2).and_then(|c| c.as_deref());
    kind == Some("panic") || (origin == Some("client") && kind == Some("error"))
}

/// What a session recorded that is worth a bug report: the rows
/// [`earns_files`] admits, crashes counted apart from client errors. A
/// query refusal is core's finding the user already read, and never
/// counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Reportable {
    pub crashes: usize,
    pub errors: usize,
}

impl Reportable {
    fn of(rows: &[Vec<Option<String>>]) -> Reportable {
        let mut found = Reportable::default();
        for row in rows.iter().filter(|row| earns_files(row)) {
            if row.get(2).and_then(|c| c.as_deref()) == Some("panic") {
                found.crashes += 1;
            } else {
                found.errors += 1;
            }
        }
        found
    }

    /// `1 crash`, `2 errors`, `1 crash and 2 errors`; `None` when there is
    /// nothing to report.
    pub fn summary(self) -> Option<String> {
        let count = |n: usize, one: &str, many: &str| {
            (n > 0).then(|| format!("{n} {}", if n == 1 { one } else { many }))
        };
        match (
            count(self.crashes, "crash", "crashes"),
            count(self.errors, "error", "errors"),
        ) {
            (Some(c), Some(e)) => Some(format!("{c} and {e}")),
            (one, other) => one.or(other),
        }
    }
}

/// What the session has recorded so far that is worth a report, with the
/// panic queue drained first so a crash on any thread counts.
pub fn reportable(db: &ClientDatabase, handle: &mut dyn DqlHandle) -> Reportable {
    db.drain_panics();
    db.flush_pending();
    match handle.session() {
        Ok(mut session) => Reportable::of(&error_log_rows(&mut *session).rows),
        Err(_) => Reportable::default(),
    }
}

fn error_log_rows(session: &mut dyn delightql_core::api::DqlSession) -> TypedRows {
    let core = fetch_all_typed(session, CORE_QUERY).ok();
    let client = fetch_all_typed(session, CLIENT_QUERY).ok();
    let columns: Vec<String> = [
        "origin",
        "occurred_at",
        "kind",
        "uri",
        "message",
        "input",
        "road",
    ]
    .iter()
    .map(|c| c.to_string())
    .collect();
    let mut descriptors: Vec<String> = vec![String::new(); columns.len()];
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for side in [core, client].into_iter().flatten() {
        // Realign by name: the projections spell the same columns, but the
        // merge must not depend on their order. Descriptors come from
        // whichever side answered first; both sides are text.
        let index: Vec<usize> = columns
            .iter()
            .map(|c| side.columns.iter().position(|s| s == c).unwrap_or(usize::MAX))
            .collect();
        for (k, &i) in index.iter().enumerate() {
            if descriptors[k].is_empty() {
                if let Some(d) = side.descriptors.get(i) {
                    descriptors[k] = d.clone();
                }
            }
        }
        for row in side.rows {
            rows.push(
                index
                    .iter()
                    .map(|&i| row.get(i).cloned().flatten())
                    .collect(),
            );
        }
    }
    rows.sort_by(|a, b| a[1].cmp(&b[1]));
    TypedRows {
        columns,
        descriptors,
        rows,
    }
}

fn write_files(
    db: &ClientDatabase,
    error_log: &TypedRows,
    context: &TypedRows,
    ledger: &TypedRows,
) -> Option<SessionFiles> {
    let stamp = db.started_ms();
    let directory = state_dir();
    std::fs::create_dir_all(&directory).ok()?;
    let files = SessionFiles {
        stamp,
        error_log: directory.join(format!("error.log.{stamp}")),
        context: directory.join(format!("context.{stamp}")),
        replay_script: directory.join(format!("replay-script.{stamp}")),
        directory,
    };
    std::fs::write(&files.error_log, error_log.to_jsonl()).ok()?;
    std::fs::write(&files.context, context.to_jsonl()).ok()?;
    std::fs::write(
        &files.replay_script,
        render_replay_script(db.session_id(), ledger),
    )
    .ok()?;
    Some(files)
}

/// The replay script: what a person would type. Every ledger row is a
/// block headed by `# <id> <kind>`; a block runs to the next header. A
/// dot command is typed and entered; a dql/sql block is pasted whole and
/// submitted. Headers, not blank lines, delimit blocks, so an input that
/// contains blank lines survives verbatim.
pub fn render_replay_script(session_id: &str, ledger: &TypedRows) -> String {
    let col = |name: &str| ledger.columns.iter().position(|c| c == name);
    let (Some(id), Some(kind), Some(input)) = (col("id"), col("kind"), col("input")) else {
        return String::from("# dql replay 1\n");
    };
    let cell = |row: &Vec<Option<String>>, i: usize| row[i].clone().unwrap_or_default();
    let mut out = format!("# dql replay 1\n# session {session_id}\n");
    for row in &ledger.rows {
        out.push('\n');
        out.push_str(&format!("# {} {}\n", cell(row, id), cell(row, kind)));
        out.push_str(cell(row, input).trim_end_matches('\n'));
        out.push('\n');
    }
    out
}

/// One parsed block of a replay script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayBlock {
    pub id: String,
    pub kind: String,
    /// The header's number after the kind: a `keys` block's readline
    /// count, an `interrupt` block's dwell in milliseconds.
    pub argument: Option<u64>,
    pub input: String,
}

/// Parse a replay script back into its blocks. Text before the first
/// header is the preamble (the `# dql replay` line and comments) and is
/// ignored; a malformed header is an error, never a guessed block.
///
/// The ledger's kinds (`dql`, `ddl`, `sql`, `dot_command`) are what the
/// exit road writes. A trace adds two the driver alone reads: `keys <n>`,
/// typed key by key and ending `<n>` readlines, and `interrupt [<ms>]`,
/// the interrupt character sent while the previous submission executes.
pub fn parse_replay_script(text: &str) -> Result<Vec<ReplayBlock>, String> {
    let mut blocks: Vec<ReplayBlock> = Vec::new();
    let mut current: Option<(String, String, Option<u64>, Vec<&str>)> = None;
    let mut saw_magic = false;
    for (n, line) in text.lines().enumerate() {
        if let Some(rest) = line.strip_prefix("# ") {
            if rest.starts_with("dql replay ") {
                saw_magic = true;
                continue;
            }
            let mut parts = rest.splitn(2, ' ');
            let first = parts.next().unwrap_or("");
            if first.chars().all(|c| c.is_ascii_digit()) && !first.is_empty() {
                let header = parts.next().unwrap_or("");
                let (kind, argument) =
                    block_header(header).map_err(|e| format!("line {}: {e}", n + 1))?;
                if let Some((id, kind, argument, lines)) = current.take() {
                    blocks.push(finish_block(id, kind, argument, lines)?);
                }
                current = Some((first.to_string(), kind, argument, Vec::new()));
                continue;
            }
            if current.is_none() {
                continue; // preamble comment
            }
        }
        if let Some((_, _, _, lines)) = current.as_mut() {
            lines.push(line);
        }
    }
    if let Some((id, kind, argument, lines)) = current.take() {
        blocks.push(finish_block(id, kind, argument, lines)?);
    }
    if !saw_magic {
        return Err("not a replay script: the '# dql replay 1' line is missing".to_string());
    }
    Ok(blocks)
}

/// A header's kind and its one optional number.
fn block_header(header: &str) -> Result<(String, Option<u64>), String> {
    let words: Vec<&str> = header.split_whitespace().collect();
    let number = |w: &str| {
        w.parse::<u64>()
            .map_err(|_| format!("'{w}' is not a count in block header '{header}'"))
    };
    match words.as_slice() {
        // `sql` is read as a block kind so a session holding raw SQL is
        // refused by name when replayed rather than misparsed.
        [kind @ ("dql" | "ddl" | "sql" | "dot_command")] => Ok((kind.to_string(), None)),
        ["keys", count] => Ok(("keys".to_string(), Some(number(count)?))),
        ["interrupt"] => Ok(("interrupt".to_string(), None)),
        ["interrupt", dwell] => Ok(("interrupt".to_string(), Some(number(dwell)?))),
        _ => Err(format!(
            "block header '{header}' is not dql, ddl, sql, dot_command, keys <n> or interrupt [<ms>]"
        )),
    }
}

fn finish_block(
    id: String,
    kind: String,
    argument: Option<u64>,
    lines: Vec<&str>,
) -> Result<ReplayBlock, String> {
    let mut input = lines.join("\n");
    while input.ends_with('\n') {
        input.pop();
    }
    if kind == "interrupt" && !input.trim().is_empty() {
        return Err(format!("block {id}: an interrupt block has no body"));
    }
    Ok(ReplayBlock {
        id,
        kind,
        argument,
        input,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(rows: &[(&str, &str, &str)]) -> TypedRows {
        TypedRows {
            columns: vec!["id".into(), "kind".into(), "input".into()],
            descriptors: vec![String::new(); 3],
            rows: rows
                .iter()
                .map(|(i, k, t)| {
                    vec![
                        Some(i.to_string()),
                        Some(k.to_string()),
                        Some(t.to_string()),
                    ]
                })
                .collect(),
        }
    }

    /// A merged-log row: origin and kind in the places `error_log_rows`
    /// puts them.
    fn logged(origin: &str, kind: &str) -> Vec<Option<String>> {
        vec![
            Some(origin.to_string()),
            Some("2026-01-01T00:00:00Z".to_string()),
            Some(kind.to_string()),
            None,
            Some("message".to_string()),
            None,
            Some("road".to_string()),
        ]
    }

    /// Crashes on either side and the client's own errors are worth a
    /// report; core's refusals and every warning are not.
    #[test]
    fn only_crashes_and_client_errors_are_worth_a_report() {
        let rows = vec![
            logged("core", "error"),
            logged("client", "warning"),
            logged("core", "warning"),
        ];
        assert_eq!(Reportable::of(&rows), Reportable::default());
        assert_eq!(Reportable::of(&rows).summary(), None);

        let rows = vec![
            logged("core", "error"),
            logged("client", "panic"),
            logged("core", "panic"),
            logged("client", "error"),
        ];
        assert_eq!(
            Reportable::of(&rows),
            Reportable {
                crashes: 2,
                errors: 1
            }
        );
    }

    #[test]
    fn the_summary_counts_crashes_and_errors_apart() {
        let said = |crashes, errors| Reportable { crashes, errors }.summary();
        assert_eq!(said(1, 0).as_deref(), Some("1 crash"));
        assert_eq!(said(0, 2).as_deref(), Some("2 errors"));
        assert_eq!(said(1, 2).as_deref(), Some("1 crash and 2 errors"));
        assert_eq!(said(3, 1).as_deref(), Some("3 crashes and 1 error"));
    }

    /// Render and parse are inverses, blank lines inside a block included.
    #[test]
    fn a_replay_script_round_trips_its_blocks() {
        let l = ledger(&[
            ("1", "dot_command", ".multiline on"),
            ("2", "dql", "users(*)\n\n|> (id)"),
            ("3", "sql", "select 1"),
        ]);
        let text = render_replay_script("dql-1-2", &l);
        assert!(text.starts_with("# dql replay 1\n# session dql-1-2\n"));
        let blocks = parse_replay_script(&text).unwrap();
        assert_eq!(blocks.len(), 3);
        assert_eq!(
            blocks[0],
            ReplayBlock {
                id: "1".into(),
                kind: "dot_command".into(),
                argument: None,
                input: ".multiline on".into()
            }
        );
        assert_eq!(blocks[1].input, "users(*)\n\n|> (id)", "an internal blank line is content");
        assert_eq!(blocks[2].kind, "sql");
    }

    /// Every kind the ledger records parses back — a definition submitted
    /// in `.ddl` mode included.
    #[test]
    fn every_ledger_kind_round_trips() {
        let l = ledger(&[
            ("1", "dot_command", ".ddl"),
            ("2", "ddl", "adult(n) :- n >= 18"),
            ("3", "dot_command", ".dql"),
            ("4", "dql", "_(x@1)"),
        ]);
        let blocks = parse_replay_script(&render_replay_script("s", &l)).unwrap();
        let kinds: Vec<&str> = blocks.iter().map(|b| b.kind.as_str()).collect();
        assert_eq!(kinds, ["dot_command", "ddl", "dot_command", "dql"]);
    }

    #[test]
    fn trace_blocks_carry_their_numbers() {
        let blocks = parse_replay_script(
            "# dql replay 1\n# 1 keys 2\na RET\nRET\n# 2 interrupt\n# 3 interrupt 250\n",
        )
        .unwrap();
        assert_eq!((blocks[0].kind.as_str(), blocks[0].argument), ("keys", Some(2)));
        assert_eq!(blocks[0].input, "a RET\nRET");
        assert_eq!((blocks[1].kind.as_str(), blocks[1].argument), ("interrupt", None));
        assert_eq!(blocks[2].argument, Some(250));
    }

    #[test]
    fn a_script_without_the_magic_line_is_refused() {
        assert!(parse_replay_script("# 1 dql\nusers(*)\n").is_err());
        assert!(parse_replay_script("# dql replay 1\n# 1 bogus\nx\n").is_err());
        assert_eq!(parse_replay_script("# dql replay 1\n").unwrap(), Vec::<ReplayBlock>::new());
    }

    #[test]
    fn malformed_trace_headers_are_refused() {
        for bad in [
            "# dql replay 1\n# 1 keys\na\n",
            "# dql replay 1\n# 1 keys two\na\n",
            "# dql replay 1\n# 1 keys 1 2\na\n",
            "# dql replay 1\n# 1 dql 3\na\n",
            "# dql replay 1\n# 1 interrupt\nC-c\n",
        ] {
            assert!(parse_replay_script(bad).is_err(), "{bad:?} must be refused");
        }
    }
}
