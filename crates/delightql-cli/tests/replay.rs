// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `--replay-repl` against the real binary: the driver spawns the REPL on
//! a pty, synchronizes on the ready byte, and the replayed session leaves
//! its own files behind.

#![cfg(feature = "repl")]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use delightql_cli::client::context::Mode;
use delightql_cli::client::database::{ClientDatabase, InputKind, InputOutcome};
use delightql_cli::connection::{open_handle, SessionProfile};

fn dql_exe() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dql"))
}

fn strip_ansi(s: &str) -> String {
    let mut out = String::new();
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            if chars.peek() == Some(&'[') {
                chars.next();
                for d in chars.by_ref() {
                    if ('@'..='~').contains(&d) {
                        break;
                    }
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn read_one(dir: &Path, prefix: &str) -> (String, String) {
    let name = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .find(|n| n.starts_with(prefix))
        .unwrap_or_else(|| panic!("no {prefix}* in {}", dir.display()));
    let text = std::fs::read_to_string(dir.join(&name)).unwrap();
    (name, text)
}

/// A bare script under the current `--db`: the child runs the rich road,
/// every block lands, and its files say so.
#[test]
fn a_script_replays_through_the_real_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let db = dir.path().join("t.db");
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (7);")
        .unwrap();
    drop(conn);
    let script = dir.path().join("replay-script.1");
    std::fs::write(
        &script,
        "# dql replay 1\n# session test\n\n# 1 dql\nt(*)\n\n# 2 dql\nnosuch(*)\n\n# 3 dql\nt(*)\n  |> (x)\n\n# 4 dot_command\n.exit\n",
    )
    .unwrap();

    let out = Command::new(dql_exe())
        .args(["query", "--db"])
        .arg(&db)
        .arg("--replay-repl")
        .arg(&script)
        .env("DQL_STATE_DIR", &state)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    assert_eq!(
        out.status.code(),
        Some(0),
        "{transcript}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(transcript.contains("Goodbye!"), "{transcript}");
    assert!(
        transcript.contains("resolution/table"),
        "the refusal shows: {transcript}"
    );
    assert!(transcript.contains("│ 7"), "the rows show: {transcript}");

    // The CHILD's files: an interactive session, on the rich road, with
    // the four blocks in its ledger and the refusal in its log.
    let (_, context) = read_one(&state, "context.");
    assert!(context.contains("\"mode\": \"repl\""), "{context}");
    assert!(
        context.contains("\"editor_road\": \"rich\""),
        "the per-keystroke hooks ran: {context}"
    );
    let (_, log) = read_one(&state, "error.log.");
    // Core's finding carries the submission it received: the host's wrap
    // of what was typed.
    assert!(log.contains("\"input\": \"?- nosuch(*)\""), "{log}");
    let (_, ledger) = read_one(&state, "replay-script.");
    assert!(ledger.contains("# 1 dql\nt(*)\n"), "{ledger}");
    assert!(
        ledger.contains("t(*)\n  |> (x)\n"),
        "a multi-line block pasted whole: {ledger}"
    );
    assert!(ledger.contains("dot_command\n.exit\n"), "{ledger}");
    // The DRIVER wrote nothing of its own: one session on disk.
    let sessions = std::fs::read_dir(&state)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("context.")
        })
        .count();
    assert_eq!(sessions, 1);
}

/// Under `.format raw` the REPL ends each whole result with one newline,
/// so the prompt starts a line of its own; between the rows and after a
/// compile artifact, raw itself adds nothing.
#[test]
fn a_raw_result_ends_its_line_before_the_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("replay-script.1");
    std::fs::write(
        &script,
        "# dql replay 1\n\n# 1 dot_command\n.format raw\n\n# 2 dql\n_(9;8)\n\n# 3 dot_command\n.to sql\n\n# 4 dql\n_(a @ 1)\n\n# 5 dot_command\n.exit\n",
    )
    .unwrap();

    let out = Command::new(dql_exe())
        .arg("query")
        .arg("--replay-repl")
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout)).replace('\r', "");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{transcript}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(transcript.contains("98\n"), "{transcript}");
    assert!(!transcript.contains("98?>"), "{transcript}");
    assert!(transcript.contains("SELECT 1 AS a\n"), "{transcript}");
    assert!(!transcript.contains("SELECT 1 AS a?>"), "{transcript}");
}

/// A bug tarball replays with its own argv and the extracted database.
#[test]
fn a_tarball_replays_with_its_recorded_arguments_and_extracted_database() {
    let dir = tempfile::tempdir().unwrap();
    let original_state = dir.path().join("original");
    std::env::set_var("DQL_STATE_DIR", &original_state);
    let user_db = dir.path().join("orders.db");
    let conn = rusqlite::Connection::open(&user_db).unwrap();
    conn.execute_batch("CREATE TABLE orders (id INTEGER); INSERT INTO orders VALUES (1);")
        .unwrap();
    drop(conn);

    // A recorded session: argv names the database; the ledger queries it.
    let db = Arc::new(ClientDatabase::open_on(Mode::Other).unwrap());
    let mut handle = open_handle(SessionProfile::Client(Some(db.clone()))).expect("handle");
    let (id, _) = db.record_input(InputKind::Dql, "orders(*)");
    db.close_input(id, InputOutcome::Succeeded, None, Some(1.0));
    let report =
        delightql_cli::client::bug::write_bug_report(&db, &mut *handle, None, Some(&user_db))
            .expect("bug report");
    // The recorded argv is this test harness's; give the tarball the argv
    // a REPL session would have carried.
    let (context_name, context) = read_one(&report.files.directory, "context.");
    let mut rows: Vec<String> = context.lines().map(|l| l.to_string()).collect();
    rows.retain(|l| !l.contains("\"relation\": \"argument\""));
    for (i, v) in ["dql", "query", "--db", user_db.to_str().unwrap()]
        .iter()
        .enumerate()
    {
        rows.push(format!(
            "{{\"relation\": \"argument\", \"ordinal\": \"{i}\", \"value\": \"{v}\"}}"
        ));
    }
    std::fs::write(
        report.files.directory.join(&context_name),
        rows.join("\n") + "\n",
    )
    .unwrap();
    // Rebuild the tarball with the edited context.
    let stamp = report.files.stamp;
    let tgz = dir.path().join("bug.tgz");
    {
        let file = std::fs::File::create(&tgz).unwrap();
        let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        let prefix = format!("bug-{stamp}");
        for name in [
            format!("error.log.{stamp}"),
            context_name.clone(),
            format!("replay-script.{stamp}"),
        ] {
            tar.append_path_with_name(
                report.files.directory.join(&name),
                format!("{prefix}/{name}"),
            )
            .unwrap();
        }
        tar.append_path_with_name(&user_db, format!("{prefix}/db/orders.db"))
            .unwrap();
        tar.into_inner().unwrap().finish().unwrap();
    }
    // The original database goes away: only the extracted copy can serve.
    std::fs::remove_file(&user_db).unwrap();

    let replay_state = dir.path().join("replayed");
    let out = Command::new(dql_exe())
        .args(["query", "--replay-repl"])
        .arg(&tgz)
        .env("DQL_STATE_DIR", &replay_state)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    assert_eq!(
        out.status.code(),
        Some(0),
        "{transcript}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        transcript.contains("/db/orders.db"),
        "the extracted copy is mounted: {transcript}"
    );
    assert!(
        transcript.contains("│ 1"),
        "the recorded query answers from it: {transcript}"
    );
    let (_, context) = read_one(&replay_state, "context.");
    assert!(context.contains("\"mode\": \"repl\""), "{context}");
}

/// A replay whose child never reaches `.exit` is a failure the driver
/// reports, not a wait without end: here the `.exit` lands in the
/// multiline accumulator, so the child comes back to its prompt.
#[test]
fn a_child_that_does_not_exit_after_the_last_keystroke_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        "# dql replay 1\n# 1 keys 1\nu s e r s RET\n# 2 dot_command\n.exit\n",
    )
    .unwrap();
    let started = std::time::Instant::now();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("DQL_REPLAY_TIMEOUT_MS", "20000")
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("replay no-exit:"), "{stderr}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "reported when the prompt came back, not at the deadline"
    );
}

/// A `keys` block is typed key by key at the real prompt, and the line
/// the editor builds from it is what the ledger records.
#[test]
fn keys_are_typed_through_the_editor() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        "# dql replay 1\n# 1 keys 2\n_ ( x @ 2 ) LEFT LEFT DEL 1 HOME C-k \"_(x@\" 3 ) RET\nRET\n# 2 dot_command\n.exit\n",
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", &state)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    assert_eq!(
        out.status.code(),
        Some(0),
        "{transcript}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (_, ledger) = read_one(&state, "replay-script.");
    assert!(ledger.contains("# 1 dql\n_(x@3)\n"), "{ledger}");
}

/// A table of a thousand integers: its three-way cross join counts a
/// billion rows, about ten seconds of SQLite.
fn thousand_rows(dir: &Path) -> PathBuf {
    let db = dir.join("n.db");
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch(
        "CREATE TABLE n (i INTEGER);
         WITH RECURSIVE c(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM c WHERE i < 999)
         INSERT INTO n SELECT i FROM c;",
    )
    .unwrap();
    db
}

/// C-c a second into a long statement stops it: the prompt comes back at
/// once, the statement's answer never prints, the session answers the
/// next row, and the REPL — whose parser worker the same interrupt reaches —
/// exits cleanly. `slow` and then `quick` are blocks of `kind`.
fn interrupt_a_running_statement(kind: &str, slow: &str, quick: &str, answer: &str) {
    let dir = tempfile::tempdir().unwrap();
    let db = thousand_rows(dir.path());
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        format!(
            "# dql replay 1\n# 1 {kind}\n{slow}\n# 2 interrupt 1000\n# 3 {kind}\n{quick}\n# 4 dot_command\n.exit\n"
        ),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--db"])
        .arg(&db)
        .arg("--replay-repl")
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("DQL_REPLAY_TIMEOUT_MS", "30000")
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{transcript}\n{stderr}");
    assert!(stderr.contains("interrupt sent"), "{stderr}");
    assert!(transcript.contains("Query interrupted."), "{transcript}");
    assert!(
        !transcript.contains("1000000000"),
        "the interrupted statement's answer must never print: {transcript}"
    );
    assert!(
        transcript.contains(answer),
        "the next row answers: {transcript}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(6),
        "back at the prompt long before the statement could finish: {:?}",
        started.elapsed()
    );
}

/// A replay under a query stall (`DQL_TEST_QUERY_STALL`): the driver's
/// stdout as text, its stderr, and its exit code.
fn stalled(stall: &str, rows: &str) -> (String, String, Option<i32>) {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("trace.dql");
    std::fs::write(&script, format!("# dql replay 1\n{rows}")).unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("DQL_REPLAY_TIMEOUT_MS", "30000")
        .env("DQL_TEST_QUERY_STALL", stall)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    (
        strip_ansi(&String::from_utf8_lossy(&out.stdout)),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        out.status.code(),
    )
}

/// C-c while the query is still compiling, before any statement starts:
/// SQLite's interrupt alone would be lost, and the effect would land after
/// "Query interrupted.". The stop refuses its statement instead.
#[test]
fn an_interrupt_before_the_statement_starts_stops_it() {
    let (transcript, stderr, code) = stalled(
        "compile:1500",
        "# 1 dql\n_(b @ 1) |> table!(made(*))(*)\n# 2 interrupt 300\n\
         # 3 dql\nmade(*)\n# 4 dql\nrepl::history.input(*), id = 1 |> (outcome)\n\
         # 5 dot_command\n.exit\n",
    );
    assert_eq!(code, Some(0), "{transcript}\n{stderr}");
    assert!(stderr.contains("interrupt sent"), "{stderr}");
    assert!(transcript.contains("Query interrupted."), "{transcript}");
    assert!(
        transcript.contains("Table not found: made"),
        "the effect never landed: {transcript}"
    );
    assert!(transcript.contains("│ interrupted"), "{transcript}");
}

/// C-c after the query has finished, before its thread returns: what it
/// did stands, and that is what is said and recorded.
#[test]
fn an_interrupt_after_the_query_finished_says_so() {
    let (transcript, stderr, code) = stalled(
        "return:1500",
        "# 1 dql\n_(s @ \"ran\") |> (upper:(s) ++ \"first\" as k)\n# 2 interrupt 300\n\
         # 3 dql\nrepl::history.input(*), id = 1 |> (outcome)\n# 4 dot_command\n.exit\n",
    );
    assert_eq!(code, Some(0), "{transcript}\n{stderr}");
    assert!(transcript.contains("RANfirst"), "{transcript}");
    assert!(
        transcript.contains("The query finished before the interrupt reached it."),
        "{transcript}"
    );
    assert!(!transcript.contains("Query interrupted."), "{transcript}");
    assert!(transcript.contains("│ succeeded"), "{transcript}");
}

/// A query no interrupt reaches — here a compile that never ends — is said
/// to be still stopping; a further C-c leaves the REPL rather than wait.
#[test]
fn a_query_that_cannot_be_stopped_is_said_and_a_second_interrupt_leaves() {
    let started = std::time::Instant::now();
    let (transcript, stderr, code) = stalled(
        "compile:600000",
        "# 1 dql\n_(b @ 1)\n# 2 interrupt 300\n# 3 interrupt 3000\n# 4 dot_command\n.exit\n",
    );
    assert_ne!(code, Some(0), "{transcript}\n{stderr}");
    assert!(transcript.contains("Still stopping"), "{transcript}");
    assert!(
        transcript.contains("Leaving the REPL: the query could not be stopped."),
        "{transcript}"
    );
    assert!(stderr.contains("exit status: 130"), "{stderr}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

/// An ordinary query — no effect, so no program walk — stopped while it
/// compiles runs nothing, typed or as a one-off: its result never prints,
/// and it is not said to have finished.
#[test]
fn an_interrupt_before_an_ordinary_query_starts_stops_it() {
    let query = "_(s @ \"ran\") |> (upper:(s) ++ \"afterstop\" as k)";
    for row in [
        format!("# 1 dql\n{query}"),
        format!("# 1 dot_command\n.dql {query}"),
    ] {
        let (transcript, stderr, code) = stalled(
            "compile:1500",
            &format!("{row}\n# 2 interrupt 300\n# 3 dot_command\n.exit\n"),
        );
        assert_eq!(code, Some(0), "{row}: {transcript}\n{stderr}");
        assert!(
            transcript.contains("Query interrupted."),
            "{row}: {transcript}"
        );
        assert!(
            !transcript.contains("RANafterstop"),
            "{row}: it ran: {transcript}"
        );
        assert!(
            !transcript.contains("finished before"),
            "{row}: {transcript}"
        );
    }
}

/// The stop reaches a one-off as it reaches a typed submission, by the
/// command's name or its alias: stopped before its statement starts, the
/// effect never lands.
#[test]
fn an_interrupt_stops_a_one_off_before_its_statement_starts() {
    for command in [".dql"] {
        let (transcript, stderr, code) = stalled(
            "compile:1500",
            &format!(
                "# 1 dot_command\n{command} _(b @ 1) |> table!(made(*))(*)\n# 2 interrupt 300\n\
                 # 3 dql\nmade(*)\n# 4 dql\nrepl::history.input(*), id = 2 |> (outcome)\n\
                 # 5 dot_command\n.exit\n"
            ),
        );
        assert_eq!(code, Some(0), "{command}: {transcript}\n{stderr}");
        assert!(
            transcript.contains("Query interrupted."),
            "{command}: {transcript}"
        );
        assert!(
            transcript.contains("Table not found: made"),
            "{command}: the effect never landed: {transcript}"
        );
        assert!(
            transcript.contains("│ interrupted"),
            "{command}: {transcript}"
        );
    }
}

/// A one-off no interrupt reaches is said to be still stopping, and a
/// further C-c leaves the REPL.
#[test]
fn a_one_off_that_cannot_be_stopped_is_said_and_a_second_interrupt_leaves() {
    let (transcript, stderr, code) = stalled(
        "compile:600000",
        "# 1 dot_command\n.dql _(b @ 1)\n# 2 interrupt 300\n# 3 interrupt 3000\n# 4 dot_command\n.exit\n",
    );
    assert_ne!(code, Some(0), "{transcript}\n{stderr}");
    assert!(transcript.contains("Still stopping"), "{transcript}");
    assert!(stderr.contains("exit status: 130"), "{stderr}");
}

/// A long effect interrupted while its statement runs: the walk ends as a
/// failure ends, so nothing of it lands and no transaction is left open —
/// the session answers a query and runs a new effect next.
#[test]
fn an_interrupted_effect_leaves_nothing_and_the_session_usable() {
    let dir = tempfile::tempdir().unwrap();
    let db = thousand_rows(dir.path());
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        "# dql replay 1\n\
         # 1 dql\nn(*) as a, n(*) as b, n(*) as c |> (a.i as x) |> table!(big(*))(*)\n# 2 interrupt 1000\n\
         # 3 dql\nbig(*) |> %(~> count:(*) as k)\n\
         # 4 dql\nn(*) |> %(~> count:(*) as k)\n\
         # 5 dql\n_(x @ 1) |> table!(after(*))(*)\n\
         # 6 dql\nafter(*)\n# 7 dot_command\n.exit\n",
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--db"])
        .arg(&db)
        .arg("--replay-repl")
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("DQL_REPLAY_TIMEOUT_MS", "30000")
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{transcript}\n{stderr}");
    assert!(transcript.contains("Query interrupted."), "{transcript}");
    assert!(
        transcript.contains("Table not found: big"),
        "nothing of it landed: {transcript}"
    );
    assert!(
        transcript.contains("│ 1000 │"),
        "the session answers: {transcript}"
    );
    assert!(
        transcript.contains("│ 1 │"),
        "and runs a new effect: {transcript}"
    );
}

#[test]
fn an_interrupt_stops_a_running_one_off() {
    interrupt_a_running_statement(
        "dot_command",
        ".dql n(*) as a, n(*) as b, n(*) as c |> %(~> count:(*) as k)",
        ".dql n(*) |> %(~> count:(*) as k)",
        "│ 1000 │",
    );
}

#[test]
fn an_interrupt_stops_a_running_dql_statement() {
    interrupt_a_running_statement(
        "dql",
        "n(*) as a, n(*) as b, n(*) as c, a.i < 1000 |> %(~> count:(*) as k)",
        "n(*) |> %(~> count:(*) as k)",
        "│ 1000 │",
    );
}

/// A one-off dot command records its own row and then the row of what it
/// ran; a replay types the dot command, which runs it again and records it
/// again, so the run's row is never typed a second time.
#[test]
fn a_one_off_dot_command_replays_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let script = dir.path().join("replay-script.1");
    std::fs::write(
        &script,
        "# dql replay 1\n# session test\n\n\
         # 1 dot_command\n.ddl randdl(*) :- _(s @ \"ran\")\n\n# 2 ddl\nranddl(*) :- _(s @ \"ran\")\n\n\
         # 3 dot_command\n.dql _(s @ \"ran\") |> (upper:(s) ++ \"dql\" as k)\n\n\
         # 4 dql\n_(s @ \"ran\") |> (upper:(s) ++ \"dql\" as k)\n\n\
         # 5 dot_command\n.dql _(s @ \"ran\") |> (upper:(s) ++ \"alias\" as k)\n\n\
         # 6 dql\n_(s @ \"ran\") |> (upper:(s) ++ \"alias\" as k)\n\n\
         # 7 dql\n_(s @ \"ran\") |> (upper:(s) ++ \"alias\" as k)\n\n\
         # 8 dot_command\n.dql\n\n# 9 dql\n_(n @ 7)\n\n# 10 dot_command\n.exit\n",
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", &state)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    assert_eq!(out.status.code(), Some(0), "{transcript}");
    assert!(
        !transcript.contains("delightql-error://"),
        "nothing ran twice into a refusal: {transcript}"
    );
    // Results the typed text does not spell: each one-off ran once, and
    // the same text typed again (7) ran again.
    assert_eq!(
        transcript.matches("Defined home.randdl").count(),
        1,
        "{transcript}"
    );
    assert_eq!(transcript.matches("RANdql").count(), 1, "{transcript}");
    assert_eq!(transcript.matches("RANalias").count(), 2, "{transcript}");
    assert!(
        transcript.contains("│ 7"),
        "a row after a bare mode switch still runs: {transcript}"
    );
    // The child recorded what the original session did: each one-off's
    // dot command and its run, and no third row.
    let (_, ledger) = read_one(&state, "replay-script.");
    let kinds: Vec<&str> = ledger
        .lines()
        .filter_map(|l| {
            let mut header = l.strip_prefix("# ")?.split(' ');
            header.next()?.parse::<u64>().ok()?;
            header.next()
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "dot_command",
            "ddl",
            "dot_command",
            "dql",
            "dot_command",
            "dql",
            "dql",
            "dot_command",
            "dql",
            "dot_command"
        ],
        "{ledger}"
    );
}

/// Line history stays in the session: a REPL that ran and exited leaves
/// nothing in the user's home.
#[test]
fn the_repl_saves_no_line_history() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        "# dql replay 1\n# 1 keys 1\n\"_(x @ 1)\" RET\n# 2 keys 1\nUP RET\n# 3 dot_command\n.exit\n",
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("HOME", &home)
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_STATE_HOME")
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let left: Vec<_> = walk(&home);
    assert!(left.is_empty(), "the session left {left:?} in its home");
}

/// A REPL session over a DuckDB database writes its session files at exit:
/// the CLI's own statements read its SQLite catalogs and compile for
/// SQLite, while the user's query compiles for and runs on DuckDB.
#[test]
fn a_duckdb_session_under_its_dialect_writes_its_session_files() {
    if !dql_exe().with_file_name("dql-fatboy-duckdb").exists() {
        eprintln!("SKIP: no dql-fatboy-duckdb next to {}", dql_exe().display());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let db = dir.path().join("probe.duckdb");
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../new_test_suite/databases/probe.duckdb"),
        &db,
    )
    .unwrap();
    let script = dir.path().join("trace.dql");
    std::fs::write(
        &script,
        "# dql replay 1\n# 1 dql\nprobe(*) |> #(id)\n\n# 2 dot_command\n.exit\n",
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "-q", "--db"])
        .arg(&db)
        .arg("--replay-repl")
        .arg(&script)
        .env("DQL_STATE_DIR", &state)
        .env_remove("DQL_DIALECT")
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    let transcript = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    assert_eq!(out.status.code(), Some(0), "{transcript}");
    assert!(
        transcript.contains("alpha"),
        "the query ran on DuckDB: {transcript}"
    );
    let (_, ledger) = read_one(&state, "replay-script.");
    assert!(ledger.contains("probe(*) |> #(id)"), "{ledger}");
}

/// Every path under `dir`, directories included.
fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(walk(&path));
        }
        found.push(path);
    }
    found
}

/// What one line of keys submits, multiline off, as the child's ledger
/// records it.
fn submitted(keys: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let script = dir.path().join("replay-script.1");
    std::fs::write(
        &script,
        format!("# dql replay 1\n# session test\n\n# 1 dot_command\n.multiline off\n\n# 2 keys 1\n{keys}\n"),
    )
    .unwrap();
    let out = Command::new(dql_exe())
        .args(["query", "--replay-repl"])
        .arg(&script)
        .env("DQL_STATE_DIR", &state)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run the replay");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let (_, ledger) = read_one(&state, "replay-script.");
    let mut lines = ledger.lines();
    lines
        .find(|l| l.starts_with("# ") && l.ends_with(" dql"))
        .unwrap_or_else(|| panic!("{ledger}"));
    lines.next().unwrap().to_string()
}

/// An accent written as a combining mark is one grapheme cluster of two
/// characters. C-b and C-f are the line editor's own one-cluster motions,
/// so each lands where it lands on the composed spelling; a continuation
/// jump would land at the chain's start instead.
#[test]
fn ctrl_b_and_ctrl_f_move_by_one_grapheme_cluster() {
    let (composed, combining) = ("\u{e9}", "e\u{301}");
    let line: fn(&str) -> String = |e| format!("_(s @ \\\"{e}{e}{e}\\\") |> (s)");
    // Ten clusters back from the end is before the last accent; eight
    // forward from the start is after the first.
    for keys in [
        format!("{}\"Z\"", "C-b ".repeat(10)),
        format!("C-a {}\"Z\"", "C-f ".repeat(8)),
    ] {
        let typed = |e: &str| submitted(&format!("\"{}\" {keys} RET", line(e)));
        assert_eq!(
            typed(combining).replace(combining, composed),
            typed(composed),
            "{keys}"
        );
    }
}

/// A key sequence the editor binds to nothing — C-x then a letter the
/// prefix has no command for — is dropped by the editor and leaves the
/// line as it stood; the REPL stays up and submits the line.
#[test]
fn a_key_sequence_bound_to_nothing_is_dropped_and_the_repl_stays_up() {
    assert_eq!(submitted("\"_(x @ 1)\" C-x d RET"), "_(x @ 1)");
    assert_eq!(submitted("\"_(x @\" C-x d \" 1)\" RET"), "_(x @ 1)");
}

/// Spawn `command` with a fresh pty as its controlling terminal and its
/// three standard streams, and return the child and the master side.
#[cfg(unix)]
fn spawn_on_pty(mut command: Command) -> (std::process::Child, std::fs::File) {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::process::CommandExt;
    // SAFETY: each call is checked and every descriptor is owned as soon
    // as it exists.
    unsafe {
        let fd = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
        assert!(fd >= 0, "posix_openpt: {}", std::io::Error::last_os_error());
        let master = OwnedFd::from_raw_fd(fd);
        libc::fcntl(master.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
        assert_eq!(libc::grantpt(master.as_raw_fd()), 0);
        assert_eq!(libc::unlockpt(master.as_raw_fd()), 0);
        let name = libc::ptsname(master.as_raw_fd());
        assert!(!name.is_null());
        let name = std::ffi::CStr::from_ptr(name).to_owned();
        let fd = libc::open(
            name.as_ptr(),
            libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
        );
        assert!(fd >= 0, "open slave: {}", std::io::Error::last_os_error());
        let slave = OwnedFd::from_raw_fd(fd);
        command
            .stdin(std::process::Stdio::from(slave.try_clone().unwrap()))
            .stdout(std::process::Stdio::from(slave.try_clone().unwrap()))
            .stderr(std::process::Stdio::from(slave));
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
        let child = command.spawn().expect("spawn on the pty");
        (child, std::fs::File::from(master))
    }
}

/// A child on a pty under one deadline. Its output is drained while it
/// runs; at the deadline, or when the test unwinds, the process group it
/// leads is killed and reaped — a test never leaves a child holding a pty.
#[cfg(unix)]
struct PtyChild {
    child: std::process::Child,
    master: std::fs::File,
    transcript: Vec<u8>,
}

#[cfg(unix)]
impl PtyChild {
    fn spawn(command: Command) -> Self {
        use std::os::fd::AsRawFd;
        let (child, master) = spawn_on_pty(command);
        // SAFETY: a flag on a descriptor this struct owns.
        unsafe {
            let flags = libc::fcntl(master.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
        PtyChild {
            child,
            master,
            transcript: Vec::new(),
        }
    }

    /// Take what the child has written so far. `false` once its side of
    /// the pty is closed (end of file, or EIO as Linux reports it).
    fn drain(&mut self) -> bool {
        use std::io::Read;
        let mut buf = [0u8; 4096];
        loop {
            match self.master.read(&mut buf) {
                Ok(0) => return false,
                Ok(n) => self.transcript.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return true,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) if e.raw_os_error() == Some(libc::EIO) => return false,
                Err(e) => panic!("reading the pty: {e}"),
            }
        }
    }

    /// Wait up to `timeout` for the child to write or close its side.
    fn wait_for_output(&self, timeout: std::time::Duration) {
        use std::os::fd::AsRawFd;
        let mut fds = libc::pollfd {
            fd: self.master.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one pollfd for a descriptor this struct owns.
        unsafe {
            libc::poll(&mut fds, 1, timeout.as_millis() as libc::c_int);
        }
    }

    /// Type `input`, then drain until the child exits or `deadline`
    /// passes. `Ok` carries the exit status of a reaped child; `Err`
    /// carries the transcript so far, the child killed and reaped.
    fn run_until(
        &mut self,
        input: &[u8],
        deadline: std::time::Duration,
    ) -> Result<std::process::ExitStatus, String> {
        use std::io::Write;
        let end = std::time::Instant::now() + deadline;
        let mut unsent = input;
        loop {
            if !unsent.is_empty() {
                match self.master.write(unsent) {
                    Ok(n) => unsent = &unsent[n..],
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("writing the pty: {e}"),
                }
            }
            let open = self.drain();
            if let Some(status) = self.child.try_wait().expect("wait on the child") {
                self.drain();
                return Ok(status);
            }
            if std::time::Instant::now() >= end {
                self.kill();
                return Err(String::from_utf8_lossy(&self.transcript).into_owned());
            }
            let tick = std::time::Duration::from_millis(50);
            if open {
                self.wait_for_output(tick);
            } else {
                std::thread::sleep(tick);
            }
        }
    }

    /// Kill the process group the child leads and reap the child.
    fn kill(&mut self) {
        // SAFETY: a signal to the group the child leads (it called
        // setsid); ESRCH when it is already gone is the outcome wanted.
        unsafe {
            libc::killpg(self.child.id() as libc::pid_t, libc::SIGKILL);
        }
        let _ = self.child.wait();
    }

    fn transcript(&self) -> String {
        String::from_utf8_lossy(&self.transcript).into_owned()
    }
}

#[cfg(unix)]
impl Drop for PtyChild {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            self.kill();
        }
    }
}

/// On a terminal the editor does not support (`TERM=dumb`), the REPL
/// still runs, reads plain lines, and its session record says so: the
/// per-keystroke hooks never ran, and a transcript from this road must
/// not pass for one where they did.
#[cfg(unix)]
#[test]
fn a_dumb_terminal_takes_the_plain_road_and_the_record_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let mut command = Command::new(dql_exe());
    command
        .args(["query", "-q"])
        .env("DQL_STATE_DIR", &state)
        .env("TERM", "dumb")
        .env_remove("RUST_BACKTRACE");
    let mut pty = PtyChild::spawn(command);
    // Multiline input: the blank line submits the statement, and `.exit`
    // runs at once only on an empty buffer.
    let status = pty
        .run_until(b"_(x @ 1)\n\n.exit\n", std::time::Duration::from_secs(60))
        .unwrap_or_else(|transcript| panic!("the REPL did not exit: {transcript}"));
    let transcript = pty.transcript();
    assert_eq!(status.code(), Some(0), "{transcript}");
    assert!(transcript.contains("Goodbye!"), "{transcript}");
    let (_, context) = read_one(&state, "context.");
    assert!(context.contains("\"mode\": \"repl\""), "{context}");
    assert!(
        context.contains("\"editor_road\": \"plain\""),
        "no per-keystroke hook ran: {context}"
    );
}

/// The harness's own deadline: a child that keeps its pty open and never
/// exits — the REPL at its prompt, sent nothing — is killed when the
/// deadline passes, reaped, and the test returns with what it printed.
#[cfg(unix)]
#[test]
fn a_pty_child_that_never_exits_is_killed_at_the_deadline_and_reaped() {
    let dir = tempfile::tempdir().unwrap();
    let mut command = Command::new(dql_exe());
    command
        .args(["query", "-q"])
        .env("DQL_STATE_DIR", dir.path().join("state"))
        .env("TERM", "dumb")
        .env_remove("RUST_BACKTRACE");
    let mut pty = PtyChild::spawn(command);
    let pid = pty.child.id() as libc::pid_t;
    let started = std::time::Instant::now();
    let outcome = pty.run_until(b"", std::time::Duration::from_secs(3));
    let transcript = outcome.expect_err("the child exited on its own");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "the deadline did not return in time"
    );
    assert!(
        transcript.contains("dql> "),
        "it was at its prompt: {transcript}"
    );
    // Reaped: its status is known, and a signal finds no such process.
    assert!(matches!(pty.child.try_wait(), Ok(Some(_))));
    // SAFETY: signal 0 probes for the process and delivers nothing.
    let probe = unsafe { libc::kill(pid, 0) };
    assert_eq!(probe, -1, "the child is still there");
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}
