// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The storage-safety boundaries a SQLite session can witness from outside:
//! an imprint whose source reads another connection than its target
//! refuses before the target is touched, and a compile-stage inspection of
//! a statement sequence runs none of its statements. Every expectation
//! here is hand-derived; the sentinels are the database files themselves.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

/// `dql query` in `dir`, with `args` after the subcommand and `stdin` as
/// the program when given.
fn dql(dir: &Path, args: &[&str], stdin: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dql"));
    command
        .arg("query")
        .args(args)
        .current_dir(dir)
        .env("DQL_STATE_DIR", dir.join("state"))
        .env_remove("DQL_DIALECT")
        .env_remove("DQL_TEST_PANIC")
        .env_remove("RUST_BACKTRACE")
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn dql");
    if let Some(text) = stdin {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(text.as_bytes())
            .expect("write the program");
    }
    child.wait_with_output().expect("wait for dql")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).to_string()
}

fn sqlite(path: &Path, script: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(script)
        .unwrap();
}

fn count(path: &Path, sql: &str) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

fn tables(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT name FROM sqlite_master WHERE type IN ('table', 'view') ORDER BY name")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A library whose one entity's rule reads the runtime database's own
/// `connection` table, which is served by connection 1 — never by the
/// target.
const SYS_LIBRARY: &str = "conns(*) :- sys::connections.connection(*) |> (id, resource_uri)
(~~ddl:\"_internal\"
  imprinting(*) :- _(entity, materialization, extent @ \"conns\", \"table\", \"permanent\")
~~)
";

const IMPRINT_SYS: &str = "#!dql query-sequence
consult!(\"bp_sys.dql\", \"lib::bs\")(*)
imprint!(\"lib::bs\", \"main\")(*)
main.conns(*)
";

const FEDERATION: &str = "operational/federation-prohibited";

/// The decoy: the target holds a table of the source's name. The act
/// refuses by name, the target keeps its decoy rows and gains nothing.
#[test]
fn an_imprint_reading_the_runtime_database_refuses_before_the_target_is_touched() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("decoy.sqlite");
    sqlite(
        &db,
        "CREATE TABLE connection(id INTEGER, resource_uri TEXT);
         INSERT INTO connection VALUES (901, 'DECOY-1'), (902, 'DECOY-2');",
    );
    std::fs::write(tmp.path().join("bp_sys.dql"), SYS_LIBRARY).unwrap();
    std::fs::write(tmp.path().join("imprint_sys.dql"), IMPRINT_SYS).unwrap();

    let out = dql(
        tmp.path(),
        &["--db", "decoy.sqlite", "-f", "csv", "--file", "imprint_sys.dql"],
        None,
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success(), "the decoy was copied: {}", text(&out.stdout));
    assert!(stderr.contains(FEDERATION), "{stderr}");
    assert!(stderr.contains("'conns'"), "{stderr}");
    assert_eq!(tables(&db), vec!["connection".to_string()], "the target gained an object");
    assert_eq!(count(&db, "SELECT count(*) FROM connection WHERE id IN (901, 902)"), 2);
}

/// The same source into a target holding no same-named table refuses by
/// the same name: the judgment is about where the source reads, not about
/// what the target happens to hold.
#[test]
fn an_imprint_reading_the_runtime_database_refuses_without_a_decoy_too() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("plain.sqlite");
    sqlite(&db, "CREATE TABLE unrelated(x INTEGER);");
    std::fs::write(tmp.path().join("bp_sys.dql"), SYS_LIBRARY).unwrap();
    std::fs::write(tmp.path().join("imprint_sys.dql"), IMPRINT_SYS).unwrap();

    let out = dql(
        tmp.path(),
        &["--db", "plain.sqlite", "-f", "csv", "--file", "imprint_sys.dql"],
        None,
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success(), "{}", text(&out.stdout));
    assert!(stderr.contains(FEDERATION), "{stderr}");
    assert!(!stderr.contains("no such table"), "the target was reached: {stderr}");
    assert_eq!(tables(&db), vec!["unrelated".to_string()]);
}

/// The read hidden behind a stored definition of the library: the
/// imprinted rule names only a sibling rule, whose body reads connection 1.
#[test]
fn an_imprint_reading_the_runtime_database_through_a_stored_definition_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("hidden.sqlite");
    sqlite(
        &db,
        "CREATE TABLE connection(id INTEGER, resource_uri TEXT);
         INSERT INTO connection VALUES (901, 'DECOY-1');",
    );
    std::fs::write(
        tmp.path().join("bp_sys.dql"),
        "hidden(*) :- sys::connections.connection(*) |> (id, resource_uri)
conns(*) :- hidden(*)
(~~ddl:\"_internal\"
  imprinting(*) :- _(entity, materialization, extent @ \"conns\", \"table\", \"permanent\")
~~)
",
    )
    .unwrap();
    std::fs::write(tmp.path().join("imprint_sys.dql"), IMPRINT_SYS).unwrap();

    let out = dql(
        tmp.path(),
        &["--db", "hidden.sqlite", "-f", "csv", "--file", "imprint_sys.dql"],
        None,
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success(), "{}", text(&out.stdout));
    assert!(stderr.contains(FEDERATION), "{stderr}");
    assert_eq!(tables(&db), vec!["connection".to_string()]);
}

/// Controls: a source reading the target's own table, a source reading
/// nothing physical, and a source reading a schema attached to the same
/// connection all imprint, and answer the rows the library derives.
#[test]
fn imprints_reading_the_target_nothing_or_an_attached_schema_proceed() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("main.sqlite");
    sqlite(&db, "CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1), (2), (3);");
    let side = tmp.path().join("side.sqlite");
    sqlite(&side, "CREATE TABLE s(k INTEGER); INSERT INTO s VALUES (10), (20);");
    std::fs::write(
        tmp.path().join("bp.dql"),
        "own(*) :- t(*) |> (id)
literal(*) :- _(x @ 7; 8)
attached(*) :- side.s(*) |> (k)
(~~ddl:\"_internal\"
  imprinting(*) :- _(entity, materialization, extent @ \"own\", \"table\", \"permanent\"; \"literal\", \"table\", \"permanent\"; \"attached\", \"table\", \"permanent\")
~~)
",
    )
    .unwrap();
    std::fs::write(
        tmp.path().join("imprint.dql"),
        "#!dql query-sequence
mount!(\"side.sqlite\", \"side\")(*)
consult!(\"bp.dql\", \"lib::bp\")(*)
imprint!(\"lib::bp\", \"main\")(*)
main.own(*) |> #(id)
",
    )
    .unwrap();

    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "-f", "csv", "--file", "imprint.dql"],
        None,
    );
    let stderr = text(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(text(&out.stdout), "id\n1\n2\n3\n");
    for (query, rows) in [
        ("literal(*) |> #(x)", "x\n7\n8\n"),
        ("attached(*) |> #(k)", "k\n10\n20\n"),
    ] {
        let out = dql(tmp.path(), &["--db", "main.sqlite", "-f", "csv", query], None);
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert_eq!(text(&out.stdout), rows);
    }
    assert_eq!(
        tables(&db),
        vec!["attached", "literal", "own", "t"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>()
    );
}

/// A sequence inspected to SQL: the earlier statements are compiled, not
/// run. The sentinel is a statement that compiles and fails only when run
/// — SQLite refuses `abs` of the most negative integer at execution.
const OVERFLOW_PREFIX: &str = "#!dql query-sequence
t(*) |> (id, abs:(-9223372036854775808) as z)
t(*) |> (id)
";

#[test]
fn a_compile_stage_inspection_of_a_sequence_runs_no_earlier_statement() {
    let tmp = tempfile::tempdir().unwrap();
    sqlite(
        &tmp.path().join("main.sqlite"),
        "CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1);",
    );
    std::fs::write(tmp.path().join("seq.dql"), OVERFLOW_PREFIX).unwrap();

    // Executed, the earlier statement fails: the normal execution control.
    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "-f", "csv", "--file", "seq.dql"],
        None,
    );
    assert!(!out.status.success(), "{}", text(&out.stdout));
    assert!(text(&out.stderr).contains("overflow"), "{}", text(&out.stderr));

    // Inspected to SQL, it is compiled and never run: the last statement's
    // SQL is the whole answer.
    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "--to", "sql", "-f", "raw", "--file", "seq.dql"],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "SELECT t.id AS id\nFROM t");
}

/// An earlier statement that does not compile still fails the inspection,
/// and a pure sequence still answers the last statement's SQL.
#[test]
fn a_compile_stage_inspection_still_judges_every_earlier_statement() {
    let tmp = tempfile::tempdir().unwrap();
    sqlite(
        &tmp.path().join("main.sqlite"),
        "CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1);",
    );
    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "--to", "sql", "-f", "raw", "--sequential"],
        Some("nosuch(*)\n\nt(*)\n"),
    );
    assert!(!out.status.success(), "{}", text(&out.stdout));
    assert!(
        text(&out.stderr).contains("semantic/resolution/table"),
        "{}",
        text(&out.stderr)
    );

    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "--to", "sql", "-f", "raw", "--sequential"],
        Some("t(*)\n\nt(*) |> (id)\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "SELECT t.id AS id\nFROM t");
}

/// An effect earlier in an inspected sequence is refused by the compile's
/// own purity, and the session it would have shaped is untouched: the last
/// statement never sees the mount.
#[test]
fn a_compile_stage_inspection_refuses_an_earlier_effect_without_running_it() {
    let tmp = tempfile::tempdir().unwrap();
    sqlite(
        &tmp.path().join("main.sqlite"),
        "CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1);",
    );
    sqlite(&tmp.path().join("side.sqlite"), "CREATE TABLE s(k INTEGER);");
    let out = dql(
        tmp.path(),
        &["--db", "main.sqlite", "--to", "sql", "-f", "raw", "--sequential"],
        Some("mount!(\"side.sqlite\", \"side\")(*)\n\nside.s(*)\n"),
    );
    assert!(!out.status.success(), "{}", text(&out.stdout));
    let stderr = text(&out.stderr);
    assert!(stderr.contains("semantic/effect/compile/purity"), "{stderr}");
    assert!(stderr.contains("mount!"), "{stderr}");
    assert!(text(&out.stdout).is_empty());
}
