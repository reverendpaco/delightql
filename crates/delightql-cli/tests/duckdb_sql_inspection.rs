// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Compile-stage inspection on a DuckDB `main`, through the CLI and a live
//! adapter. The inspection is a no-read query over the served compile
//! relation, so it runs on `main`'s connection and reads that relation's
//! cells back through the adapter: a compilation's `error` cell is SQL
//! NULL, and only an absent cell reads as no error. Every expectation is
//! hand-derived or read from a SQLite `main` given the same source; no
//! digest is compared across engines.
//!
//! Run with `DQL_FATBOY_DIR` naming a directory that holds
//! `dql-fatboy-duckdb`, and `--include-ignored`.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

const LITERAL: &str = r#"_(a, b, c, d ---- null, "NULL", "", "x")"#;

fn adapters() -> PathBuf {
    let dir = std::env::var_os("DQL_FATBOY_DIR")
        .map(PathBuf::from)
        .expect("an adapter witness: set DQL_FATBOY_DIR to a directory holding dql-fatboy-duckdb");
    assert!(
        dir.join("dql-fatboy-duckdb").is_file(),
        "DQL_FATBOY_DIR ({}) holds no dql-fatboy-duckdb",
        dir.display()
    );
    dir
}

/// `dql query --db <db> <args>` in `dir`, the adapter pinned, the program
/// on stdin when given.
fn dql(dir: &Path, db: &str, args: &[&str], stdin: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dql"));
    command
        .arg("query")
        .arg("--db")
        .arg(db)
        .args(args)
        .current_dir(dir)
        .env("DQL_STATE_DIR", dir.join("state"))
        .env("DQL_FATBOY_DIR", adapters())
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

/// Its stdout, after asserting it succeeded.
fn answer(out: Output, what: &str) -> String {
    assert!(
        out.status.success(),
        "{what} failed: {}{}",
        text(&out.stdout),
        text(&out.stderr)
    );
    text(&out.stdout)
}

/// A copy of the suite's DuckDB fixture: `probe(id, label, big, missing)`,
/// three rows, `label` NULL on id 3 and `missing` NULL on ids 1 and 3.
fn duckdb_main(dir: &Path) -> String {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../new_test_suite/databases/probe.duckdb");
    let db = dir.join("probe.duckdb");
    std::fs::copy(fixture, &db).unwrap();
    db.to_str().unwrap().to_string()
}

fn sqlite_main(dir: &Path) -> String {
    let db = dir.join("probe.sqlite");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("CREATE TABLE probe(id INTEGER, label TEXT);")
        .unwrap();
    db.to_str().unwrap().to_string()
}

/// `--to sql` answers the connection's rendering, a read and a no-read
/// statement alike, and the no-read one is spelled for DuckDB: a JSON
/// array of integers is a plain `JSON_ARRAY` there, where SQLite's
/// rendering wraps each element in its REAL-exactness guard.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn sql_inspection_answers_the_duckdb_rendering() {
    let tmp = tempfile::tempdir().unwrap();
    let db = duckdb_main(tmp.path());
    let sql = |source: &str| {
        answer(
            dql(tmp.path(), &db, &["--to", "sql", "-f", "raw", source], None),
            source,
        )
    };
    assert_eq!(sql("_(x ---- 1)"), "SELECT 1 AS x");
    assert_eq!(
        sql("_(x ---- 1) |> ([x, x] as j)"),
        "SELECT JSON_ARRAY(1, 1) AS j"
    );
    assert_eq!(
        sql("probe(*)"),
        "SELECT probe.id AS id, probe.label AS label, probe.big AS big, probe.missing AS missing\nFROM probe"
    );
    // The table rendering of the same inspection, with its header.
    assert_eq!(
        answer(
            dql(tmp.path(), &db, &["--to", "sql", "_(x ---- 1)"], None),
            "--to sql (table)"
        ),
        "representation\nSELECT 1 AS x\n"
    );
}

/// Every compile stage answers on a DuckDB `main`, and the stages before
/// target spelling answer what they answer on a SQLite `main`.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn every_compile_stage_answers_on_a_duckdb_main() {
    let tmp = tempfile::tempdir().unwrap();
    let duck = duckdb_main(tmp.path());
    let lite = sqlite_main(tmp.path());
    for stage in ["cst", "ast-unresolved", "graph"] {
        let args = ["--to", stage, "-f", "raw", LITERAL];
        let on_duckdb = answer(dql(tmp.path(), &duck, &args, None), stage);
        let on_sqlite = answer(dql(tmp.path(), &lite, &args, None), stage);
        assert!(!on_duckdb.is_empty(), "{stage}: empty");
        assert_eq!(on_duckdb, on_sqlite, "{stage}");
    }
}

/// A refusal is still a refusal: the compile relation's present `error`
/// and `error_message` reach the user with the identity and the message.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn a_refused_compilation_keeps_its_identity_and_message() {
    let tmp = tempfile::tempdir().unwrap();
    let db = duckdb_main(tmp.path());
    for (source, expected) in [
        (
            "nosuch(*)",
            "[delightql-error://semantic/resolution/table] Table not found: nosuch",
        ),
        (
            "probe(*) |> (nope)",
            "[delightql-error://semantic/resolution/column] Column not found: nope",
        ),
    ] {
        let out = dql(tmp.path(), &db, &["--to", "sql", source], None);
        let stderr = text(&out.stderr);
        assert!(
            !out.status.success(),
            "{source} rendered: {}",
            text(&out.stdout)
        );
        assert!(stderr.contains(expected), "{source}: {stderr}");
        assert!(
            text(&out.stdout).is_empty(),
            "{source}: printed {}",
            text(&out.stdout)
        );
    }
}

/// The compile relation read directly: an absent field is JSON `null`, a
/// present one its text, in both shapes.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn the_compile_relation_carries_absent_fields_as_null() {
    let tmp = tempfile::tempdir().unwrap();
    let db = duckdb_main(tmp.path());
    let relation = |source: &str| {
        let query = format!(
            "sys::execution.compile(\"sql\", \"{source}\") |> (representation, error, error_message)"
        );
        answer(dql(tmp.path(), &db, &["-f", "json", &query], None), source)
    };
    assert_eq!(
        relation("_(x ---- 1)"),
        "[\n  {\"representation\": \"SELECT 1 AS x\", \"error\": null, \"error_message\": null}\n]\n"
    );
    assert_eq!(
        relation("nosuch(*)"),
        "[\n  {\"representation\": null, \"error\": \"delightql-error://semantic/resolution/table\", \
         \"error_message\": \"Table not found: nosuch\"}\n]\n"
    );
}

/// Ordinary results take the same road: SQL NULL, the text `NULL`, empty
/// text and other text are four values in every rendering and in the
/// digest, from a literal and from stored rows.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn results_keep_null_apart_from_its_spelling() {
    let tmp = tempfile::tempdir().unwrap();
    let db = duckdb_main(tmp.path());
    let run = |args: &[&str]| answer(dql(tmp.path(), &db, args, None), &args.join(" "));
    assert_eq!(
        run(&["-f", "json", LITERAL]),
        "[\n  {\"a\": null, \"b\": \"NULL\", \"c\": \"\", \"d\": \"x\"}\n]\n"
    );
    assert_eq!(run(&["-f", "csv", LITERAL]), "a,b,c,d\n,NULL,\"\",x\n");
    assert_eq!(
        run(&["-f", "csv", "probe(*) |> #(id) |> (id, label, missing)"]),
        "id,label,missing\n1,alpha,\n2,beta,7\n3,,\n"
    );
    let null_beside_text = run(&["-f", "hash", r#"_(a ---- null; "NULL"; "")"#]);
    let text_beside_text = run(&["-f", "hash", r#"_(a ---- "NULL"; "NULL"; "")"#]);
    assert_ne!(null_beside_text, text_beside_text);
}

/// A DuckDB mount under a SQLite `main` reads through the same adapter.
#[test]
#[ignore = "an adapter witness: DQL_FATBOY_DIR holding dql-fatboy-duckdb, run with --include-ignored"]
fn a_duckdb_mount_reads_null_as_null() {
    let tmp = tempfile::tempdir().unwrap();
    duckdb_main(tmp.path());
    let lite = sqlite_main(tmp.path());
    let program = "#!dql query-sequence\nmount!(\"probe.duckdb\", \"dk\")(*)\n\
                   dk.probe(*) |> #(id) |> (id, label, missing)\n";
    assert_eq!(
        answer(
            dql(tmp.path(), &lite, &["-f", "csv"], Some(program)),
            "mounted read"
        ),
        "id,label,missing\n1,alpha,\n2,beta,7\n3,,\n"
    );
}
