// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! A relation fed into a served call reaches the call as the literals an
//! anonymous table's cells carry for the same values: SQL NULL the null
//! literal, a number its number, text its string. A stored relation and
//! the same relation written inline therefore meet the call's own argument
//! admission alike — `sys::execution.compile` takes two strings — and no
//! value is spelled as text it is not. A value no literal spells (a BLOB,
//! a REAL that is not finite) refuses where it would become an argument.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// One `dql query -f tsv` run, bounded: killed if it has not ended in 60
/// seconds. Answers the rows, or the refusal's identity and its text.
fn run(dir: &Path, query: &str) -> Result<String, (String, String)> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dql"))
        .args(["query", "--db", "f.sqlite", "-f", "tsv", query])
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dql");
    let mut out = child.stdout.take().unwrap();
    let mut err = child.stderr.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        out.read_to_string(&mut text).map(|_| text)
    });
    let errors = std::thread::spawn(move || {
        let mut text = String::new();
        err.read_to_string(&mut text).map(|_| text)
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("dql {query:?} did not end within 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let stdout = reader.join().unwrap().unwrap();
    let stderr = errors.join().unwrap().unwrap();
    if status.success() {
        return Ok(stdout);
    }
    let identity = stderr
        .split("[delightql-error://")
        .nth(1)
        .and_then(|rest| rest.split(']').next())
        .unwrap_or_else(|| panic!("a refusal without an identity: {stderr}"))
        .to_string();
    Err((identity, stderr))
}

/// Tables without declared types, so each cell keeps the class it was
/// inserted with.
fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let conn = rusqlite::Connection::open(dir.path().join("f.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TABLE f_null(stage, source);        INSERT INTO f_null VALUES ('sql', NULL);
         CREATE TABLE f_null_text(stage, source);   INSERT INTO f_null_text VALUES ('sql', 'NULL');
         CREATE TABLE f_text(stage, source);        INSERT INTO f_text VALUES ('sql', '_(x ---- 1)');
         CREATE TABLE f_integer(stage, source);     INSERT INTO f_integer VALUES ('sql', 42);
         CREATE TABLE f_real(stage, source);        INSERT INTO f_real VALUES ('sql', 1.5);
         CREATE TABLE f_stage(stage, source);       INSERT INTO f_stage VALUES (7, '_(x ---- 1)');
         CREATE TABLE f_blob(stage, source);        INSERT INTO f_blob VALUES ('sql', x'5f2878202d2d2d2d203129');
         CREATE TABLE f_infinite(stage, source);    INSERT INTO f_infinite VALUES ('sql', 9e999);",
    )
    .unwrap();
    for (table, class) in [
        ("f_null", "null"),
        ("f_null_text", "text"),
        ("f_integer", "integer"),
        ("f_real", "real"),
        ("f_blob", "blob"),
        ("f_infinite", "real"),
    ] {
        let stored: String = conn
            .query_row(&format!("SELECT typeof(source) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(stored, class, "{table}");
    }
    dir
}

fn compile(source: &str) -> String {
    format!("{source} |> sys::execution.compile(*) |> (query, representation, error)")
}

const BINDING: &str = "semantic/directive/binding/value";

/// Each stored class against its inline neighbour: the same answer, rows
/// or refusal, identity and text.
#[test]
fn a_stored_feed_and_its_inline_neighbour_answer_alike() {
    let dir = fixture();
    let pairs = [
        ("f_null(*)", r#"_(stage, source ---- "sql", null)"#),
        ("f_null_text(*)", r#"_(stage, source ---- "sql", "NULL")"#),
        ("f_text(*)", r#"_(stage, source ---- "sql", "_(x ---- 1)")"#),
        ("f_integer(*)", r#"_(stage, source ---- "sql", 42)"#),
        ("f_real(*)", r#"_(stage, source ---- "sql", 1.5)"#),
        ("f_stage(*)", r#"_(stage, source ---- 7, "_(x ---- 1)")"#),
    ];
    for (stored, inline) in pairs {
        let fed = run(dir.path(), &compile(stored));
        let written = run(dir.path(), &compile(inline));
        assert_eq!(fed, written, "{stored} against {inline}");
    }
}

/// What those answers are, by the call's own contract.
#[test]
fn the_call_admits_text_and_refuses_every_other_class() {
    let dir = fixture();
    let refused = |table: &str, argument: &str| {
        let (identity, stderr) = run(dir.path(), &compile(table)).unwrap_err();
        assert_eq!(identity, BINDING, "{table}: {stderr}");
        assert!(
            stderr.contains(&format!(
                "sys::execution.compile() {argument} must be a string literal"
            )),
            "{table}: {stderr}"
        );
    };
    refused("f_null(*)", "source");
    refused("f_integer(*)", "source");
    refused("f_real(*)", "source");
    refused("f_stage(*)", "stage");

    assert_eq!(
        run(dir.path(), &compile("f_text(*)")).unwrap(),
        "query\trepresentation\terror\n_(x ---- 1)\tSELECT 1 AS x\t\\N\n"
    );
    // The four characters are text, compiled as the text they are.
    assert_eq!(
        run(dir.path(), &compile("f_null_text(*)")).unwrap(),
        "query\trepresentation\terror\nNULL\t\\N\tdelightql-error://parse/general\n"
    );
}

/// No literal spells a BLOB or an infinite REAL: the feed refuses each,
/// naming the call, the row and the column, and never compiles a text
/// standing in for it. The inline cell holding the same BLOB is refused by
/// the call's own admission under the same identity.
#[test]
fn a_value_no_literal_spells_refuses_at_the_feed() {
    let dir = fixture();
    for (table, class) in [
        ("f_blob(*)", "a BLOB"),
        ("f_infinite(*)", "a REAL that is not finite"),
    ] {
        let (identity, stderr) = run(dir.path(), &compile(table)).unwrap_err();
        assert_eq!(identity, BINDING, "{table}: {stderr}");
        assert!(
            stderr.contains(&format!(
                "sys::execution.compile received {class} at row 1, column source of its fed relation"
            )),
            "{table}: {stderr}"
        );
    }
    let (identity, _) = run(
        dir.path(),
        &compile(r#"_(stage, source ---- "sql", unhex:("5f2878202d2d2d2d203129"))"#),
    )
    .unwrap_err();
    assert_eq!(identity, BINDING);
}

/// A computed relation is fed the same way as a stored one.
#[test]
fn a_computed_feed_answers_as_the_stored_one() {
    let dir = fixture();
    let computed =
        |cell: &str| format!(r#"_(stage, h ---- "sql", {cell}) |> (stage, unhex:(h) as source)"#);
    assert_eq!(
        run(dir.path(), &compile(&computed("null"))),
        run(dir.path(), &compile("f_null(*)"))
    );
    let (identity, stderr) = run(
        dir.path(),
        &compile(&computed(r#""5f2878202d2d2d2d203129""#)),
    )
    .unwrap_err();
    assert_eq!(identity, BINDING);
    assert!(
        stderr.contains("received a BLOB at row 1, column source"),
        "{stderr}"
    );
}
