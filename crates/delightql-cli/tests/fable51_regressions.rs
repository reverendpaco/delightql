// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Outside-observable CLI contracts that a result-hash ball cannot express:
//! bootstrap warnings, contradictory environment diagnostics, and the absence
//! of compiler-invariant reports without prescribing a new diagnostic leaf.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn run(dir: &Path, args: &[&str], dialect_env: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dql"));
    command
        .args(args)
        .current_dir(dir)
        .env("DQL_STATE_DIR", dir.join("state"))
        .env_remove("DQL_DIALECT")
        .env_remove("DQL_TEST_PANIC")
        .env_remove("RUST_BACKTRACE")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(value) = dialect_env {
        command.env("DQL_DIALECT", value);
    }
    let mut child = command.spawn().expect("spawn dql");
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let out_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).unwrap();
        bytes
    });
    let err_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).unwrap();
        bytes
    });
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll dql") {
            break status;
        }
        if start.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            let _ = child.wait();
            let stdout = out_reader.join().unwrap();
            let stderr = err_reader.join().unwrap();
            panic!(
                "dql exceeded ten seconds: {}{}",
                String::from_utf8_lossy(&stdout),
                String::from_utf8_lossy(&stderr)
            );
        }
        thread::sleep(Duration::from_millis(10));
    };
    Output {
        status,
        stdout: out_reader.join().unwrap(),
        stderr: err_reader.join().unwrap(),
    }
}

/// The host's bootstrap and the user's statements compile for the
/// connections their reads reach; there is no requested output dialect any
/// more, and a rendering is the connection's. The former `--dialect` and
/// `DQL_DIALECT` refuse by name on every road, the SQLite rendering they
/// once governed included.
#[test]
fn f25_a_rendering_is_the_connections_and_the_retired_override_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(tmp.path(), &["query", "--to", "sql", "-f", "raw", "_(n @ 1)"], None);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("SELECT 1 AS n"), "{stdout}");
    assert!(stderr.is_empty(), "{stderr}");
    for (args, env) in [
        (&["query", "--dialect", "postgres", "--to", "sql", "-f", "raw", "_(b @ true)"][..], None),
        (&["query", "--dialect", "sqlite", "--to", "sql", "-f", "raw", "_(b @ true)"][..], None),
        (&["query", "--to", "sql", "-f", "raw", "_(b @ true)"][..], Some("postgres")),
        (&["query", "--db", "new.db", "--create-db", "--dialect", "postgres", "--to", "sql", "-f", "raw", "_(b @ true)"][..], None),
        (&["man", "dql"][..], Some("postgres")),
        (&["explain", "semantic/cast"][..], Some("postgres")),
    ] {
        let out = run(tmp.path(), args, env);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?} {env:?} ran: {}", String::from_utf8_lossy(&out.stdout));
        assert!(stderr.contains("retired"), "{args:?} {env:?}: {stderr}");
        assert!(!stderr.contains("could not be installed"), "{args:?} {env:?}: {stderr}");
    }
    assert!(!tmp.path().join("new.db").exists(), "the refused invocation created nothing");
}

/// Failure and "ignoring" cannot both describe the handling of one
/// environment value. The corpus cannot choose the CLI process environment.
#[test]
fn f34_rejected_dialect_is_not_also_reported_as_ignored() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(tmp.path(), &["query", "_(n @ 1)"], Some("no_such_dialect"));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "invalid dialect succeeded");
    assert!(stderr.contains("DQL_DIALECT") && stderr.contains("retired"), "{stderr}");
    assert!(
        !stderr
            .lines()
            .any(|line| line.contains("DQL_DIALECT") && line.contains("ignoring")),
        "the refused setting was also claimed to be ignored: {stderr}"
    );
}

/// run! consumes a definition file with main!, not a utility query file.
/// Wrong file kind must refuse without a compiler-invariant report; this
/// checks stderr without inventing a required new URI or accepting the file.
#[test]
fn f26_run_refuses_a_query_sequence_without_an_internal_error() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("utility.dql"),
        "#!dql query-sequence\n_(n @ 1)\n_(n @ 2)\n",
    )
    .unwrap();
    let out = run(tmp.path(), &["query", "run!(\"utility.dql\")(*)"], None);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "run! accepted a utility file");
    assert!(
        !stderr.contains("internal error") && !stderr.contains("delightql-error://internal/"),
        "wrong authored file kind became a compiler defect: {stderr}"
    );
}

/// A file that begins `#!dql query-sequence` states its own category: it
/// runs statement by statement and answers its last one, with or without
/// `--sequential`. A file of bare queries without the line still needs the
/// flag, since its bytes alone read as definitions.
#[test]
fn the_query_sequence_line_alone_selects_the_sequential_entrance() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("marked.dql"),
        "#!dql query-sequence\n_(x @ 1)\n\n_(y @ 2)\n",
    )
    .unwrap();
    std::fs::write(tmp.path().join("bare.dql"), "_(x @ 1)\n\n_(y @ 2)\n").unwrap();
    for args in [
        &["query", "--file", "marked.dql", "-f", "csv"][..],
        &["query", "--sequential", "--file", "marked.dql", "-f", "csv"],
        &["query", "--sequential", "--file", "bare.dql", "-f", "csv"],
    ] {
        let out = run(tmp.path(), args, None);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{args:?}: {stderr}");
        assert_eq!(String::from_utf8_lossy(&out.stdout), "y\n2\n", "{args:?}");
    }
    let out = run(
        tmp.path(),
        &["query", "--file", "bare.dql", "-f", "csv"],
        None,
    );
    assert!(
        !out.status.success(),
        "a bare file ran as a sequence unasked"
    );
}

/// The lawful definition-file form remains executable, independently of the
/// utility-file refusal. A run that merely refuses every file fails here.
#[test]
fn f26_run_definition_file_control() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("job.dql"),
        "main!(*) :- _(v @ 7) |> returning!(*)\n",
    )
    .unwrap();
    let out = run(
        tmp.path(),
        &["query", "-f", "json", "run!(\"job.dql\")(*)"],
        None,
    );
    assert!(out.status.success(), "{out:?}");
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0]["success"] == 1 || rows[0]["success"] == "1",
        "{rows:?}"
    );
    assert_eq!(rows[0]["operation"], "main!");
}

/// No success/refusal policy is inferred from a grammar-only spelling here.
/// Either lawful answer must avoid blaming a missing authored marker on a
/// compiler invariant; the precise admission/diagnostic remains to be judged.
#[test]
fn f28_sourceless_inner_form_never_reports_a_normalizer_invariant() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        tmp.path(),
        &[
            "query",
            "_(id @ 1; 2) |> (id, _:( ~> id * 2 as x) as twice)",
        ],
        None,
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("internal error") && !stderr.contains("delightql-error://internal/"),
        "authored inner form became a compiler defect: {stderr}"
    );
}

#[test]
fn f28_named_inner_relation_control() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        tmp.path(),
        &[
            "query",
            "-f",
            "csv",
            "_(id @ 1; 2) |> (id, _:(, _(v @ 2) ~> sum:(v)) as twice)",
        ],
        None,
    );
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "id,twice\n1,2\n2,2"
    );
}

/// Ambiguity remains a refusal, but a compiler-generated wrapper is not an
/// authored candidate that a programmer can qualify to disambiguate.
#[test]
fn f11_ambiguity_does_not_offer_a_compiler_wrap_as_a_candidate() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        tmp.path(),
        &[
            "query",
            "sys::meta::(*), entities ~= ~> {name, type} |> (name, type)",
        ],
        None,
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "ambiguous name was accepted");
    assert!(stderr.contains("ambiguous"), "{stderr}");
    assert!(!stderr.contains("compiler wrap"), "{stderr}");
}

#[test]
fn f11_authored_ambiguity_control() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        tmp.path(),
        &["query", "left_rows(*) :- _(id @ 1)\nright_rows(*) :- _(id @ 1)\n=====\nleft_rows(*), right_rows(*), left_rows.id = right_rows.id |> %(id ~> count:(*) as n)"],
        None,
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "ambiguous name was accepted");
    assert!(stderr.contains("ambiguous"), "{stderr}");
    assert!(
        stderr.contains("left_rows") && stderr.contains("right_rows"),
        "{stderr}"
    );
    assert!(!stderr.contains("compiler wrap"), "{stderr}");
}

/// A copy of the suite's DuckDB fixture in `dir`, or `None` (the test then
/// skips) when no DuckDB adapter sits beside the dql under test.
fn duckdb_fixture(dir: &Path) -> Option<std::path::PathBuf> {
    let dql = Path::new(env!("CARGO_BIN_EXE_dql"));
    if !dql.with_file_name("dql-fatboy-duckdb").exists() {
        eprintln!("SKIP: no dql-fatboy-duckdb next to {}", dql.display());
        return None;
    }
    let db = dir.join("probe.duckdb");
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../new_test_suite/databases/probe.duckdb"),
        &db,
    )
    .unwrap();
    Some(db)
}

/// A query that reads one DuckDB database alone is not federation, though
/// the CLI keeps SQLite catalogs of its own beside it: connections are
/// counted after resolution, by what the statement reads, never by the
/// namespaces the session holds. No dialect is stated anywhere.
#[test]
fn a_duckdb_query_alone_is_not_federation() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(db) = duckdb_fixture(tmp.path()) else {
        return;
    };
    let out = run(
        tmp.path(),
        &[
            "query",
            "--db",
            db.to_str().unwrap(),
            "-f",
            "csv",
            "probe(*) |> #(id) |> (id)",
        ],
        None,
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "id\n1\n2\n3\n");
}

/// A statement that reads DuckDB data and SQLite data together is
/// federation, which DelightQL refuses by name: it does not move rows
/// between engines.
#[test]
fn a_duckdb_and_sqlite_query_refuses_as_federation() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(db) = duckdb_fixture(tmp.path()) else {
        return;
    };
    let side = rusqlite::Connection::open(tmp.path().join("side.sqlite")).unwrap();
    side.execute_batch("CREATE TABLE t (k INTEGER); INSERT INTO t VALUES (1), (2);")
        .unwrap();
    drop(side);
    std::fs::write(
        tmp.path().join("fed.dql"),
        "mount!(\"side.sqlite\", \"side\")(*)\n\n\
         probe(*) as p, side.t(*) as s, p.id = s.k |> (p.id, s.k)\n",
    )
    .unwrap();
    let out = run(
        tmp.path(),
        &[
            "query",
            "--db",
            db.to_str().unwrap(),
            "--sequential",
            "--file",
            "fed.dql",
        ],
        None,
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "federation ran: {stderr}");
    assert!(
        stderr.contains("delightql-error://operational/federation-prohibited"),
        "{stderr}"
    );
}

/// A whole receipt piped into a directive refuses and advises a spelling;
/// the advised spelling runs. A receipt with a `returned` payload is told
/// to release it; one without, `mount!`'s, is told to pass on the
/// arguments its act took. Advising a release of a payload the receipt
/// does not declare sent the author to a second refusal, in a circle.
#[test]
fn a_receipt_shape_refusal_advises_a_spelling_that_runs() {
    let tmp = tempfile::tempdir().unwrap();
    rusqlite::Connection::open(tmp.path().join("file.db"))
        .unwrap()
        .execute_batch("CREATE TABLE t (x INTEGER);")
        .unwrap();
    std::fs::write(tmp.path().join("a.dql"), "x(*) :- _(v @ 1)\n").unwrap();
    for (receipt, releases) in [
        ("mount!(\"file.db\", \"f\")(*)", false),
        ("consult!(\"a.dql\", \"nsa\")(*)", true),
    ] {
        let refused = run(
            tmp.path(),
            &["query", &format!("{receipt} |> enlist!(*)")],
            None,
        );
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(!refused.status.success(), "{receipt}: {stderr}");
        assert!(
            stderr.contains("delightql-error://semantic/directive/chain/receipt_shape"),
            "{receipt}: {stderr}"
        );
        assert_eq!(
            stderr.contains(".returned(*)"),
            releases,
            "{receipt}: {stderr}"
        );
        let advised = stderr
            .rsplit_once("with `")
            .and_then(|(_, rest)| rest.split_once('`'))
            .map(|(spelling, _)| spelling.to_string())
            .unwrap_or_else(|| panic!("{receipt}: no advised spelling in {stderr}"));
        let followed = run(
            tmp.path(),
            &["query", &format!("{receipt} {advised}")],
            None,
        );
        assert!(
            followed.status.success(),
            "{receipt} {advised}: {}",
            String::from_utf8_lossy(&followed.stderr)
        );
    }
}

/// `sys::util.tables_as_d2` renders the live catalog as a d2 document:
/// each namespace a container, each table a `sql_table` shape listing its
/// typed columns in position order. It is a projection of the catalog, so
/// it shows the ledgers where they are now, and its braces balance.
#[test]
fn the_d2_utility_renders_the_live_catalog() {
    let tmp = tempfile::tempdir().unwrap();
    let out = run(
        tmp.path(),
        &["query", "-f", "raw", "sys::util.tables_as_d2(*)"],
        None,
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{out:?}");
    assert!(stdout.contains("\"sys::execution\": {"), "{stdout}");
    assert!(
        stdout.contains(
            "assertion: {\n  shape: sql_table\n  id: INTEGER\n  name: TEXT\n  source_file: TEXT\n"
        ),
        "{stdout}"
    );
    assert!(
        !stdout.contains("\"sys\": {"),
        "nothing is bare in sys: {stdout}"
    );
    assert_eq!(stdout.matches('{').count(), stdout.matches('}').count());
}

/// This tests agreement, not a requirement to advertise an errors table:
/// either errors is not advertised or the advertised table reads.
#[test]
fn f12_an_advertised_errors_table_is_readable() {
    let tmp = tempfile::tempdir().unwrap();
    let catalog = run(
        tmp.path(),
        &["query", "-f", "json", "sys::(*) |> (entities), entities ~= ~> {name, type}, type = \"DBPermanentTable\" |> (name)"],
        None,
    );
    assert!(catalog.status.success(), "{catalog:?}");
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&catalog.stdout).unwrap();
    if rows.iter().any(|row| row["name"] == "errors") {
        let read = run(tmp.path(), &["query", "sys.errors(*), # < 0"], None);
        assert!(
            read.status.success(),
            "catalog advertises an unreadable table: {read:?}"
        );
    }
}
