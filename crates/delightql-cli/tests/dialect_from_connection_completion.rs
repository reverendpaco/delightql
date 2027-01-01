// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The target of a statement is the connection its reads reach, witnessed
//! from a SQLite session alone: the retired dialect override refuses by
//! name on every road (flag, variable, the compile relation's former third
//! argument), a compile stage renders for the connection, a statement with
//! no read runs on `main`'s connection, shipping computes its input once,
//! two connections refuse by name, and an unused declaration's read selects
//! nothing. Every expectation is hand-derived.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

/// `dql <args>` in `dir`, with `env` set and `stdin` as the program when
/// given.
fn dql(dir: &Path, args: &[&str], env: &[(&str, &str)], stdin: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dql"));
    command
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
    for (name, value) in env {
        command.env(name, value);
    }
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

fn fixture(dir: &Path) -> String {
    let path = dir.join("a.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE t(id INTEGER, label TEXT); INSERT INTO t VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');")
        .unwrap();
    path.to_str().unwrap().to_string()
}

/// The retired `--dialect` refuses by name on every road — executing,
/// inspecting, digesting, serving — whatever its value, the connection's
/// own engine included, before any session opens: nothing renders for a
/// dialect no connection speaks, and an explicit request silently ignored
/// would be a silent wrong.
#[test]
fn the_retired_dialect_flag_refuses_on_every_road() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    for args in [
        &[
            "query",
            "--db",
            &db,
            "--dialect",
            "duckdb",
            "-f",
            "csv",
            "t(*)",
        ][..],
        &[
            "query",
            "--db",
            &db,
            "--dialect",
            "sqlite",
            "-f",
            "csv",
            "t(*)",
        ][..],
        &[
            "query",
            "--db",
            &db,
            "--dialect",
            "duckdb",
            "--to",
            "sql",
            "-f",
            "raw",
            "t(*)",
        ][..],
        &[
            "query",
            "--db",
            &db,
            "--dialect",
            "duckdb",
            "--to",
            "hash",
            "t(*)",
        ][..],
        &["server", "--db", &db, "--dialect", "duckdb"][..],
        &["--dialect", "postgres", "query", "-f", "csv", "_(x@1)"][..],
    ] {
        let out = dql(tmp.path(), args, &[], None);
        let stderr = text(&out.stderr);
        assert!(!out.status.success(), "{args:?} ran: {}", text(&out.stdout));
        assert!(
            stderr.contains("--dialect") && stderr.contains("retired"),
            "{args:?}: {stderr}"
        );
        assert!(!stderr.contains("delightql-error://"), "{args:?}: {stderr}");
    }
}

/// The retired `DQL_DIALECT` refuses by name whatever the command and
/// whatever its value; unset, the same invocations run.
#[test]
fn the_retired_environment_variable_refuses_whatever_the_command() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    for (args, value) in [
        (
            &["query", "--db", &db, "-f", "csv", "t(*) |> (id)"][..],
            "duckdb",
        ),
        (
            &["query", "--db", &db, "-f", "csv", "t(*) |> (id)"][..],
            "sqlite",
        ),
        (
            &[
                "query",
                "--db",
                &db,
                "--to",
                "sql",
                "-f",
                "raw",
                "t(*) |> (id)",
            ][..],
            "duckdb",
        ),
        (&["man", "dql"][..], "duckdb"),
    ] {
        let out = dql(tmp.path(), args, &[("DQL_DIALECT", value)], None);
        let stderr = text(&out.stderr);
        assert!(
            !out.status.success(),
            "{args:?} ran under DQL_DIALECT={value}: {}",
            text(&out.stdout)
        );
        assert!(
            stderr.contains("DQL_DIALECT") && stderr.contains("retired"),
            "{args:?}: {stderr}"
        );
    }
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "t(*) |> (id)"],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "id\n1\n2\n3\n");
    let out = dql(tmp.path(), &["man", "dql"], &[], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
}

/// A compile stage renders for the connection the statement's reads reach,
/// as execution would spell it: SQLite's vocabulary does not know `median:`,
/// so the row-wise call is the author's position and renders. The compile
/// relation takes two arguments; its former third, a dialect to render for,
/// refuses by name, known dialect or not.
#[test]
fn a_rendering_is_the_connections_and_the_third_argument_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "--to",
            "sql",
            "-f",
            "raw",
            "t(*) |> (id, median:(id) as m)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).contains("median(t.id)"),
        "{}",
        text(&out.stdout)
    );
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "sys::execution.compile(\"sql\", \"t(*) |> (id)\")(*) |> (error)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "error\n\n",
        "the compile relation answers with no error"
    );
    for dialect in ["duckdb", "sqlite", "oracle"] {
        let statement =
            format!("sys::execution.compile(\"sql\", \"t(*) |> (id)\", \"{dialect}\")(*) |> (error)");
        let out = dql(
            tmp.path(),
            &["query", "--db", &db, "-f", "csv", &statement],
            &[],
            None,
        );
        assert!(!out.status.success(), "{dialect}: {}", text(&out.stdout));
        let stderr = text(&out.stderr);
        assert!(
            stderr.contains("semantic/directive/binding/arity"),
            "{dialect}: {stderr}"
        );
        assert!(
            stderr.contains("third argument") && stderr.contains("retired"),
            "{dialect}: {stderr}"
        );
    }
}

/// Shipping a query's result preserves the query's target and computes it
/// once: in a SQLite session the shipped set reaches the console exactly
/// once before the receipt, through an ordinary relation and through a
/// query-local body alike.
#[test]
fn shipping_computes_the_input_once_and_returns_its_receipt() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "_(x @ 1; 2; 3) ~> total:(x) as s |> stdout!(*)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.starts_with("s\n6\nsuccess,operation,returned\n1,stdout!,"),
        "{stdout}"
    );
    assert_eq!(stdout.matches("\n6\n").count(), 1, "{stdout}");
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "--sequential"],
        &[],
        Some("v(*) :- t(*) |> (id)\n=====\nv(*) |> stdout!(*)\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.starts_with("id\n1\n2\n3\nsuccess,operation,returned\n1,stdout!,"),
        "{stdout}"
    );
    assert_eq!(stdout.matches("1\n2\n3\n").count(), 1, "{stdout}");
}

/// A statement reaching two connections refuses by name, naming both: the
/// runtime database (connection 1) beside the user's data (connection 2).
/// A read an unused declaration makes selects nothing: the statement's
/// demanded reads alone count.
#[test]
fn two_connections_refuse_by_name_and_an_unused_declaration_selects_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "sys::connections.connection(*) as c, t(*), c.id = t.id |> (t.label)",
        ],
        &[],
        None,
    );
    assert!(!out.status.success(), "{}", text(&out.stdout));
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("operational/federation-prohibited"),
        "{stderr}"
    );
    assert!(stderr.contains("connections 1, 2"), "{stderr}");
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "--sequential"],
        &[],
        Some("unused(*) :- sys::connections.connection(*) |> (id)\n=====\nt(*) ~> count:(*) as n\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "n\n3\n");
}

/// A statement with no read runs on the connection backing `main`, whose
/// vocabulary judges it: SQLite reduces `total:`, so it is admitted in a
/// reduction and refused row-wise, and a program with no read and no
/// placement runs on the session.
#[test]
fn a_statement_with_no_read_runs_on_main() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "_(x @ 1; 2; 3) ~> total:(x) as s",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "s\n6\n");
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "_(x @ 1; 2; 3) |> (x, total:(x) as s)",
        ],
        &[],
        None,
    );
    assert!(
        text(&out.stderr).contains("semantic/constraint/implicit_aggregation"),
        "{}",
        text(&out.stderr)
    );
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "--sequential"],
        &[],
        Some("_(id, label @ 7, \"x\"; 8, \"y\") |> temp_table!(lit(*))(*)\nlit(*)\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "id,label\n7,x\n8,y\n");
}

/// A session act beside a data computation does not move the data and still
/// acts on the catalog: in a SQLite session the mixed program answers the
/// data (SQLite reduces `total:`), the alias it carried is usable afterwards,
/// a pure alias answers its receipt, and the shipped mixed form ships the
/// data once before one joined receipt.
#[test]
fn a_session_act_beside_a_data_computation_leaves_the_data_where_it_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "_(x @ 1; 2; 3) ~> total:(x) as t, alias!(\"main\", \"M\")(*) |> (t)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "t\n6\n");
    // A sequence answers its final statement: the alias the first one
    // carried is in effect for the second.
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "--sequential"],
        &[],
        Some("_(x @ 1; 2; 3) ~> total:(x) as t, alias!(\"main\", \"M\")(*) |> (t)\nM.t(*) |> (id)\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "id\n1\n2\n3\n");
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "alias!(\"main\", \"M\")(*)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "success,operation,namespace,shorthand\n1,alias!,main,M\n"
    );
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "_(x @ 1; 2; 3) ~> total:(x) as t |> stdout!(*), alias!(\"main\", \"M\")(*)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(&lines[..2], &["t", "6"], "{stdout}");
    assert_eq!(lines.len(), 4, "{stdout}");
    assert!(
        lines[3].contains("1,stdout!,") && lines[3].contains("1,alias!,main,M"),
        "{stdout}"
    );
    assert_eq!(stdout.matches("\n6\n").count(), 1, "{stdout}");
}

/// A two-run program reads in its first run and creates in its second on
/// the one connection both reach; a creation whose source reads through a
/// query-local definition is placed where the definition reads.
#[test]
fn placement_and_reads_agree_across_runs_and_through_definitions() {
    let tmp = tempfile::tempdir().unwrap();
    let db = fixture(tmp.path());
    let out = dql(
        tmp.path(),
        &[
            "query",
            "--db",
            &db,
            "-f",
            "csv",
            "t(*) |> table!(t_copy(*))(*) ; t_copy(*) |> temp_table!(t_copy2(*))(*)",
        ],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).contains("1,temp_table!,main.t_copy2,"),
        "{}",
        text(&out.stdout)
    );
    let out = dql(
        tmp.path(),
        &["query", "--db", &db, "-f", "csv", "--sequential"],
        &[],
        Some(
            "v(*) :- t(*) |> (id)\n=====\nv(*) |> temp_table!(v_copy(*))(*)\nv_copy(*) ~> count:(*) as n\n",
        ),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "n\n3\n");
}
