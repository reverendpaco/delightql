// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! ORDERING IS ADMITTED; PRESERVATION IS NOT IMPLIED. An ordering that the
//! statement does not present is lowered at its authored stage, and nothing
//! after it inherits its order. No answer observes this portably (the rows a
//! later step sees in order are the target's affair), so these contracts read
//! the SQL the CLI emits.

use std::path::Path;
use std::process::{Command, Stdio};

const R: &str = "r(*) :- _(id, s @ 1, 20; 2, 30; 3, 10)\n";

fn sql(dir: &Path, query: &str) -> String {
    sql_for(dir, &format!("{R}=====\n{query}"))
}

fn sql_for(dir: &Path, source: &str) -> String {
    let database = dir.join("empty.sqlite");
    let mut command = Command::new(env!("CARGO_BIN_EXE_dql"));
    command
        .args(["query", "--create-db", "--db"])
        .arg(&database)
        .args(["--to", "sql", source])
        .current_dir(dir)
        .env("DQL_STATE_DIR", dir.join("state"))
        .env_remove("DQL_DIALECT")
        .stdin(Stdio::null());
    let output = command.output().expect("spawn dql");
    assert!(
        output.status.success(),
        "{source}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 SQL")
        .lines()
        .last()
        .unwrap_or_default()
        .replace("\\n", "\n")
}

/// The lines of `sql` from the first `ORDER BY` on.
fn from_order_by(sql: &str) -> Vec<&str> {
    let lines: Vec<&str> = sql.lines().collect();
    let at = lines
        .iter()
        .position(|l| l.trim_start().starts_with("ORDER BY"))
        .unwrap_or_else(|| panic!("no ORDER BY in:\n{sql}"));
    lines[at..].to_vec()
}

#[test]
fn an_ordering_another_step_follows_is_written_in_its_own_stage() {
    let dir = tempfile::tempdir().unwrap();
    let sql = sql(dir.path(), "r(*) |> #(s desc) |> (id)");
    let after = from_order_by(&sql);
    // The ORDER BY closes a derived table, and the statement's own select
    // orders nothing.
    assert!(after[1].trim_start().starts_with(") AS"), "{sql}");
    assert_eq!(sql.matches("ORDER BY").count(), 1, "{sql}");
}

#[test]
fn a_later_bound_stays_at_its_own_stage() {
    let dir = tempfile::tempdir().unwrap();
    let sql = sql(dir.path(), "r(*) |> #(s desc) |> (id), #<2");
    let after = from_order_by(&sql);
    assert_eq!(sql.matches("ORDER BY").count(), 1, "{sql}");
    // The bound's stage is written after the ordered stage closes, with no
    // ordering of its own: the inner ordering is never moved to it.
    let limit = after.iter().position(|l| l.trim_start().starts_with("LIMIT")).expect("a LIMIT");
    assert!(after[1..limit].iter().any(|l| l.trim_start().starts_with(") AS")), "{sql}");
}

#[test]
fn an_ordered_set_arm_is_written_inside_its_arm() {
    let dir = tempfile::tempdir().unwrap();
    let sql = sql(dir.path(), "r(*) |> #(s desc) |> (id) ; _(id @ 9)");
    let after = from_order_by(&sql);
    assert!(after[1].trim_start().starts_with(") AS"), "{sql}");
    assert!(!sql.trim_end().lines().last().unwrap_or_default().trim_start().starts_with("ORDER BY"), "{sql}");
}

#[test]
fn the_presented_ordering_is_the_statements_own() {
    let dir = tempfile::tempdir().unwrap();
    let sql = sql(dir.path(), "r(*) |> #(s desc)");
    let last = sql.trim_end().lines().last().unwrap_or_default();
    assert!(last.trim_start().starts_with("ORDER BY"), "{sql}");
    assert_eq!(sql.matches("ORDER BY").count(), 1, "{sql}");
}

/// A recursive member's ordered stage is legal on every target, and keeps no
/// ordering there: no target spells one on a recursive member. A rendering
/// is the connection's, so SQLite is read over a SQLite file and DuckDB over
/// the suite's DuckDB fixture when its adapter is beside `dql` or pinned by
/// `DQL_FATBOY_DIR` (else that half is reported skipped); no connection
/// speaks MySQL or SQL Server here, so their spellings are not rendered.
#[test]
fn an_ordering_inside_a_recursive_member_compiles_on_every_target() {
    let duckdb = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../new_test_suite/databases/probe.duckdb");
    let adapter = std::env::var_os("DQL_FATBOY_DIR").map(|d| Path::new(&d).join("dql-fatboy-duckdb")).filter(|p| p.exists())
        .or_else(|| Some(Path::new(env!("CARGO_BIN_EXE_dql")).with_file_name("dql-fatboy-duckdb")).filter(|p| p.exists()));
    if adapter.is_none() {
        eprintln!("SKIP the DuckDB half: no dql-fatboy-duckdb beside dql or under DQL_FATBOY_DIR");
    }
    for stages in [
        "|> #(n desc)",
        "|> #(n desc) |> #(n)",
        "|> #(n desc), n > 0 |> #(n)",
        "|> #(n desc) |> (n + 0 as n) |> #(n)",
        "|> #(n desc) |> #(n) |> #(n desc)",
    ] {
        let source = format!("c(*) :- _(n @ 1)\nc(*) :- c(*) {stages} |> (n + 1 as n), n < 4\n=====\nc(*)");
        let dir = tempfile::tempdir().unwrap();
        let sql = sql_for(dir.path(), &source);
        assert!(!sql.contains("ORDER BY"), "sqlite {stages}:\n{sql}");
        assert!(!sql.contains("OFFSET"), "sqlite {stages}:\n{sql}");
        if adapter.is_some() {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("probe.duckdb");
            std::fs::copy(&duckdb, &db).unwrap();
            let compile = format!(
                "sys::execution.compile(\"sql\", \"{}\")(*) |> (representation)",
                source.replace('"', "\"\"")
            );
            let output = Command::new(env!("CARGO_BIN_EXE_dql"))
                .args(["query", "--db"])
                .arg(&db)
                .args(["-f", "json", &compile])
                .current_dir(dir.path())
                .env("DQL_STATE_DIR", dir.path().join("state"))
                .env_remove("DQL_DIALECT")
                .stdin(Stdio::null())
                .output()
                .expect("spawn dql");
            assert!(output.status.success(), "duckdb {source}: {}", String::from_utf8_lossy(&output.stderr));
            let rows: serde_json::Value = serde_json::from_slice(&output.stdout).expect("json rows");
            let sql = rows[0]["representation"].as_str().expect("the rendering").to_string();
            assert!(sql.contains("SELECT"), "duckdb {stages}:\n{sql}");
            assert!(!sql.contains("ORDER BY"), "duckdb {stages}:\n{sql}");
            assert!(!sql.contains("OFFSET"), "duckdb {stages}:\n{sql}");
        }
    }
}

/// Over a carrier, an ordering a restriction follows is still written in its
/// own stage, and the later bound ranks by nothing: the inner ordering (the
/// query's only descending term) never reaches the bound's window.
#[test]
fn a_dependent_later_bound_never_ranks_by_an_inner_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let sql = sql_for(
        dir.path(),
        &format!("{R}h(x)(*) :- r(*), s > $.x |> #(s desc), id > 0, #<1\n=====\n_(x @ 0; 15), h(x)(*)"),
    );
    let lines: Vec<&str> = sql.lines().collect();
    assert!(!lines.iter().any(|l| l.contains("OVER (") && l.contains("DESC")), "{sql}");
    let at = lines
        .iter()
        .position(|l| l.trim_start().starts_with("ORDER BY") && l.contains("DESC"))
        .unwrap_or_else(|| panic!("the ordering is not written in a stage:\n{sql}"));
    assert!(lines[at + 1].trim_start().starts_with(") AS"), "{sql}");
}
