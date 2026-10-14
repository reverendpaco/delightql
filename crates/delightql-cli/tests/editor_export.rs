// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `dql editor export` against the real binary: it writes only into a
//! directory the user names, and over an earlier export only with
//! `--force` (a test has no terminal to answer the question on).

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn dql_exe() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dql"))
}

fn export(cwd: &Path, home: &Path, args: &[&str]) -> Output {
    Command::new(dql_exe())
        .current_dir(cwd)
        .env("HOME", home)
        .args(["editor", "export"])
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

const EXPORTED: [&str; 3] = [
    "grammar/grammar.js",
    "queries/delightql/highlights.scm",
    "parser/delightql.so",
];

#[test]
fn without_dir_it_refuses_and_writes_nothing() {
    let (cwd, home) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let out = export(cwd.path(), home.path(), &[]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("--dir"));
    assert!(
        entries(cwd.path()).is_empty(),
        "wrote {:?}",
        entries(cwd.path())
    );
}

#[test]
fn the_old_name_is_gone() {
    let temp = tempfile::tempdir().unwrap();
    let out = Command::new(dql_exe())
        .args(["editor", "export-artifacts", "--dir"])
        .arg(temp.path().join("x"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(entries(temp.path()).is_empty());
}

#[test]
fn a_fresh_directory_is_created_and_shown_as_a_tree() {
    let home = tempfile::tempdir().unwrap();
    let out = export(home.path(), home.path(), &["--dir", "a/b"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for file in EXPORTED {
        assert!(
            home.path().join("a/b").join(file).is_file(),
            "{file} missing"
        );
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines[..5],
        ["a/b/", "    grammar/", "    parser/", "    queries/", ""]
    );
    assert_eq!(lines.len(), 6, "{stdout}");
    assert!(
        lines[5].starts_with("written (parser for ") && lines[5].contains("tree-sitter ABI "),
        "{stdout}"
    );
}

#[test]
fn a_directory_under_home_is_shown_with_a_tilde() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("tmp");
    let out = export(home.path(), home.path(), &["--dir", dir.to_str().unwrap()]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).lines().next(),
        Some("~/tmp/")
    );
}

#[test]
fn an_earlier_export_with_no_terminal_is_refused_and_left_alone() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("tmp");
    std::fs::create_dir_all(dir.join("parser")).unwrap();
    std::fs::create_dir_all(dir.join("queries")).unwrap();
    let out = export(home.path(), home.path(), &["--dir", dir.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(
            "~/tmp/ already holds parser/, queries/; nothing written (--force overwrites)"
        ),
        "{stderr}"
    );
    assert!(out.stdout.is_empty());
    assert_eq!(entries(&dir), ["parser", "queries"]);
    assert!(entries(&dir.join("parser")).is_empty());
    assert!(entries(&dir.join("queries")).is_empty());
}

#[test]
fn force_overwrites_file_by_file() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("tmp");
    let queries = dir.join("queries/delightql");
    std::fs::create_dir_all(&queries).unwrap();
    std::fs::write(queries.join("highlights.scm"), "stale").unwrap();
    std::fs::write(queries.join("old.scm"), "kept").unwrap();
    let out = export(
        home.path(),
        home.path(),
        &["--dir", dir.to_str().unwrap(), "--force"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for file in EXPORTED {
        assert!(dir.join(file).is_file(), "{file} missing");
    }
    assert_ne!(
        std::fs::read_to_string(queries.join("highlights.scm")).unwrap(),
        "stale"
    );
    assert_eq!(
        std::fs::read_to_string(queries.join("old.scm")).unwrap(),
        "kept"
    );
}
