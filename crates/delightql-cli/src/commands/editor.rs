// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `dql editor export` — write the embedded editor-support bundle into the
//! directory the user names, serving its two consumers with one layout:
//!
//! ```text
//! <dir>/parser/delightql.so        editor runtimepath: the compiled parser
//! <dir>/queries/delightql/*.scm    editor runtimepath: highlight queries
//! <dir>/grammar/…                  rebuildable tree-sitter project
//! ```
//!
//! Point an editor's runtimepath at `<dir>` and it finds parser and
//! queries by convention; `cd <dir>/grammar` is a complete tree-sitter
//! project for rebuilding on another platform. The embedded parser only
//! fits the platform this binary was built for — the closing line names
//! that target and ABI so a mismatch is visible before dlopen.
//!
//! A directory already holding any of the three folders is written only on
//! the user's yes or `--force`. The question comes before any write; with
//! no terminal to ask on, the export refuses.

use anyhow::Result;
use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use crate::util::asking::{consents, shown_dir};

const NAMESPACE: &str = "cli::editor";

/// The top-level folders an export writes, in the order the tree lists them.
const FOLDERS: [&str; 3] = ["grammar", "parser", "queries"];

/// The bundle stores basenames (the bundler collects a flat directory);
/// re-check at the write seam so a noncompliant image cannot steer a
/// path outside the export directory.
fn plain_basename(name: &str) -> Result<&str> {
    anyhow::ensure!(
        !name.is_empty() && !name.contains(['/', '\\']) && name != "." && name != "..",
        "bundle entry '{name}' is not a plain file name"
    );
    Ok(name)
}

/// Whether the export may write over the folders `present` names. `answer`
/// is the line the user typed, or `None` when there was no terminal to ask
/// on.
fn overwrite_consent(shown: &str, present: &[&str], answer: Option<&str>) -> Result<()> {
    match answer {
        None => anyhow::bail!(
            "{shown} already holds {}; nothing written (--force overwrites)",
            folders(present)
        ),
        Some(line) if consents(line) => Ok(()),
        Some(_) => anyhow::bail!("nothing written"),
    }
}

fn folders(present: &[&str]) -> String {
    present
        .iter()
        .map(|f| format!("{f}/"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn handle_export(dir: &Path, force: bool) -> Result<()> {
    let shown = shown_dir(dir);

    let present: Vec<&str> = FOLDERS
        .into_iter()
        .filter(|f| dir.join(f).exists())
        .collect();
    if !present.is_empty() && !force {
        let stdin = std::io::stdin();
        let answer = if stdin.is_terminal() {
            eprint!(
                "{shown} already holds {}. Overwrite their files? [y/N] ",
                folders(&present)
            );
            std::io::stderr().flush()?;
            let mut line = String::new();
            stdin.lock().read_line(&mut line)?;
            Some(line)
        } else {
            None
        };
        overwrite_consent(&shown, &present, answer.as_deref())?;
    }

    let mut handle = crate::connection::open_handle(crate::connection::SessionProfile::client())?;
    let mut session = handle.session().map_err(|e| anyhow::anyhow!("{}", e))?;
    // A higher-order directive writes both groups: `(arguments)(receipt
    // access)`. A lone group is receipt access by position, so dropping the
    // `(*)` binds zero arguments and the demand refuses on arity. Receipt
    // rows are discarded.
    crate::exec_ng::fetch_all(
        &mut *session,
        &format!("mount!(\"delightql-bytes://editor\", \"{NAMESPACE}\")(*)"),
    )?;
    crate::embedded_db::verify_bundle_schema_version(&mut *session, NAMESPACE)?;

    let grammar_dir = dir.join("grammar");
    let queries_dir = dir.join("queries").join("delightql");
    let parser_dir = dir.join("parser");

    // Everything is read before anything is written, so a bundle that
    // fails to read leaves the directory as it was.
    let mut files: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    let sources = crate::exec_ng::fetch_all(
        &mut *session,
        &format!("{NAMESPACE}.grammar_source(*) |> (path, content) |> #(path)"),
    )?;
    for row in &sources.rows {
        files.push((
            grammar_dir.join(plain_basename(&row[0])?),
            row[1].as_bytes().to_vec(),
        ));
    }

    let queries = crate::exec_ng::fetch_all(
        &mut *session,
        &format!("{NAMESPACE}.editor_query(*) |> (name, content) |> #(name)"),
    )?;
    for row in &queries.rows {
        files.push((
            queries_dir.join(plain_basename(&format!("{}.scm", row[0]))?),
            row[1].as_bytes().to_vec(),
        ));
    }

    let meta = crate::exec_ng::fetch_all(
        &mut *session,
        &format!("{NAMESPACE}.parser_artifact(*) |> (target, abi_version)"),
    )?;
    anyhow::ensure!(
        meta.rows.len() == 1,
        "embedded bundle holds {} parser artifacts, expected exactly one",
        meta.rows.len()
    );
    // The blob rides the raw protocol channel — a display rendering is
    // not byte-faithful.
    let (_cols, blob_rows) = crate::exec_ng::fetch_all_raw(
        &mut *session,
        &format!("{NAMESPACE}.parser_artifact(*) |> (content)"),
    )?;
    let so_bytes = blob_rows
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
        .ok_or_else(|| anyhow::anyhow!("parser artifact content is absent"))?;
    files.push((parser_dir.join("delightql.so"), so_bytes.to_vec()));

    for d in [&grammar_dir, &queries_dir, &parser_dir] {
        std::fs::create_dir_all(d)?;
    }
    for (path, bytes) in &files {
        std::fs::write(path, bytes)?;
    }

    println!("{shown}");
    for folder in FOLDERS {
        println!("    {folder}/");
    }
    println!();
    println!(
        "written (parser for {}, tree-sitter ABI {})",
        meta.rows[0][0], meta.rows[0][1]
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_yes_overwrites_and_any_other_answer_writes_nothing() {
        let present = ["grammar", "parser"];
        assert!(overwrite_consent("~/tmp/", &present, Some("yes\n")).is_ok());
        for no in ["n\n", "\n", ""] {
            let refused = overwrite_consent("~/tmp/", &present, Some(no)).unwrap_err();
            assert_eq!(refused.to_string(), "nothing written", "{no:?}");
        }
    }

    #[test]
    fn with_no_terminal_the_refusal_names_the_folders_and_force() {
        let refused = overwrite_consent("~/tmp/", &["parser", "queries"], None).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "~/tmp/ already holds parser/, queries/; nothing written (--force overwrites)"
        );
    }
}
