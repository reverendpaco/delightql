// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! First contact: what a new user reads in the shipped help, done exactly
//! as the help prints it.
//!
//! Every check reads the emitted surface — `dql --help`, `dql man`,
//! `dql explain`, `dql book`, the `std::help` relation — from the binary, and
//! runs what it shows without editing it: no annotation is stripped and no
//! setup is supplied that the page does not supply itself.
//!
//! What "prints what it shows" compares: a heading and a bag of rows, each a
//! list of whitespace-separated cells, so an order the page shows is not
//! checked; a command the page shows no output for is held to its exit
//! status; stderr is read only for a refusal the page shows.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn dql_bin() -> &'static str {
    env!("CARGO_BIN_EXE_dql")
}

/// A command over a fresh state directory and none of the presentation or
/// dialect settings a caller's shell may carry.
fn command(program: &str, dir: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(dir)
        .env("NO_COLOR", "1")
        .env("DQL_STATE_DIR", dir.join(".dql-state"))
        .env_remove("DQL_FORMAT")
        .env_remove("DQL_DIALECT")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn dql(dir: &Path, args: &[&str]) -> Output {
    command(dql_bin(), dir)
        .args(args)
        .output()
        .expect("run dql")
}

/// A shell command line as printed, with this `dql` first on `PATH`.
fn sh(dir: &Path, line: &str) -> Output {
    let bin = Path::new(dql_bin()).parent().unwrap();
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    command("sh", dir)
        .args(["-c", line])
        .env("PATH", path)
        .output()
        .expect("run sh")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The emitted plain text of a man page (stdout is a pipe, so `dql man`
/// prints the embedded plain rendering).
fn man(page: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let out = dql(dir.path(), &["man", page]);
    assert!(
        out.status.success(),
        "dql man {page}: {}",
        text(&out.stderr)
    );
    text(&out.stdout)
}

/// One example block of a rendered page: the section it sits in, the prose
/// just before it, and its lines. The plain rendering indents an example
/// five spaces, prose three, subsection headings two and sections none.
struct Block {
    section: String,
    prose: String,
    lines: Vec<String>,
}

fn blocks(page: &str) -> Vec<Block> {
    let mut found = Vec::new();
    let mut section = String::new();
    let mut prose = String::new();
    let mut current: Option<Vec<String>> = None;
    for line in page.lines() {
        if let Some(code) = line.strip_prefix("     ") {
            current.get_or_insert_with(Vec::new).push(code.to_string());
            continue;
        }
        if let Some(lines) = current.take() {
            found.push(Block {
                section: section.clone(),
                prose: std::mem::take(&mut prose),
                lines,
            });
        }
        if !line.is_empty() && !line.starts_with(' ') {
            section = line.to_string();
            prose.clear();
        } else if !line.trim().is_empty() {
            prose.push(' ');
            prose.push_str(line.trim());
        }
    }
    if let Some(lines) = current {
        found.push(Block {
            section,
            prose,
            lines,
        });
    }
    found
}

/// Rows as printed: a heading and then the rows as a bag, every cell a
/// whitespace-separated word. The pages print no cell holding a space.
fn rows<'a>(lines: impl Iterator<Item = &'a str>) -> (Vec<String>, Vec<Vec<String>>) {
    let mut all: Vec<Vec<String>> = lines
        .map(|line| line.split_whitespace().map(String::from).collect())
        .collect();
    if all.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let heading = all.remove(0);
    all.sort();
    (heading, all)
}

/// The examples page's own contract: under QUERIES, each block is one whole
/// query, pasted as printed, and its standalone `//` lines are what it
/// prints. A `#` annotation, a missing table, or a limit that cuts nothing
/// shows up here as a refusal or a mismatch.
#[test]
fn every_query_on_the_examples_page_prints_what_the_page_shows() {
    let page = man("examples");
    let queries: Vec<Block> = blocks(&page)
        .into_iter()
        .filter(|block| block.section == "QUERIES")
        .collect();
    assert!(
        queries.len() >= 20,
        "the QUERIES blocks were not found:\n{page}"
    );
    let dir = tempfile::tempdir().unwrap();
    for block in queries {
        let source = block.lines.join("\n");
        let shown: Vec<&str> = block
            .lines
            .iter()
            .filter_map(|line| line.strip_prefix("// "))
            .collect();
        assert!(
            !shown.is_empty(),
            "the block shows what it prints:\n{source}"
        );
        let out = dql(dir.path(), &["query", &source]);
        assert!(
            out.status.success(),
            "pasted as printed, it runs:\n{source}\n{}",
            text(&out.stderr)
        );
        let printed = text(&out.stdout);
        assert_eq!(
            rows(printed.lines()),
            rows(shown.into_iter()),
            "it prints what the page shows:\n{source}\nprinted:\n{printed}"
        );
    }
}

/// The name a "Given NAME:" paragraph gives the file block after it.
fn given_file(prose: &str) -> Option<String> {
    let after = &prose[prose.rfind("Given ")? + "Given ".len()..];
    prose.trim_end().ends_with(':').then(|| {
        after
            .split_whitespace()
            .next()
            .unwrap()
            .trim_end_matches(':')
            .to_string()
    })
}

/// A transcript: each `$` command (continuing while its single quotes are
/// open) and the lines it prints.
fn transcript(lines: &[String]) -> Vec<(String, Vec<String>)> {
    let mut commands: Vec<(String, Vec<String>)> = Vec::new();
    let mut open = false;
    for line in lines {
        if open {
            let (command, _) = commands.last_mut().unwrap();
            command.push('\n');
            command.push_str(line);
        } else if let Some(command) = line.strip_prefix("$ ") {
            commands.push((command.to_string(), Vec::new()));
        } else {
            let (_, shown) = commands.last_mut().expect("a transcript starts with $");
            shown.push(line.clone());
            continue;
        }
        open = commands.last().unwrap().0.matches('\'').count() % 2 == 1;
    }
    commands
}

/// Outside QUERIES the page is one scratch directory: a block is either a
/// file named by the paragraph before it, or a shell transcript whose
/// commands run in order, each printing what follows it. A shown error
/// record is a refusal and is what stderr carries.
#[test]
fn every_command_on_the_examples_page_runs_as_printed() {
    let page = man("examples");
    let dir = tempfile::tempdir().unwrap();
    let mut ran = 0;
    let gotchas = page
        .find("\nFIVE GOTCHAS\n")
        .expect("the gotchas close the examples");
    for block in blocks(&page[..gotchas]) {
        if block.section == "QUERIES" {
            continue;
        }
        if !block.lines[0].starts_with("$ ") {
            let name = given_file(&block.prose).unwrap_or_else(|| {
                panic!(
                    "a block outside QUERIES is a transcript or a named file:\n{}",
                    block.lines.join("\n")
                )
            });
            std::fs::write(dir.path().join(name), block.lines.join("\n") + "\n").unwrap();
            continue;
        }
        for (line, shown) in transcript(&block.lines) {
            let out = sh(dir.path(), &line);
            let refusal = shown
                .first()
                .is_some_and(|first| first.starts_with("[delightql-error://"));
            let (stream, other) = if refusal {
                (text(&out.stderr), text(&out.stdout))
            } else {
                (text(&out.stdout), text(&out.stderr))
            };
            assert_eq!(
                out.status.success(),
                !refusal,
                "$ {line}\nstdout/stderr:\n{stream}\n{other}"
            );
            if !shown.is_empty() {
                let stream = stream.trim_start_matches('\x1e');
                assert_eq!(
                    rows(stream.lines()),
                    rows(shown.iter().map(String::as_str)),
                    "$ {line}\nprinted:\n{stream}"
                );
            }
            ran += 1;
        }
    }
    assert!(ran >= 15, "the transcripts were not found:\n{page}");
}

/// `dql --help` points at how to find tables, columns, errors and the
/// manual, and each of those commands works as printed.
#[test]
fn the_top_level_help_shows_working_ways_to_find_your_way() {
    let dir = tempfile::tempdir().unwrap();
    let help = dql(dir.path(), &["--help"]);
    assert!(help.status.success());
    let help = text(&help.stdout);
    // The record separator is invisible, so its default is described, not
    // printed as an empty-looking value.
    assert!(!help.contains("[default: ]"), "{help}");
    assert!(help.contains("0x1E"), "{help}");

    let made = dql(
        dir.path(),
        &[
            "query",
            "--db",
            "app.db",
            "--create-db",
            "_(user_id, name, age @ 1, \"ada\", 36) |> table!(users(*))(*)",
        ],
    );
    assert!(made.status.success(), "{}", text(&made.stderr));

    let section = &help[help
        .find("FINDING YOUR WAY:")
        .expect("the help has its pointers")..];
    let lines: Vec<&str> = section
        .lines()
        .skip(1)
        .take_while(|line| !line.trim().is_empty())
        .collect();
    let expect = [
        ("'ls(*), namespace = \"main\"'", "users"),
        ("'users(^)'", "user_id"),
        ("dql explain semantic/arity", "semantic/arity"),
        ("dql man examples", "DQL-EXAMPLES(1)"),
    ];
    assert_eq!(
        lines.len(),
        expect.len(),
        "every pointer is checked: {lines:?}"
    );
    for (needle, answer) in expect {
        let line = lines
            .iter()
            .find(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("{needle} is among the pointers: {lines:?}"));
        let out = sh(dir.path(), line);
        assert!(out.status.success(), "{line}: {}", text(&out.stderr));
        assert!(
            text(&out.stdout).contains(answer),
            "{line}: {}",
            text(&out.stdout)
        );
    }

    // The framing byte itself is unchanged.
    let refused = dql(dir.path(), &["query", "--db", "app.db", "nosuch(*)"]);
    assert!(!refused.status.success());
    assert_eq!(refused.stderr.first(), Some(&0x1e));
}

/// `dql man dql` names every page the binary ships, and each opens.
#[test]
fn dql_1_lists_every_page_of_the_manual() {
    let dir = tempfile::tempdir().unwrap();
    // The binary's own inventory: a missing page is refused with the list.
    let missing = dql(dir.path(), &["man", "no-such-page"]);
    assert!(!missing.status.success());
    let listing = text(&missing.stderr);
    let available = listing
        .lines()
        .find_map(|line| line.strip_prefix("available: "))
        .unwrap_or_else(|| panic!("the refusal lists the pages: {listing}"));
    let shipped: BTreeSet<String> = available
        .split(", ")
        .map(|page| page.trim().trim_end_matches("(1)").to_string())
        .collect();
    assert!(shipped.len() >= 8, "the refusal lists the pages: {listing}");

    let page = man("dql");
    let see_also = &page[page.find("\nSEE ALSO\n").expect("dql(1) has SEE ALSO")..];
    for name in shipped.iter().filter(|name| *name != "dql") {
        assert!(
            see_also.contains(&format!("{name}(1)")),
            "dql(1) SEE ALSO names {name}:\n{see_also}"
        );
        let shown = man(name.trim_start_matches("dql-"));
        assert!(
            shown.contains(&format!("{}(1)", name.to_uppercase())),
            "{name}"
        );
    }
}

/// The operator cheat sheet names the sigils the language reads: the
/// meta-ize row is `^`, and that sigil meta-izes.
#[test]
fn std_help_names_the_meta_ize_sigil_the_language_reads() {
    let dir = tempfile::tempdir().unwrap();
    let row = dql(
        dir.path(),
        &[
            "query",
            "-f",
            "tsv",
            "std::help.operators(*), name = \"meta-ize\" |> (sigil)",
        ],
    );
    assert!(row.status.success(), "{}", text(&row.stderr));
    assert_eq!(text(&row.stdout), "sigil\n^\n");

    let used = dql(dir.path(), &["query", "_(a @ 1) : t\n=====\nt(^)"]);
    assert!(used.status.success(), "{}", text(&used.stderr));
    assert!(text(&used.stdout).contains("column_name"));
}

/// `explain parse/general` describes what its records carry — a position
/// and the text near it when the grammar rejected the text, otherwise the
/// refused construct by name — and promises no caret it lacks.
#[test]
fn the_parse_explanation_promises_what_a_parse_error_carries() {
    let dir = tempfile::tempdir().unwrap();
    let explained = text(&dql(dir.path(), &["explain", "parse/general"]).stdout);
    assert!(!explained.to_lowercase().contains("caret"), "{explained}");
    assert!(explained.contains("line:column"), "{explained}");
    assert!(explained.contains("construct"), "{explained}");

    let refused = dql(dir.path(), &["query", "_(x @ 1) |> ("]);
    assert!(!refused.status.success());
    let record = text(&refused.stderr);
    assert!(
        record.contains("[delightql-error://parse/general]"),
        "{record}"
    );
    let at = record.find(" at line ").expect("a line:column position");
    let position = record[at + " at line ".len()..]
        .split(':')
        .take(2)
        .collect::<Vec<_>>();
    assert!(
        position.iter().all(|n| n.parse::<u32>().is_ok()),
        "{record}"
    );
    assert!(record.contains("near '"), "{record}");

    // A refusal that is not the grammar's names the construct instead.
    let refused = dql(dir.path(), &["query", "?_(a @ 1), ?_(b @ 2)"]);
    assert!(!refused.status.success());
    let record = text(&refused.stderr);
    assert!(
        record.contains("[delightql-error://parse/general]"),
        "{record}"
    );
    assert!(record.contains("FULL OUTER JOIN"), "{record}");
}

/// The reference keeps the promises its first pages make: every link and
/// named appendix reaches a heading it carries, a README it promises
/// answers, the consult directives' sections have text, and every namespace
/// it lists answers its catalog call.
#[test]
fn the_reference_keeps_its_first_contact_promises() {
    let dir = tempfile::tempdir().unwrap();
    let out = dql(dir.path(), &["book", "reference"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let book = text(&out.stdout);

    let (anchors, titles, prose) = outline(&book);
    for anchor in linked_anchors(&prose) {
        assert!(
            anchors.contains(anchor),
            "no heading answers the link #{anchor}"
        );
    }
    for title in implicit_references(&prose) {
        assert!(
            titles.contains(title),
            "no heading answers the reference [{title}]"
        );
    }
    for (pointer, appendix) in [
        ("example database appendix", "Appendix: Example Database"),
        ("Danger URI Taxonomy", "Appendix: Danger URI Taxonomy"),
    ] {
        if prose.contains(pointer) {
            assert!(
                titles.contains(appendix),
                "the reference names {appendix:?}"
            );
        }
    }
    if prose.contains("guaranteed to have a `README(*)`") {
        let readme = dql(dir.path(), &["query", "std::prelude.README(*)"]);
        assert!(readme.status.success(), "the promised README answers");
    }

    // Headings arrive at the depth the spine nests them.
    for heading in ["consult!", "reconsult!", "unconsult!", "consult_tree!"] {
        let marker = format!(" {heading} {{.dqlh}}\n");
        let at = book
            .match_indices(&marker)
            .map(|(at, _)| at)
            .find(|&at| book[..at].ends_with(|c| c == '#'))
            .unwrap_or_else(|| panic!("{heading} has a section"));
        let body = book[at + marker.len()..].split("\n#").next().unwrap();
        assert!(!body.trim().is_empty(), "{heading}'s section has text");
    }

    // Every namespace the built-in list names answers its catalog call.
    let list = &book[book
        .find("provides the following namespaces:")
        .expect("the list")..];
    let names: Vec<&str> = list
        .lines()
        .skip(1)
        .skip_while(|line| line.trim().is_empty())
        .take_while(|line| line.starts_with(" - ") || line.starts_with("   "))
        .flat_map(|line| line.split('`').skip(1).step_by(2))
        .filter(|name| ["main", "home"].contains(name) || name.starts_with("std"))
        .collect();
    assert!(names.len() >= 10, "{names:?}");
    for name in names {
        let out = dql(dir.path(), &["query", &format!("{name}::(*)")]);
        assert!(out.status.success(), "{name}::(*): {}", text(&out.stderr));
    }
}

/// The reference's headings outside code — pandoc's identifier for each
/// title (or its explicit `{#id}`) and the titles themselves — and the prose
/// around them with fenced code and inline code spans removed.
fn outline(book: &str) -> (BTreeSet<String>, BTreeSet<&str>, String) {
    let mut anchors = BTreeSet::new();
    let mut titles = BTreeSet::new();
    let mut prose = String::new();
    let mut fenced = false;
    for line in book.lines() {
        if line.starts_with("```") || line.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if fenced {
            continue;
        }
        let hashes = line.len() - line.trim_start_matches('#').len();
        if hashes > 0 && line[hashes..].starts_with(' ') {
            let (title, attributes) = match line[hashes..].rfind(" {") {
                Some(at) if line.ends_with('}') => (
                    line[hashes..hashes + at].trim(),
                    &line[hashes + at + 2..line.len() - 1],
                ),
                _ => (line[hashes..].trim(), ""),
            };
            titles.insert(title);
            if let Some(id) = attributes
                .split_whitespace()
                .find_map(|a| a.strip_prefix('#'))
            {
                anchors.insert(id.to_string());
            }
            anchors.insert(pandoc_identifier(title));
            continue;
        }
        let mut code = false;
        for c in line.chars() {
            if c == '`' {
                code = !code;
            } else if !code {
                prose.push(c);
            }
        }
        prose.push('\n');
    }
    (anchors, titles, prose)
}

/// Pandoc's automatic identifier: lowercase; only alphanumerics, `_`, `-`
/// and `.` kept; whitespace runs become `-`; leading non-letters dropped.
fn pandoc_identifier(title: &str) -> String {
    let kept: String = title
        .to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric() || "_-. ".contains(*c) || c.is_whitespace())
        .collect();
    let joined = kept.split_whitespace().collect::<Vec<_>>().join("-");
    joined
        .trim_start_matches(|c: char| !c.is_alphabetic())
        .to_string()
}

/// The targets of `[text](#anchor)` links.
fn linked_anchors(prose: &str) -> Vec<&str> {
    prose
        .split("](#")
        .skip(1)
        .filter_map(|rest| rest.split(')').next())
        .collect()
}

/// Implicit header references, `[Heading Title]` standing alone: a capital,
/// then letters, spaces and parentheses, not part of another bracket form.
fn implicit_references(prose: &str) -> Vec<&str> {
    let mut found = Vec::new();
    for (at, _) in prose.match_indices('[') {
        let before = prose[..at].chars().next_back();
        if before.is_some_and(|c| c.is_alphanumeric() || "]!^".contains(c)) {
            continue;
        }
        let Some(len) = prose[at + 1..].find(']') else {
            continue;
        };
        let inner = &prose[at + 1..at + 1 + len];
        let after = prose[at + 2 + len..].chars().next();
        let shaped = inner.starts_with(|c: char| c.is_ascii_uppercase())
            && inner
                .chars()
                .all(|c| c.is_ascii_alphabetic() || " ()".contains(c));
        if shaped && !after.is_some_and(|c| "([{:".contains(c)) {
            found.push(inner);
        }
    }
    found
}
