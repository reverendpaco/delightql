// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! L1: seeded sequences of dot commands and submissions, driven in process
//! through the REPL's own dispatch (`handle_dot_command`, `process_query`,
//! and the prompt's recovery boundary between inputs) over a fresh copy of
//! the corpus `core` fixture, with the real `dql` binary as the parser
//! worker. Every registry spelling is generated, with valid and invalid
//! arguments, and submissions in all three input modes: texts from the
//! corpus sample and the parser lane's seeds, their mutations, and junk.
//!
//! After every step, against a configuration model this test keeps itself:
//! no panic escaped; the ledger grew by exactly the inputs given, each row
//! closed with an outcome its dispatch allows; the option rows and the
//! typed configuration both equal the model (so a preflight never moved the
//! helper breaker); the session is healthy and the boundary presents a
//! prompt; no panic incident was recorded; the worker generation grows only
//! with refusals. Every tenth step `repl::*` must answer through the handle
//! and agree with the ledger.
//!
//! The terminal loop's own part — the line editor and the multiline
//! accumulator — is not reached here; the replay lanes drive it. `.bug`
//! writes beside the process's session files and is not generated.
//!
//! The sequence is written, step by step, as a replay script under the
//! target's temporary directory before the step runs, so a failure (or a
//! hang) leaves the inputs that caused it. `DQL_L1_SEED`, `DQL_L1_STEPS` and
//! `DQL_L1_SEQUENCES` drive the ignored long form. `DQL_L1_PLANT` breaks this
//! test's own expectation on purpose — `model` (`.multiline on|off` does
//! not move the model) or `ledger` (a one-off's nested row is not
//! expected) — to show the checks recognize a divergence.

#![cfg(feature = "repl")]

mod repl_lanes;

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use clap::ValueEnum;
use delightql_cli::args::Stage;
use delightql_cli::exec_ng::run_dql_query;
use delightql_cli::output_format::OutputFormat;
use delightql_cli::repl::commands::{
    dot_command_spellings, handle_dot_command, process_query, prompt_recovery_boundary,
    CommandResult,
};
use delightql_cli::repl::config::ReplParserOperation;
use delightql_core::api::SessionHealthReport;
use repl_lanes::{fresh_state, snapshot, texts, Rng};

#[derive(Clone, Copy, PartialEq, Debug)]
enum InputKind {
    Dql,
    Ddl,
}

impl InputKind {
    fn ledger(self) -> &'static str {
        match self {
            InputKind::Dql => "dql",
            InputKind::Ddl => "ddl",
        }
    }
    fn option(self) -> &'static str {
        match self {
            InputKind::Dql => "query",
            InputKind::Ddl => "ddl",
        }
    }
}

/// The configuration as the typed inputs set it, kept by this test alone.
#[derive(Clone, Debug, PartialEq)]
struct Model {
    format: String,
    stage: String,
    mode: InputKind,
    multiline: bool,
    helpers: bool,
}

impl Model {
    fn rows(&self) -> Vec<(&'static str, String)> {
        vec![
            ("output_format", self.format.clone()),
            ("target_stage", self.stage.clone()),
            ("input_mode", self.mode.option().to_string()),
            ("multiline", self.multiline.to_string()),
            ("headers", "true".to_string()),
            ("meta_output", "true".to_string()),
            ("editor_parser_helpers", self.helpers.to_string()),
        ]
    }
}

#[derive(Clone, Debug)]
enum Step {
    Dot(String),
    Submit(InputKind, String),
}

/// What one step must add to the ledger: `(kind, input)` rows in order.
struct Expected {
    rows: Vec<(&'static str, String)>,
    /// A dot command's row is `refused` for an unknown spelling.
    known: bool,
    exit: bool,
}

struct Corpus {
    queries: Vec<String>,
    parser: Vec<String>,
}

const JUNK: &[&str] = &[
    "",
    "   ",
    "((",
    "|>",
    "users(*",
    "select",
    "~~",
    "\u{2202}> ((",
    "日本語",
    "\"",
    ":-",
];

fn mutate(rng: &mut Rng, text: &str) -> String {
    let bounds: Vec<usize> = text
        .char_indices()
        .map(|(i, _)| i)
        .chain([text.len()])
        .collect();
    let at = *rng.pick(&bounds);
    match rng.below(4) {
        0 => text[..at].to_string(),
        1 => {
            let next = bounds.iter().copied().find(|&b| b > at).unwrap_or(at);
            format!("{}{}", &text[..at], &text[next..])
        }
        2 => format!(
            "{}{}{}",
            &text[..at],
            rng.pick(&["(", ")", "|>", ",", "*", "~", ":", "@", "\"", "`", "\n"]),
            &text[at..]
        ),
        _ => format!("{}{}", &text[..at], &text[..at]),
    }
}

fn generate_step(rng: &mut Rng, model: &Model, corpus: &Corpus, n: usize) -> Step {
    if rng.chance(45) {
        let spellings: Vec<&str> = dot_command_spellings()
            .filter(|s| !matches!(*s, ".exit" | ".quit" | ".bug"))
            .collect();
        let head = if rng.chance(8) {
            ".nosuch"
        } else {
            *rng.pick(&spellings)
        };
        let stages: Vec<String> = Stage::value_variants()
            .iter()
            .filter_map(|s| s.to_possible_value())
            .map(|v| v.get_name().to_string())
            .collect();
        let arg: Option<String> = match head {
            ".format" => match rng.below(4) {
                0 => None,
                1 => Some("nosuch".into()),
                _ => Some(rng.pick(OutputFormat::all_formats()).to_string()),
            },
            ".to" => match rng.below(5) {
                0 => None,
                1 => Some("HASH".into()),
                // Hash and results most: they keep a step's output small.
                2 => Some("hash".into()),
                3 => Some("results".into()),
                _ => Some(rng.pick(&stages).clone()),
            },
            ".multiline" => rng
                .pick(&[None, Some("on"), Some("off"), Some("sideways")])
                .map(str::to_string),
            ".repl" => rng
                .pick(&[
                    Some("helpers"),
                    Some("helpers status"),
                    Some("helpers on"),
                    Some("helpers off"),
                    Some("bogus"),
                    None,
                ])
                .map(str::to_string),
            ".dql" | ".ddl" if rng.chance(30) => {
                let mode = match head {
                    ".ddl" => InputKind::Ddl,
                    _ => InputKind::Dql,
                };
                let text = submission(rng, mode, corpus, n);
                let text = text.trim();
                (!text.is_empty() && !text.contains('\n')).then(|| text.to_string())
            }
            _ => None,
        };
        let spaced = if rng.chance(10) { "  " } else { "" };
        return Step::Dot(match arg {
            Some(arg) => format!("{spaced}{head} {arg}"),
            None => format!("{spaced}{head}"),
        });
    }
    Step::Submit(model.mode, submission(rng, model.mode, corpus, n))
}

fn submission(rng: &mut Rng, mode: InputKind, corpus: &Corpus, n: usize) -> String {
    let base = match mode {
        InputKind::Dql => match rng.below(10) {
            0..=5 => rng.pick(&corpus.queries).clone(),
            6..=7 => rng.pick(&corpus.parser).clone(),
            _ => rng.pick(JUNK).to_string(),
        },
        InputKind::Ddl => match rng.below(4) {
            0 => format!("l1_{n}(*) :- users(*)"),
            1 => format!("l1_{n}(x) :- users(x, _, _, _)"),
            2 => rng.pick(&corpus.parser).clone(),
            _ => rng.pick(JUNK).to_string(),
        },
    };
    let text = if rng.chance(25) {
        mutate(rng, &base)
    } else {
        base
    };
    // The loop hands dispatch the trimmed line, and never an empty one.
    let text = text.trim().to_string();
    if text.is_empty() || text.starts_with('.') {
        "users(*)".to_string()
    } else {
        text
    }
}

fn planted() -> String {
    std::env::var("DQL_L1_PLANT").unwrap_or_default()
}

/// Apply a step to the model; what the ledger must gain.
fn expect(model: &mut Model, step: &Step) -> Expected {
    match step {
        Step::Submit(kind, text) => Expected {
            rows: vec![(kind.ledger(), text.clone())],
            known: true,
            exit: false,
        },
        Step::Dot(line) => {
            let cmd = line.trim();
            let parts: Vec<&str> = cmd.split_whitespace().collect();
            let known = dot_command_spellings().any(|s| s == parts[0]);
            let mut rows = vec![("dot_command", cmd.to_string())];
            let arg = parts.get(1).copied();
            match parts[0] {
                ".format" => {
                    if let Some(format) = arg.and_then(OutputFormat::from_str) {
                        model.format = format.name().to_string();
                    }
                }
                ".to" => {
                    if let Some(stage) = arg.filter(|a| Stage::from_str(a, false).is_ok()) {
                        model.stage = stage.to_string();
                    }
                }
                ".multiline" => match arg {
                    None => model.multiline = !model.multiline,
                    Some(_) if planted() == "model" => {}
                    Some("on") => model.multiline = true,
                    Some("off") => model.multiline = false,
                    Some(_) => {}
                },
                ".repl" => match parts.as_slice() {
                    [_, "helpers", "on"] => model.helpers = true,
                    [_, "helpers", "off"] => model.helpers = false,
                    _ => {}
                },
                head @ (".dql" | ".ddl") => {
                    let mode = match head {
                        ".ddl" => InputKind::Ddl,
                        _ => InputKind::Dql,
                    };
                    if parts.len() > 1 {
                        if planted() != "ledger" {
                            rows.push((mode.ledger(), cmd[head.len()..].trim().to_string()));
                        }
                    } else {
                        model.mode = mode;
                    }
                }
                _ => {}
            }
            Expected {
                rows,
                known,
                exit: matches!(parts[0], ".exit" | ".quit"),
            }
        }
    }
}

fn script_line(step: &Step) -> (String, String) {
    match step {
        Step::Dot(line) => ("dot_command".to_string(), line.trim().to_string()),
        Step::Submit(kind, text) => (kind.ledger().to_string(), text.clone()),
    }
}

/// One seeded sequence; panics with the replay script's path on the first
/// broken invariant.
fn run_sequence(seed: u64, steps: usize, corpus: &Corpus, record: &Path) {
    let (mut state, repl_db, _world) = fresh_state();

    let mut rng = Rng(seed);
    let mut model = Model {
        format: "table".into(),
        stage: "results".into(),
        mode: InputKind::Dql,
        multiline: true,
        helpers: true,
    };
    let mut script = format!("# dql replay 1\n# L1 seed {seed}: the inputs in the order given\n");
    let mut ledger_len = 0usize;
    let mut refusals = 0usize;
    let flag = AtomicBool::new(false);

    for n in 1..=steps {
        let step = if n == steps {
            Step::Dot(".exit".into())
        } else {
            generate_step(&mut rng, &model, corpus, n)
        };
        let (kind, text) = script_line(&step);
        script.push_str(&format!("\n# {n} {kind}\n{text}\n"));
        std::fs::write(record, &script).unwrap();
        let fail = |why: String| -> ! {
            panic!(
                "L1 seed {seed}, step {n} ({step:?}): {why}\n  the inputs: {}",
                record.display()
            )
        };

        // The prompt before the input: a recovery boundary that must find
        // nothing to recover.
        {
            let handle = state.dql_handle.lock().unwrap();
            if handle.session_health() != SessionHealthReport::Healthy {
                fail(format!(
                    "the session is {:?} before a prompt",
                    handle.session_health()
                ));
            }
        }
        if !matches!(
            prompt_recovery_boundary(&mut state),
            CommandResult::Continue
        ) {
            fail("the recovery boundary would close the REPL".into());
        }

        let expected = expect(&mut model, &step);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &step {
            Step::Dot(line) => {
                handle_dot_command(line, &mut state).map(|r| matches!(r, CommandResult::Exit))
            }
            Step::Submit(_, text) => process_query(text, &mut state, &flag).map(|()| false),
        }));
        let exited = match outcome {
            Err(_) => fail("a panic escaped dispatch".into()),
            Ok(Ok(exited)) => exited,
            // A failed submission is an answer; the ledger says `failed`.
            Ok(Err(_)) => false,
        };
        if exited != expected.exit {
            fail(format!("dispatch answered exit={exited}"));
        }

        // The ledger: exactly the expected rows, each closed as dispatch
        // allows.
        let history = repl_db.history_rows().expect("history");
        if history.len() != ledger_len + expected.rows.len() {
            fail(format!(
                "the ledger holds {} rows, {} expected",
                history.len(),
                ledger_len + expected.rows.len()
            ));
        }
        let added = &history[ledger_len..];
        for (row, (kind, input)) in added.iter().zip(&expected.rows) {
            if row.kind != *kind || row.input != *input {
                fail(format!(
                    "ledger row ({}, {:?}), expected ({kind}, {input:?})",
                    row.kind, row.input
                ));
            }
            if row.completed_at.is_none() || row.outcome == "started" {
                fail(format!("ledger row {:?} was never closed", row.input));
            }
        }
        match &step {
            Step::Dot(_) => {
                let dot = &added[0].outcome;
                let nested_failed = added.get(1).is_some_and(|r| r.outcome == "failed");
                let want = if !expected.known {
                    "refused"
                } else if nested_failed {
                    "failed"
                } else {
                    "succeeded"
                };
                if dot != want {
                    fail(format!("the dot command closed {dot}, expected {want}"));
                }
            }
            Step::Submit(..) => {
                let outcome = added[0].outcome.as_str();
                if !matches!(outcome, "succeeded" | "failed" | "refused") {
                    fail(format!("a submission closed {outcome}"));
                }
            }
        }
        refusals += added
            .iter()
            .filter(|r| r.outcome == "refused" && r.kind != "dot_command")
            .count();
        ledger_len = history.len();

        // The configuration's two faces against the model.
        let config = state.config();
        let typed = Model {
            format: config.output_format().name().to_string(),
            stage: config.target_stage_rendered().to_string(),
            mode: match config.input_mode().as_str() {
                "ddl" => InputKind::Ddl,
                _ => InputKind::Dql,
            },
            multiline: config.multiline(),
            helpers: config.editor_helpers_enabled(),
        };
        if typed != model {
            fail(format!(
                "the typed configuration is {typed:?}, the inputs set {model:?}"
            ));
        }
        let conn = snapshot(&repl_db);
        for (name, value) in model.rows() {
            let row: String = conn
                .query_row("SELECT value FROM option WHERE name = ?1", [name], |r| {
                    r.get(0)
                })
                .unwrap_or_else(|e| fail(format!("option row {name}: {e}")));
            if row != value {
                fail(format!(
                    "option row {name} is {row:?}, the inputs set {value:?}"
                ));
            }
        }
        for operation in ReplParserOperation::ALL {
            let row: String = conn
                .query_row(
                    "SELECT value FROM option WHERE name = ?1",
                    [operation.option_name()],
                    |r| r.get(0),
                )
                .unwrap();
            if row
                != config
                    .parser_budgets()
                    .effective(operation)
                    .as_millis()
                    .to_string()
            {
                fail(format!(
                    "option row {} moved to {row}",
                    operation.option_name()
                ));
            }
        }
        let panics: Vec<String> = conn
            .prepare(
                "SELECT road || ': ' || COALESCE(message, '') FROM incident WHERE kind = 'panic'",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        if !panics.is_empty() {
            fail(format!("panic incidents: {panics:?}"));
        }
        let generation = state.parser_worker.current_generation();
        if generation as usize > 1 + 2 * refusals {
            fail(format!(
                "worker generation {generation} after {refusals} refusals"
            ));
        }

        if n % 10 == 0 && !exited {
            let mut handle = state.dql_handle.lock().unwrap();
            let mut session = handle.session().expect("session");
            let sessions = run_dql_query("repl::context.session(*)", &mut *session)
                .unwrap_or_else(|e| fail(format!("repl::context.session: {e}")));
            if sessions.rows.len() != 1 {
                fail(format!(
                    "repl::context.session answered {} rows",
                    sessions.rows.len()
                ));
            }
            let inputs = run_dql_query("repl::history.input(*)", &mut *session)
                .unwrap_or_else(|e| fail(format!("repl::history.input: {e}")));
            if inputs.rows.len() != ledger_len {
                fail(format!(
                    "repl::history.input answered {} rows, the ledger holds {ledger_len}",
                    inputs.rows.len()
                ));
            }
        }
        if exited {
            break;
        }
    }
    let mut outcomes = std::collections::BTreeMap::new();
    for row in repl_db.history_rows().expect("history") {
        *outcomes
            .entry(format!("{} {}", row.kind, row.outcome))
            .or_insert(0usize) += 1;
    }
    eprintln!(
        "L1 seed {seed}: {ledger_len} ledger rows {outcomes:?}; worker generation {}",
        state.parser_worker.current_generation()
    );
}

fn corpus() -> Corpus {
    Corpus {
        queries: texts("new_test_suite/repl/seeds/sample.tsv"),
        parser: texts("new_test_suite/repl/seeds/parser.tsv"),
    }
}

fn run_bounded(seed: u64, steps: usize, deadline: Duration) {
    repl_lanes::bounded(
        "repl-l1",
        &format!("seed-{seed}.dql"),
        deadline,
        move |record| run_sequence(seed, steps, &corpus(), record),
    );
}

#[test]
fn seeded_sequences_keep_the_repl_invariants() {
    for seed in 1..=4 {
        run_bounded(seed, 40, Duration::from_secs(180));
    }
}

/// The long form: `DQL_L1_SEED` (default 1000), `DQL_L1_SEQUENCES` (8),
/// `DQL_L1_STEPS` (200, under the ledger's 500-row ring).
#[test]
#[ignore = "a seeded campaign; run with --ignored and the DQL_L1_* variables"]
fn a_long_seeded_campaign_keeps_the_repl_invariants() {
    let var = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let first = var("DQL_L1_SEED", 1000);
    let steps = var("DQL_L1_STEPS", 200).min(240) as usize;
    for seed in first..first + var("DQL_L1_SEQUENCES", 8) {
        run_bounded(seed, steps, Duration::from_secs(900));
    }
}
