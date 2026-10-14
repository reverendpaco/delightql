// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
use rustyline::completion::{Completer, Pair};
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
/// The REPL's editor helper: Tab completion of dot commands, and the
/// witness of which road a read took.
use rustyline::{Context as RustylineContext, Helper};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use super::config::ReplParserOperation;
use super::parser_worker::{ParserWorkerController, ProbeOutcome};
use super::worker::WorkerResult;

/// Largest char boundary at or below `i`. rustyline keeps its cursor on a
/// boundary, but a panic here takes the REPL down, so it does not rely on
/// that.
fn floor_boundary(s: &str, i: usize) -> usize {
    if i >= s.len() {
        return s.len();
    }
    let mut i = i;
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

/// Split a line at the cursor into (left-of-cursor, right-of-cursor).
///
/// The left half is what Tab probes and meta-izes; the pair is also exactly
/// the shape `Editor::readline_with_initial` wants, so restoring a line after
/// an interrupt puts the cursor back where it was.
pub(crate) fn split_at_cursor(line: &str, pos: usize) -> (&str, &str) {
    let cut = floor_boundary(line, pos);
    (&line[..cut], &line[cut..])
}

/// Does `prefix` stand on its own as a complete DQL expression?
///
/// Answers "if Enter were pressed now, with everything right of the cursor
/// discarded, would this run" — NOT "is the user finished". Well-formedness is
/// not monotonic over prefixes: `users(*)` holds, `users(*) |>` does not,
/// `users(*) |> (id)` holds again.
///
/// The parse runs in the containment worker at the prompt entrance — the
/// road the line will take if Enter is pressed. `None` means the probe did
/// not answer (budget exceeded, the worker unavailable, or the optional
/// helper disabled); Tab's meta-ize never fires without a verdict.
pub(crate) fn is_well_formed(worker: &ParserWorkerController, prefix: &str) -> Option<bool> {
    let prefix = prefix.trim();
    // Dot-commands are REPL directives, not queries.
    if prefix.is_empty() || prefix.starts_with('.') {
        return Some(false);
    }
    match worker.probe(ReplParserOperation::PromptWellFormed, prefix, None) {
        ProbeOutcome::Answer(WorkerResult::WellFormed { well_formed }) => Some(well_formed),
        _ => None,
    }
}

/// Completer for dot commands in the REPL
#[derive(Clone)]
pub struct DotCommandCompleter {
    commands: Vec<String>,
    /// Set the first time the editor asks this helper for a hint, which
    /// the editing road does when it draws the prompt, before any key, and
    /// the plain road (stdin not a tty, TERM unsupported) never does: a
    /// witness of the road a read took, from the editor itself.
    edited: Arc<AtomicBool>,
}

impl DotCommandCompleter {
    pub fn new() -> Self {
        Self {
            // Projection of the registry: a hand-list drifts from the
            // dispatcher.
            commands: super::commands::listed_dot_command_spellings()
                .map(String::from)
                .collect(),
            edited: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The road witness, to read after the helper has been handed to the
    /// editor: `true` once a read has run on the editing road.
    pub fn edited(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.edited)
    }
}

impl Completer for DotCommandCompleter {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _ctx: &RustylineContext<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        // Dot commands are all there is to complete: the helper holds no
        // schema — `delightql-core`'s public boundary is the handle/session
        // API, and a completer is not a session — so there are no table or
        // column names to offer.
        let (text, _) = split_at_cursor(line, pos);
        if !text.starts_with('.') {
            return Ok((text.len(), Vec::new()));
        }
        let matches = self
            .commands
            .iter()
            .filter(|command| command.starts_with(text))
            .map(|command| Pair {
                display: command.clone(),
                replacement: command.clone(),
            })
            .collect();
        Ok((0, matches))
    }
}

impl Hinter for DotCommandCompleter {
    type Hint = String;

    fn hint(&self, _line: &str, _pos: usize, _ctx: &RustylineContext<'_>) -> Option<String> {
        // The hint is asked for at every draw of the prompt on the editing
        // road, and never on the plain road, which consults the validator
        // alone. No hint is offered; the call is the road's witness.
        self.edited.store(true, Ordering::Relaxed);
        None
    }
}

/// The editor's highlighting hooks are the defaults: no colors, no
/// redrawn prompt. The editor runs with colors disabled, so these are never
/// called; the trait is implemented because `Helper` requires it.
impl Highlighter for DotCommandCompleter {}

impl Validator for DotCommandCompleter {
    fn validate(&self, _ctx: &mut ValidationContext) -> rustyline::Result<ValidationResult> {
        Ok(ValidationResult::Valid(None))
    }

    fn validate_while_typing(&self) -> bool {
        false
    }
}

impl Helper for DotCommandCompleter {}

#[cfg(test)]
mod tests {
    use super::*;
    use rustyline::history::DefaultHistory;

    fn completer() -> DotCommandCompleter {
        DotCommandCompleter::new()
    }

    /// TAB reaches the completer on any line the parser does not call
    /// well-formed, and a panic there ends the REPL: no line may be sliced
    /// inside a character, at the cursor rustyline gives (a boundary) or,
    /// since this does not rely on that, at any other.
    #[test]
    fn completion_survives_every_cursor_position_in_non_ascii_lines() {
        let completer = completer();
        let history = DefaultHistory::new();
        let ctx = RustylineContext::new(&history);
        let lines = [
            "é",
            "日本",
            "😀",
            "a\u{200f}b",
            "users(\u{a0}",
            "users(\u{3000}x",
            "café(*) |> (naïve",
            "ªµº(",
            "\u{a0}(",
            ".h\u{e9}lp",
        ];
        for on_boundary in [true, false] {
            for line in lines {
                for pos in (0..=line.len() + 1).filter(|&i| line.is_char_boundary(i) == on_boundary)
                {
                    let (start, candidates) = completer.complete(line, pos, &ctx).unwrap();
                    assert!(start <= line.len(), "{line:?} at {pos}: start {start}");
                    if !line.starts_with('.') {
                        assert!(candidates.is_empty(), "{line:?} at {pos}");
                    }
                }
            }
        }
    }

    #[test]
    fn dot_commands_complete_from_the_registry() {
        let completer = completer();
        let history = DefaultHistory::new();
        let ctx = RustylineContext::new(&history);
        let (start, candidates) = completer.complete(".he", 3, &ctx).unwrap();
        assert_eq!(start, 0);
        assert!(
            candidates.iter().any(|c| c.replacement == ".help"),
            "{:?}",
            candidates
                .iter()
                .map(|c| &c.replacement)
                .collect::<Vec<_>>()
        );
        assert!(candidates.iter().all(|c| c.replacement.starts_with(".he")));
    }

    /// A hidden command is not a candidate.
    #[test]
    fn a_hidden_dot_command_does_not_complete() {
        let completer = completer();
        let history = DefaultHistory::new();
        let ctx = RustylineContext::new(&history);
        let (_, candidates) = completer.complete(".re", 3, &ctx).unwrap();
        assert!(
            candidates.is_empty(),
            "{:?}",
            candidates
                .iter()
                .map(|c| &c.replacement)
                .collect::<Vec<_>>()
        );
    }
}
