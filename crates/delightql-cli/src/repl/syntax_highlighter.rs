// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Syntax coloring for `dql format --color`: relation names and pipe
//! operators, from the typed CST. The REPL's editor is monochrome and does
//! not use this.

use delightql_cst::cst::{self, TypedNode};
use std::borrow::Cow;

/// ANSI color codes
const BLUE: &str = "\x1b[34m";
const GREEN: &str = "\x1b[32m";
const RESET: &str = "\x1b[0m";

/// Colour formatted text for `dql format --color`.
pub fn highlight_text(text: &str) -> String {
    highlight_hardcoded(text).into_owned()
}

/// Spans come from the typed nodes of a (possibly defective) tree, never
/// from a byte scan: a scan for `|>` would colour the two characters inside
/// a string literal. The batch road parses in-process; it is no REPL-local
/// speculative parse and crosses no worker.
fn highlight_hardcoded(line: &str) -> Cow<'_, str> {
    let tree = delightql_cst::Parser::new().parse_prompt(line);

    let mut highlights: Vec<(usize, usize, &'static str)> = Vec::new();
    for node in delightql_cst::walk(&tree) {
        // A relation's own name, wherever a functor heads one.
        let colour = if cst::RelationName::cast(node.node()).is_some() {
            GREEN
        } else if cst::PipeOperator::cast(node.node()).is_some()
            || cst::UnwrapPipeOperator::cast(node.node()).is_some()
        {
            BLUE
        } else {
            continue;
        };
        if let Some(range) = tree.byte_range(node) {
            highlights.push((range.start, range.end, colour));
        }
    }

    if highlights.is_empty() {
        return Cow::Borrowed(line);
    }

    highlights.sort_by_key(|&(start, _, _)| start);

    let mut result = String::with_capacity(line.len() * 2);
    let mut last_end = 0;

    for (start, end, color) in highlights {
        if start < last_end || end > line.len() {
            continue;
        }
        if start > last_end {
            result.push_str(&line[last_end..start]);
        }
        result.push_str(color);
        result.push_str(&line[start..end]);
        result.push_str(RESET);
        last_end = end;
    }

    if last_end < line.len() {
        result.push_str(&line[last_end..]);
    }

    Cow::Owned(result)
}
