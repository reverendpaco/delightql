// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Layout teachings: what a failed parse says about where a query's
//! definitions end.
//!
//! A forgotten `=====` line, a query that never came and a neck spelled `:`
//! all fail far from the bytes at fault: the grammar reads the query as more
//! of the last definition's body and gives up wherever that stops making
//! sense. No token is wrong, so no token pattern can name the mistake.
//!
//! Each teaching here is PROVEN instead: the edit it names is made to the
//! author's text and the result is read again, the way the failed text was
//! read. It speaks only when the edited form parses, so it never names a
//! repair that would not have worked.

use super::diagnosis::code_bytes;
use crate::diagnostic::{DelightQLError, Parse};
use crate::pipeline::syntax::SyntaxTree;
use std::cell::Cell;
use std::ops::Range;

/// The lines one form may offer as places for a divider. Each is a parse of
/// the form, so the count is bounded; a longer form keeps the positional
/// message.
const MAX_LINES: usize = 200;
/// The same, where two dividers are tried together: each pair is a parse.
const MAX_PAIR_LINES: usize = 24;
const DIVIDER: &str = "=====\n";
/// A query to stand where the author wrote none.
const QUERY: &str = "\n_(x @ 1)";
const DIVIDED_QUERY: &str = "\n=====\n_(x @ 1)";

/// The text all the readings of one failed form may add up to. Each reading
/// parses the whole submission, so a long file is given few of them.
const MAX_BYTES: usize = 4 << 20;

/// The failed form, and how much text its readings have parsed.
struct Form<'t> {
    tree: &'t SyntaxTree,
    extent: Range<usize>,
    /// The defects the author's text has outside the form.
    elsewhere: usize,
    spent: Cell<usize>,
}

#[derive(Clone, Copy)]
struct Edit {
    at: usize,
    remove: usize,
    insert: &'static str,
}

impl Edit {
    fn divider(at: usize) -> Self {
        Edit { at, remove: 0, insert: DIVIDER }
    }
}

/// The author's text with `edits` made, and where each edit's insertion
/// begins in it.
fn edited(source: &str, edits: &[Edit]) -> (String, Vec<usize>) {
    let mut ordered: Vec<(usize, Edit)> = edits.iter().copied().enumerate().collect();
    ordered.sort_by_key(|(_, edit)| edit.at);
    let mut out = String::with_capacity(source.len() + 32);
    let mut starts = vec![0; edits.len()];
    let mut from = 0;
    for (index, edit) in ordered {
        out.push_str(&source[from..edit.at]);
        starts[index] = out.len();
        out.push_str(edit.insert);
        from = edit.at + edit.remove;
    }
    out.push_str(&source[from..]);
    (out, starts)
}

/// The form with `edits` made, when it then parses: the tree, and where each
/// edit's insertion begins in its text.
fn proven(form: &Form<'_>, edits: &[Edit]) -> Option<(SyntaxTree, Vec<usize>)> {
    let Form { tree, extent, .. } = form;
    let (text, starts) = edited(tree.source(), edits);
    let spent = form.spent.get() + text.len();
    if spent > MAX_BYTES {
        return None;
    }
    form.spent.set(spent);
    let grown: usize = edits.iter().map(|edit| edit.insert.len()).sum();
    let shrunk: usize = edits.iter().map(|edit| edit.remove).sum();
    let read = tree.reread(&text);
    // The form is the author's, widened to the query each written-in divider
    // now divides: in a sequence the failed form can stop short of the query
    // its definitions were written for, or begin after them.
    let queries: Vec<Range<usize>> = edits
        .iter()
        .zip(&starts)
        .filter(|(edit, _)| edit.insert == DIVIDER)
        .filter_map(|(_, at)| divided(&read, *at))
        .collect();
    let start = queries.iter().map(|query| query.start).fold(extent.start, usize::min);
    let end = queries.iter().map(|query| query.end).fold(extent.end + grown - shrunk, usize::max);
    // A defective tree can list no defect (recovery can fail without
    // leaving one a position), so an empty list proves nothing by itself.
    let defects = read.defects();
    // Nor does a defect that only moved: every defect left is one the
    // author's text already had outside this form.
    let clean = read.has_defects() != defects.is_empty()
        && defects.len() <= form.elsewhere
        && defects
            .iter()
            .all(|defect| defect.byte_range.end < start || defect.byte_range.start > end);
    clean.then_some((read, starts))
}

/// Where each line after the first begins, from `from` on: a line inside a
/// string, a blank line and a comment line left out.
fn line_starts(source: &str, from: usize, code: &[bool]) -> Vec<usize> {
    source[from..]
        .match_indices('\n')
        .map(|(at, _)| from + at)
        .filter(|newline| code.get(*newline).copied().unwrap_or(false))
        .map(|newline| newline + 1)
        .filter(|start| {
            let line = source[*start..].lines().next().unwrap_or("");
            !line.trim().is_empty() && !line.trim_start().starts_with("//")
        })
        .collect()
}

/// The `:` of each line that opens with a head and a single colon: a name,
/// its parenthesized groups, then `:` where `:-` would stand.
fn colon_necks(source: &str, extent: &Range<usize>, code: &[bool]) -> Vec<usize> {
    let mut starts = vec![extent.start];
    starts.extend(line_starts(source, extent.start, code).into_iter().filter(|at| *at < extent.end));
    let bytes = source.as_bytes();
    let is_code = |at: usize| code.get(at).copied().unwrap_or(false);
    starts
        .into_iter()
        .filter_map(|start| {
            let mut at = start;
            let skip_blank = |at: &mut usize| {
                while *at < extent.end && (bytes[*at] == b' ' || bytes[*at] == b'\t') {
                    *at += 1;
                }
            };
            skip_blank(&mut at);
            // The goal marker a host writes before a prompt's text.
            if source[at..extent.end].starts_with("?-") {
                at += 2;
                skip_blank(&mut at);
            }
            let name = at;
            while at < extent.end && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_' || bytes[at] == b'.') {
                at += 1;
            }
            if at == name || bytes[name].is_ascii_digit() {
                return None;
            }
            if at < extent.end && (bytes[at] == b'!' || bytes[at] == b':') {
                at += 1;
            }
            let mut groups = 0;
            while at < extent.end && bytes[at] == b'(' {
                let mut depth = 0usize;
                loop {
                    if at >= extent.end {
                        return None;
                    }
                    if is_code(at) {
                        match bytes[at] {
                            b'(' => depth += 1,
                            b')' => depth -= 1,
                            _ => {}
                        }
                    }
                    at += 1;
                    if depth == 0 {
                        break;
                    }
                }
                groups += 1;
            }
            if groups == 0 {
                return None;
            }
            skip_blank(&mut at);
            let colon = at < extent.end && bytes[at] == b':';
            let next = bytes.get(at + 1).copied();
            (colon && !matches!(next, Some(b'-' | b':' | b'('))).then_some(at)
        })
        .collect()
}

fn line_of(source: &str, at: usize) -> usize {
    source[..at].matches('\n').count() + 1
}

/// The query a divider at `at` divides: its definitions, the divider and
/// the query below it.
fn divided(read: &SyntaxTree, at: usize) -> Option<Range<usize>> {
    let around = read.enclosing(at);
    let divider = around.iter().position(|(kind, _)| *kind == "let_divider")?;
    around.get(divider + 1).map(|(_, extent)| extent.clone())
}

/// The definition whose body a divider stands in, when it stands in one: a
/// divider's parent is the query it divides, and that query's parent is the
/// definition it is the body of.
fn owner(read: &SyntaxTree, divider: usize) -> Option<String> {
    let around = read.enclosing(divider);
    let at = around.iter().position(|(kind, _)| *kind == "let_divider")?;
    let (kind, extent) = around.get(at + 2)?;
    if !kind.ends_with("_cte") {
        return None;
    }
    let name = read.source()[extent.clone()].split('(').next()?.trim().trim_end_matches(':');
    (!name.is_empty()).then(|| name.to_string())
}

/// What one missing divider is called: the line its query starts on, and
/// whose query that is.
fn missing_divider(source: &str, read: &SyntaxTree, authored: usize, in_read: usize) -> String {
    let line = line_of(source, authored);
    match owner(read, in_read) {
        Some(name) => format!(
            "a line of `=====` is missing in the body of `{name}`, between its definitions and its query, \
             which starts at line {line}"
        ),
        None => format!(
            "a line of `=====` is missing between the definitions and the query, which starts at line {line}"
        ),
    }
}

/// The dividers whose insertion makes the form parse, with `necks` already
/// respelled: one line, or two together.
fn dividers(form: &Form<'_>, lines: &[usize], necks: &[Edit]) -> Option<Vec<String>> {
    let source = form.tree.source();
    let attempt = |places: &[usize]| {
        let mut edits = necks.to_vec();
        edits.extend(places.iter().map(|at| Edit::divider(*at)));
        let (read, starts) = proven(form, &edits)?;
        Some(
            places
                .iter()
                .zip(&starts[necks.len()..])
                .map(|(authored, in_read)| missing_divider(source, &read, *authored, *in_read))
                .collect::<Vec<_>>(),
        )
    };
    if lines.len() > MAX_LINES {
        return None;
    }
    if let Some(found) = lines.iter().find_map(|at| attempt(&[*at])) {
        return Some(found);
    }
    if lines.len() > MAX_PAIR_LINES {
        return None;
    }
    lines
        .iter()
        .enumerate()
        .flat_map(|(i, first)| lines[i + 1..].iter().map(move |second| [*first, *second]))
        .find_map(|pair| attempt(&pair))
}

/// The lines of the written dividers whose removal makes the form parse: one
/// of them, or every one but the last. A divider a definition's own body
/// needs is never among them, since the text does not parse without it.
fn extra_dividers(form: &Form<'_>, code: &[bool]) -> Option<Vec<usize>> {
    let source = form.tree.source();
    let mut written: Vec<Edit> = Vec::new();
    let mut start = 0;
    for line in source.split_inclusive('\n') {
        let text = line.trim();
        let is_code = code.get(start + (line.len() - line.trim_start().len())).copied().unwrap_or(false);
        if is_code && text.len() >= 3 && text.bytes().all(|byte| byte == b'=') {
            written.push(Edit { at: start, remove: line.len(), insert: "" });
        }
        start += line.len();
    }
    if written.is_empty() || written.len() > MAX_PAIR_LINES {
        return None;
    }
    let lines = |edits: &[Edit]| edits.iter().map(|edit| line_of(source, edit.at)).collect::<Vec<_>>();
    // In a sequence the failed piece can end at its last divider, or at the
    // definition before it, the rest having been read as the next statement:
    // the removal is then proven with a query standing where that one stood.
    let end = source.trim_end().len();
    let holds = |removed: &[Edit]| {
        // A removal that reaches the end of the text leaves no place after
        // it for a query to stand.
        let reaches_end = removed.iter().any(|edit| edit.at + edit.remove > end);
        proven(form, removed).is_some()
            || !reaches_end
                && [QUERY, DIVIDED_QUERY].into_iter().any(|insert| {
                let mut edits = removed.to_vec();
                edits.push(Edit { at: end, remove: 0, insert });
                proven(form, &edits).is_some()
            })
    };
    let all_but_last = &written[..written.len() - 1];
    written
        .iter()
        .find(|edit| holds(&[**edit]))
        .map(|edit| lines(&[*edit]))
        .or_else(|| (all_but_last.len() > 1 && holds(all_but_last)).then(|| lines(all_but_last)))
}

/// Whether the form parses once a query stands after it: after the form,
/// or after the whole text, since in a sequence the failed form can be the
/// first of several definitions.
fn lacks_query(form: &Form<'_>, necks: &[Edit]) -> bool {
    let Form { tree, extent, .. } = form;
    let source = tree.source();
    let ends = [extent.start + source[extent.clone()].trim_end().len(), source.trim_end().len()];
    let ends = if ends[0] == ends[1] { &ends[..1] } else { &ends[..] };
    ends.iter().any(|end| {
        [QUERY, DIVIDED_QUERY].into_iter().any(|insert| {
            let mut edits = necks.to_vec();
            edits.push(Edit { at: *end, remove: 0, insert });
            proven(form, &edits).is_some()
        })
    })
}

const NO_QUERY: &str = "there is no query after the definitions. Definitions above a `=====` line last for \
                        the one query below it";

/// What the form's layout says, when an edit of it proves the reading.
pub(super) fn diagnose(tree: &SyntaxTree, within: Option<&Range<usize>>) -> Option<DelightQLError> {
    let source = tree.source();
    let extent = within.cloned().unwrap_or(0..source.len());
    let (code, _) = code_bytes(source);
    let form = Form {
        tree,
        extent: extent.clone(),
        elsewhere: tree
            .defects()
            .iter()
            .filter(|defect| defect.byte_range.end < extent.start || defect.byte_range.start > extent.end)
            .count(),
        spent: Cell::new(0),
    };
    let form = &form;
    // A divider may belong after the failed form's last line: in a sequence
    // the form stops short of the query its definitions were written for.
    // Or begin after them, so its own first line is a place for one too.
    let first = source[..extent.start].rfind('\n').map_or(0, |newline| newline + 1);
    let lines: Vec<usize> = line_starts(source, 0, &code).into_iter().filter(|at| *at >= first).collect();
    let last_line = line_of(source, extent.start + source[extent.clone()].trim_end().len());

    if let Some(found) = dividers(form, &lines, &[]) {
        return Some(DelightQLError::from(Parse::Divider {
            message: format!("Syntax error: {}", found.join("; and ")),
        }));
    }
    if lacks_query(form, &[]) {
        return Some(DelightQLError::from(Parse::QueryMissing {
            message: format!("Syntax error at line {last_line}: {NO_QUERY}"),
        }));
    }
    if let Some(extra) = extra_dividers(form, &code) {
        let (noun, list, remove) = match extra.as_slice() {
            [one] => ("line", one.to_string(), "remove this one"),
            many => (
                "lines",
                many.iter().map(usize::to_string).collect::<Vec<_>>().join(", "),
                "remove these",
            ),
        };
        return Some(DelightQLError::from(Parse::ExtraDivider {
            message: format!(
                "Syntax error at {noun} {list}: a `=====` stands among the definitions. A query has one \
                 `=====`, after the last of its definitions; {remove}"
            ),
        }));
    }

    // A single colon after a head. A line that labels a body (`body : name`)
    // can look the same, so the necks are respelled together and then with
    // each one left as written.
    let colons = colon_necks(source, &extent, &code);
    let respell = |skip: Option<usize>| -> Vec<Edit> {
        colons
            .iter()
            .enumerate()
            .filter(|(index, _)| Some(*index) != skip)
            .map(|(_, at)| Edit { at: *at, remove: 1, insert: ":-" })
            .collect()
    };
    let readings = std::iter::once(None).chain((0..colons.len()).filter(|_| colons.len() > 1).map(Some));
    for skip in readings {
        let necks = respell(skip);
        if necks.is_empty() {
            continue;
        }
        let also = if proven(form, &necks).is_some() {
            String::new()
        } else if let Some(found) = dividers(form, &lines, &necks) {
            format!(". Also, {}", found.join("; and "))
        } else if lacks_query(form, &necks) {
            format!(". Also, {NO_QUERY}")
        } else {
            continue;
        };
        let at: Vec<String> = necks.iter().map(|edit| line_of(source, edit.at).to_string()).collect();
        let (noun, list) = match at.as_slice() {
            [one] => ("line", one.clone()),
            many => ("lines", many.join(", ")),
        };
        return Some(DelightQLError::from(Parse::DefinitionNeck {
            message: format!(
                "Syntax error at {noun} {list}: a definition is written with `:-`, not `:`{also}"
            ),
        }));
    }
    None
}

#[cfg(test)]
mod tests {
    /// The identity under `parse/` and the message of a prompt's refusal.
    fn refused(source: &str) -> (String, String) {
        let Err(error) = super::super::prompt(source) else {
            panic!("the text refuses: {source}");
        };
        let hierarchy = error.id().hierarchy();
        (hierarchy.strip_prefix("parse/").unwrap_or(&hierarchy).to_string(), error.to_string())
    }

    #[test]
    fn a_missing_divider_is_named_at_the_query() {
        for source in [
            "big(*) :- genre(*), genre_id < 3\nbig(*) |> (name)",
            "n:(x) :- x * 2\n_(v @ 3) |> (n:(v) as d)",
            "small(x) :- x < 3\ngenre(*), +small(genre_id)",
            "genre(*), genre_id < 3 : big\nbig(*)",
            "capital(country -> city @ \"Norway\" -> \"Oslo\")\n_(c @ \"Norway\") |> (capital:(c) as city)",
        ] {
            let (identity, message) = refused(source);
            assert_eq!(identity, "divider", "{source}: {message}");
            assert!(message.contains("the query, which starts at line 2"), "{source}: {message}");
        }
    }

    #[test]
    fn a_missing_inner_divider_names_its_definition() {
        let (identity, message) = refused("w(*) :-\n  n:(x) :- x * 2\n  _(v @ 3) |> (n:(v) as d)\n=====\nw(*)");
        assert_eq!(identity, "divider", "{message}");
        assert!(message.contains("in the body of `w`") && message.contains("line 3"), "{message}");

        let (identity, message) = refused("w(*) :-\n  n:(x) :- x * 2\n  =====\n  _(v @ 3) |> (n:(v) as d)\nw(*)");
        assert_eq!(identity, "divider", "{message}");
        assert!(!message.contains("in the body of") && message.contains("line 5"), "{message}");

        let (identity, message) = refused("w(*) :-\n  n:(x) :- x * 2\n  _(v @ 3) |> (n:(v) as d)\nw(*)");
        assert_eq!(identity, "divider", "{message}");
        assert!(message.contains("in the body of `w`") && message.contains("line 4"), "{message}");
    }

    #[test]
    fn a_divider_among_the_definitions_is_named() {
        for (source, lines) in [
            ("n(*) :- _(name @ \"Ska\")\n=====\nn(*) |> insert!(genre(*))(*) : b!\n=====\nb!(*)", "line 2:"),
            ("a(*) :- _(x @ 1)\n=====\na(*) : b\n=====\nb(*)", "line 2:"),
            ("a(*) :- _(x @ 1)\n=====\nb(*) :- a(*)\n=====\nb(*) |> insert!(t(*))(*)", "line 2:"),
            ("a(*) :- _(x @ 1)\n=====\nb(*) :- a(*)\n=====\nc(*) :- b(*)\n=====\nc(*)", "lines 2, 4:"),
        ] {
            let (identity, message) = refused(source);
            assert_eq!(identity, "extra_divider", "{source}: {message}");
            assert!(message.contains(lines), "{source}: {message}");
        }
    }

    #[test]
    fn a_divider_ending_the_text_is_read_without_panic() {
        let (identity, _) = refused("p(T(*))(*) :- T(*), x in n(, mount!(\"a\", \"b\") |> (id))\n=====");
        assert_ne!(identity, "extra_divider");
    }

    #[test]
    fn a_definitions_own_divider_is_not_extra() {
        let source = "w(*) :-\n  n(*) :- _(x @ 1)\n  =====\n  n(*)\n=====\nw(*) |> (x";
        let (identity, message) = refused(source);
        assert_ne!(identity, "extra_divider", "{message}");
        assert!(super::super::prompt("w(*) :-\n  n(*) :- _(x @ 1)\n  =====\n  n(*)\n=====\nw(*)").is_ok());
        assert!(super::super::prompt("n(*) :- _(name @ \"Ska\")\n=====\nn(*) |> insert!(genre(*))(*)").is_ok());
    }

    #[test]
    fn definitions_without_a_query_say_so() {
        for source in ["big(*) :- genre(*), genre_id < 3", "big(*) :- genre(*)\nn:(x) :- x * 2\n=====\n"] {
            let (identity, message) = refused(source);
            assert_eq!(identity, "query_missing", "{source}: {message}");
        }
    }

    #[test]
    fn a_colon_neck_teaches_the_rule_neck() {
        for (source, also) in [
            ("n:(x) : x * 2\n=====\n_(v @ 3) |> (n:(v) as d)", None),
            ("big(*) : genre(*), genre_id < 3\n=====\nbig(*)", None),
            ("small(x) : x < 3\n=====\ngenre(*), +small(genre_id)", None),
            ("big(*) : genre(*), genre_id < 3\nbig(*)", Some("the query, which starts at line 2")),
            ("big(*) : genre(*), genre_id < 3", Some("there is no query")),
        ] {
            let (identity, message) = refused(source);
            assert_eq!(identity, "definition_neck", "{source}: {message}");
            assert!(message.contains("at line 1: a definition is written with `:-`, not `:`"), "{message}");
            assert_eq!(message.contains("Also"), also.is_some(), "{source}: {message}");
            assert!(also.is_none_or(|text| message.contains(text)), "{source}: {message}");
        }
    }

    /// A label keeps its colon: beside old necks it is left as written, and
    /// alone it is only a definition that wants its divider.
    #[test]
    fn a_label_is_not_a_neck() {
        let (identity, message) = refused("big(*) : genre(*)\ngenre(*), genre_id < 3 : low\nbig(*)");
        assert_eq!(identity, "definition_neck", "{message}");
        assert!(message.contains("at line 1:"), "{message}");
        let (identity, message) = refused("genre(*) : g\ng(*)");
        assert_eq!(identity, "divider", "{message}");
    }

    /// A text no layout edit repairs keeps the reading it had.
    #[test]
    fn other_refusals_are_untouched() {
        assert_eq!(refused("genre(*) |> (name\ngenre(*)").0, "general");
        assert_eq!(refused("big(*) :- genre(*), genre_id == 3\nbig(*)").0, "retired_operator");
        assert_eq!(refused("big(*) :- genre(*) -- all\nbig(*)").0, "comment");
    }
}
