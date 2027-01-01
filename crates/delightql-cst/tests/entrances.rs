// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund

//! The entrance and coordinate contract.
//!
//! The grammar's branches OVERLAP: the same bytes can open a definition or a
//! query. Every entrance therefore names the category the host already
//! knows, and the host-only selector that carries it never becomes a
//! coordinate the author would not recognise.

mod support;

use delightql_cst::cst::*;
use delightql_cst::{CompanionColumn, DefectKind, Parser, Root, TypedNode};
use support::{count, find};

// ---------------------------------------------------------------------------
// The entrances are explicit
// ---------------------------------------------------------------------------

/// A BLOCK IS PART OF THE CALL'S ARGUMENTS: it follows the parentheses,
/// which may be empty before it, and a divider inside it is the block's
/// own.
#[test]
fn a_block_follows_the_parentheses_at_each_entrance() {
    let mut p = Parser::new();
    for source in [
        "top(2){ genre(*), name != \"Rock\" |> #(name) }(*)",
        "compare(){ a(*) }{ b(*) ; c(*) }(*)",
        "x(*) |> compare(@){ b(*) }(*)",
        "top(2){\n  mine(*) :- genre(*)\n  =====\n  mine(*)\n}(*)",
        "pick(5){\"Rock\"; \"Jazz\"}(*)",
        "pairs(){1, \"a\"; 2, \"b\"}{-3; null}(*)",
        "top(5){3}(*)",
        "top(5){\"a\", [1, 2]; \"b\", [3]}(*)",
        "top(5){1 + 1; upper:(\"x\"); (1); null}(*)",
        "top(5){\n  sq:(x) :- x * x\n  =====\n  sq:(3); sq:(4)\n}(*)",
    ] {
        let prompt = p.parse_prompt(source);
        assert!(!prompt.has_defects(), "{source}: {:?}", prompt.defects());
        let sequence = p.parse_query_sequence(source);
        assert!(!sequence.has_defects(), "{source}: {:?}", sequence.defects());
        let blocks = source.matches('{').count();
        assert_eq!(count::<HoBlock>(&prompt), blocks, "{source}");
        assert_eq!(count::<HoBlock>(&sequence), blocks, "{source}");
    }
    let file = p.parse_definition_file("firsttwo(*) :- top(2){ genre(*) |> #(name) }(*)");
    assert!(!file.has_defects(), "{:?}", file.defects());
    assert_eq!(count::<HoBlock>(&file), 1);

    // A strop holds no strop delimiter, so the name the compiler gives a
    // block's own rule is denoted by no text.
    assert!(p.parse_prompt("`⊥block`46`(*)").has_defects());
    // `()` is empty only before a block.
    assert!(p.parse_prompt("compare()(*)").has_defects());
    // A record in a cell is a cell, not a block.
    let record = p.parse_prompt("top(5){\"a\", {\"k\": 1}; \"b\", {}}(*)");
    assert!(!record.has_defects(), "{:?}", record.defects());
    assert_eq!(count::<HoBlock>(&record), 1);
    // An empty block holds neither a query nor a row.
    assert!(p.parse_prompt("top(5){}(*)").has_defects());
    // The braces that already follow a name stay what they were.
    assert_eq!(count::<HoBlock>(&p.parse_prompt("t(*) |> (j:.a as x)")), 0);
}

/// A FACT STANDING ALONE IS A FACT at both entrances: a named relation
/// whose arguments are all constants, with nothing after it, states a row.
/// With a continuation the same call is a query's first member.
#[test]
fn a_fact_standing_alone_is_a_fact_at_each_entrance() {
    let mut p = Parser::new();

    let canonical = p.parse_definition_file("f(1, 2)");
    assert!(!canonical.has_defects(), "{:?}", canonical.defects());
    assert_eq!(count::<FactForm>(&canonical), 1);
    assert_eq!(
        count::<ArgumentativeFunctor>(&canonical),
        0,
        "the canonical form reads it as a stored fact"
    );

    let utility = p.parse_query_sequence("f(1, 2)");
    assert!(!utility.has_defects(), "{:?}", utility.defects());
    assert_eq!(count::<FactForm>(&utility), 1);
    assert_eq!(
        count::<ArgumentativeFunctor>(&utility),
        0,
        "alone, the utility form reads it as a fact too"
    );

    let continued = p.parse_query_sequence("f(1, 2), g(*)");
    assert!(!continued.has_defects(), "{:?}", continued.defects());
    assert_eq!(count::<FactForm>(&continued), 0);
    assert_eq!(count::<ArgumentativeFunctor>(&continued), 1);

    // Any number of facts lead the query whose divider takes them.
    let facts: String = (0..40).map(|i| format!("f({i})\n")).collect();
    let led = p.parse_query_sequence(&format!("{facts}=====\nf(x)"));
    assert!(!led.has_defects(), "{:?}", led.defects());
    assert_eq!(count::<FactForm>(&led), 40);
}

/// The canonical entrance is the DEFAULT and enforces `?-`. A naked query in a
/// definition file is not a convenience — it is the reading that would let a
/// query be stored.
#[test]
fn the_canonical_entrance_refuses_a_naked_query() {
    let mut p = Parser::new();

    let naked = p.parse_definition_file("users(*)");
    assert!(
        naked.has_defects(),
        "a definition file must not quietly accept a naked query"
    );

    let marked = p.parse_definition_file("?- users(*)");
    assert!(!marked.has_defects(), "{:?}", marked.defects());
    assert_eq!(count::<TopLevelGoal>(&marked), 1);

    // The same bytes are exactly what the utility entrance is for.
    let utility = p.parse_query_sequence("users(*)");
    assert!(!utility.has_defects(), "{:?}", utility.defects());
}

/// A canonical file declaring nothing declares nothing: `definition_file` is a
/// repetition (entity_definition, top_level_goal, ddl_annotation) and
/// `source_file` is optional. Blank and comments-only sources stand.
#[test]
fn an_empty_canonical_file_stands() {
    let mut p = Parser::new();
    for src in ["", "\n\n", "// nothing here\n", "  \n// two\n// comments\n"] {
        let tree = p.parse_definition_file(src);
        assert!(
            !tree.has_defects(),
            "a file declaring nothing is lawful, but {src:?} produced {:?}",
            tree.defects()
        );
        assert_eq!(tree.entrance(), Root::DefinitionFile);
        assert!(
            find::<DefinitionFile>(&tree).is_none(),
            "there is no form to show"
        );
    }
}

/// Every entrance reports which one it was, from what the CALLER asked for
/// rather than from what the text turned out to be.
#[test]
fn every_entrance_names_itself() {
    let mut p = Parser::new();
    assert_eq!(
        p.parse_definition_file("?- users(*)").entrance(),
        Root::DefinitionFile
    );
    assert_eq!(
        p.parse_query_sequence("users(*)").entrance(),
        Root::QuerySequence
    );
    assert_eq!(
        p.parse_prompt("users(*)").entrance(),
        Root::DefinitionFile,
        "the prompt wraps its input as a goal, so it is the canonical form"
    );
    assert_eq!(
        p.parse_companion_cell(CompanionColumn::Default, "1")
            .entrance(),
        Root::CompanionCell
    );
}

/// THE HOST WRITES THE WRAP. Unmarked text a user typed becomes a goal in
/// canonical text, read by the submission entrance as written — the same
/// tree the prompt entrance reads, with the marker counted as authored.
/// Text that names its own entrance goes as written.
#[test]
fn the_prompt_wrap_is_the_host_s_and_counted() {
    use delightql_cst::prompt_wrap;
    let typed = "users(*) |> (id)";
    let sent = prompt_wrap(typed);
    assert_eq!(sent, "?- users(*) |> (id)");

    let submitted = Parser::new().parse_submission(&sent);
    assert_eq!(submitted.entrance(), Root::DefinitionFile);
    assert!(!submitted.has_defects(), "{:?}", submitted.defects());
    assert_eq!(count::<TopLevelGoal>(&submitted), 1);
    assert_eq!(submitted.source(), sent);

    let prompted = Parser::new().parse_prompt(typed);
    assert_eq!(count::<TopLevelGoal>(&prompted), 1);
    assert_eq!(prompted.source(), typed);

    let bad = Parser::new().parse_submission(&prompt_wrap("~~~ nonsense"));
    let first = bad.defects().first().cloned().expect("a defect");
    assert_eq!(first.start.column, 3, "the marker is authored bytes");

    for named in [
        "#!dql query-sequence\nusers(*)",
        "users(*)\n#!dql query-sequence\n",
    ] {
        assert_eq!(prompt_wrap(named), named, "a named entrance is not framed twice");
    }
}

/// THE MARKER SELECTS: each companion root admits its own cell category
/// alone. A value where a constraint belongs, or a key sigil where a value
/// belongs, is a defect at the cell's bytes — never a well-formed tree of
/// the other category.
#[test]
fn a_companion_marker_admits_only_its_own_category() {
    let mut p = Parser::new();
    let value_as_constraint = p.parse_companion_cell(CompanionColumn::Constraint, "7");
    assert!(
        value_as_constraint.has_defects(),
        "a bare value is not a constraint: {:?}",
        value_as_constraint.defects()
    );
    let sigil_as_default = p.parse_companion_cell(CompanionColumn::Default, "%%");
    assert!(
        sigil_as_default.has_defects(),
        "a key sigil is not a default value: {:?}",
        sigil_as_default.defects()
    );
    let truth_as_constraint = p.parse_companion_cell(CompanionColumn::Constraint, "@ > 0");
    assert!(!truth_as_constraint.has_defects(), "{:?}", truth_as_constraint.defects());
    let value_as_default = p.parse_companion_cell(CompanionColumn::Default, "7");
    assert!(!value_as_default.has_defects(), "{:?}", value_as_default.defects());
    // A crossed truth is a value, so it stands in a default cell.
    let crossed_as_default = p.parse_companion_cell(CompanionColumn::Default, "1 = 1");
    assert!(!crossed_as_default.has_defects(), "{:?}", crossed_as_default.defects());
}

// ---------------------------------------------------------------------------
// Synthetic selectors are not authored coordinates
// ---------------------------------------------------------------------------

/// A defect at the author's first byte reports byte zero, whatever selector
/// the façade wrote in front of it.
#[test]
fn a_defect_at_the_first_authored_byte_reports_zero() {
    let mut p = Parser::new();

    let cell = p.parse_companion_cell(CompanionColumn::Constraint, "~~~ nonsense");
    assert!(cell.has_defects());
    let first = cell.defects().first().cloned().expect("a defect");
    assert_eq!(
        first.byte_range.start, 0,
        "the defect is at the cell's first byte, not after the selector"
    );
    assert_eq!(first.start.column, 0);

    let seq = Parser::new().parse_query_sequence("~~~ nonsense");
    let first = seq.defects().first().cloned().expect("a defect");
    assert_eq!(first.byte_range.start, 0);
    assert_eq!(first.start.column, 0);

    let prompt = Parser::new().parse_prompt("~~~ nonsense");
    let first = prompt.defects().first().cloned().expect("a defect");
    assert_eq!(first.byte_range.start, 0);
    assert_eq!(first.start.column, 0);
}

/// Every selector uses ONE offset convention, so a range from any entrance
/// indexes the submission the caller handed in.
#[test]
fn authored_ranges_index_the_submission() {
    let cell = "datetime:(\"now\")";
    let tree = Parser::new().parse_companion_cell(CompanionColumn::Default, cell);
    assert!(!tree.has_defects(), "{:?}", tree.defects());
    assert_eq!(tree.source(), cell);

    let call = support::first::<StandardApplication>(&tree);
    let range = tree.byte_range(call).expect("an authored range");
    assert_eq!(range, 0..cell.len());
    assert_eq!(&cell[range], cell);
    assert_eq!(tree.text(call), cell);
    assert_eq!(
        tree.start_position(call).expect("an authored point").column,
        0
    );

    let submission = "users(*) |> (first_name as fn)";
    let seq = Parser::new().parse_query_sequence(submission);
    let naming = support::first::<Naming>(&seq);
    let range = seq.byte_range(naming).expect("an authored range");
    assert_eq!(&submission[range], "as fn");
    assert_eq!(seq.text(naming), "as fn");
}

/// Synthetic framing ends its own line, so the author's rows shift by whole
/// lines and no column is ever adjusted — the first authored byte is the
/// origin, and every later line is the author's own.
#[test]
fn only_the_first_line_shifts() {
    let submission = "users(*)\norders(*)";
    let tree = Parser::new().parse_query_sequence(submission);
    assert!(!tree.has_defects(), "{:?}", tree.defects());

    let functors: Vec<InteriorFunctor> = delightql_cst::walk(&tree)
        .filter_map(|n| InteriorFunctor::cast(n.node()))
        .collect();
    assert_eq!(functors.len(), 2);

    // First line: the column is pulled back past the selector.
    let first = tree.start_position(functors[0]).expect("authored");
    assert_eq!(first, tree_sitter_point(0, 0));
    assert_eq!(tree.byte_range(functors[0]), Some(0..8));

    // Second line: nothing to adjust, and the offset is the author's own.
    let second = tree.start_position(functors[1]).expect("authored");
    assert_eq!(second, tree_sitter_point(1, 0));
    let range = tree.byte_range(functors[1]).expect("authored");
    assert_eq!(range.start, submission.find('\n').expect("two lines") + 1);
    assert_eq!(&submission[range], "orders(*)");
}

fn tree_sitter_point(row: usize, column: usize) -> tree_sitter::Point {
    tree_sitter::Point { row, column }
}

/// A SYNTHETIC header has no authored range. It is visible as a node — the
/// grammar needs it — but the author did not write it, so every coordinate
/// question about it answers with nothing.
#[test]
fn a_synthetic_header_has_no_authored_range() {
    let tree = Parser::new().parse_query_sequence("users(*)");
    let header = support::first::<QuerySequenceHeader>(&tree);
    assert_eq!(tree.byte_range(header), None);
    assert_eq!(tree.text(header), "");
    assert_eq!(tree.start_position(header), None);
    assert_eq!(tree.selector(), "#!dql query-sequence\n");
    assert_eq!(tree.source(), "users(*)");
}

/// The canonical entrance writes no selector at all, so its raw and authored
/// coordinates coincide — one convention, with the identity case falling out
/// of it rather than being a second rule.
#[test]
fn the_canonical_entrance_needs_no_mapping() {
    let src = "?- users(*)";
    let tree = Parser::new().parse_definition_file(src);
    assert_eq!(tree.selector(), "");
    assert_eq!(tree.source(), src);
    let goal = support::first::<TopLevelGoal>(&tree);
    assert_eq!(tree.byte_range(goal), Some(goal.raw_byte_range()));
}

/// A tree the recovery patched still reports where: MISSING matters as much as
/// ERROR, and both arrive in authored coordinates.
#[test]
fn recovery_defects_arrive_in_authored_coordinates() {
    let submission = "users(*) |> (";
    let tree = Parser::new().parse_query_sequence(submission);
    assert!(tree.has_defects());
    for defect in tree.defects() {
        assert!(
            defect.byte_range.end <= submission.len(),
            "an authored range cannot reach past the submission: {defect:?}"
        );
        assert!(matches!(
            defect.kind,
            DefectKind::Missing | DefectKind::Unparsed
        ));
    }
}

// ---------------------------------------------------------------------------
// The utility file's own header
// ---------------------------------------------------------------------------

/// THE FILE DECLARES ITSELF, and a raw consumer of this language reads that
/// declaration. No Rust framing, no host: the generated parser alone reaches
/// the utility root from a marked file's own bytes.
#[test]
fn raw_tree_sitter_reaches_the_utility_root_from_the_header_alone() {
    let mut raw = tree_sitter::Parser::new();
    raw.set_language(&delightql_cst::language())
        .expect("the generated parser matches the pinned runtime");
    let tree = raw
        .parse(b"#!dql query-sequence\nusers(*)\norders(*) |> (id)", None)
        .expect("parsing cannot fail");
    let root = tree.root_node();
    assert!(!root.has_error(), "{}", root.to_sexp());
    assert_eq!(
        root.child(0).expect("a root branch").kind(),
        "query_sequence_root"
    );
}

/// The placement law: first nonblank line, column zero, exact spelling, once.
#[test]
fn the_header_stands_first_and_alone() {
    let mut p = Parser::new();
    for accepted in [
        "#!dql query-sequence\nusers(*)",
        // Zero or more blank lines may precede it…
        "\n\n#!dql query-sequence\nusers(*)",
        // …and a blank line may hold spaces and tabs.
        "   \n\t \n#!dql query-sequence\nusers(*)",
        // Both line endings.
        "#!dql query-sequence\r\nusers(*)",
        "\r\n#!dql query-sequence\r\nusers(*)",
        // A file declaring nothing declares nothing, here too.
        "#!dql query-sequence\n",
    ] {
        let tree = p.parse_query_sequence(accepted);
        assert!(!tree.has_defects(), "{accepted:?}: {:?}", tree.defects());
        assert_eq!(tree.selector(), "", "{accepted:?} carries its own header");
    }

    for refused in [
        // A comment is content: nothing precedes the header.
        "// a note\n#!dql query-sequence\nusers(*)",
        // Column zero.
        "  #!dql query-sequence\nusers(*)",
        // A byte-order mark is content too.
        "\u{feff}#!dql query-sequence\nusers(*)",
        // One header.
        "#!dql query-sequence\n#!dql query-sequence\nusers(*)",
        // Ordinary content before it.
        "users(*)\n#!dql query-sequence",
    ] {
        let tree = p.parse_query_sequence(refused);
        assert!(tree.has_defects(), "{refused:?} was admitted");
        assert!(
            tree.defects()
                .iter()
                .any(|d| d.kind == DefectKind::MisplacedHeader),
            "{refused:?}: {:?}",
            tree.defects()
        );
    }
}

/// ONE HEADER, WHOEVER WROTE IT. The host injects when the submission has
/// none and never when it has one — a second header is a refusal, so
/// double-prefixing would refuse every marked file a host ever read.
#[test]
fn the_host_injects_only_what_the_author_omitted() {
    let mut p = Parser::new();

    let unmarked = p.parse_query_sequence("users(*)");
    assert!(!unmarked.has_defects());
    assert_eq!(unmarked.selector(), "#!dql query-sequence\n");
    assert_eq!(unmarked.parsed_source(), "#!dql query-sequence\nusers(*)");

    let marked = p.parse_query_sequence("#!dql query-sequence\nusers(*)");
    assert!(!marked.has_defects(), "{:?}", marked.defects());
    assert_eq!(marked.selector(), "");
    assert_eq!(marked.parsed_source(), "#!dql query-sequence\nusers(*)");

    // The same tree either way: one header, one shape.
    assert_eq!(
        unmarked.raw().root_node().to_sexp(),
        marked.raw().root_node().to_sexp()
    );
}

/// The coordinates the two framings hand back. Synthetic framing puts the
/// author's first byte at the origin; authored framing puts it after the
/// header the author actually typed.
#[test]
fn both_framings_report_authored_coordinates() {
    let mut p = Parser::new();

    let synthetic = p.parse_query_sequence("users(*)\norders(*)");
    let first = find::<Relex>(&synthetic).expect("a form");
    assert_eq!(synthetic.byte_range(first).expect("authored").start, 0);
    assert_eq!(
        synthetic.start_position(first).expect("authored"),
        tree_sitter::Point { row: 0, column: 0 }
    );

    let source = "#!dql query-sequence\nusers(*)\norders(*)";
    let authored = p.parse_query_sequence(source);
    let header = support::first::<QuerySequenceHeader>(&authored);
    assert_eq!(authored.byte_range(header), Some(0..20));
    assert_eq!(authored.text(header), "#!dql query-sequence");

    let first = find::<Relex>(&authored).expect("a form");
    let at = authored.byte_range(first).expect("authored");
    assert_eq!(&source[at.clone()], "users(*)");
    assert_eq!(at.start, 21);
    assert_eq!(
        authored.start_position(first).expect("authored"),
        tree_sitter::Point { row: 1, column: 0 }
    );
}

/// The canonical default is untouched by any of it: a naked query still has no
/// derivation without the header.
#[test]
fn the_canonical_default_is_unchanged_by_the_header() {
    let mut p = Parser::new();
    assert!(p.parse_definition_file("users(*)").has_defects());
    assert!(!p.parse_definition_file("?- users(*)").has_defects());

    let canonical = p.parse_definition_file("f(1, 2)");
    assert_eq!(count::<FactForm>(&canonical), 1);
    let utility = p.parse_query_sequence("#!dql query-sequence\nf(1, 2)");
    assert_eq!(count::<FactForm>(&utility), 1);

    // The header is not DelightQL: it has no derivation in the canonical file.
    assert!(p
        .parse_definition_file("#!dql query-sequence\n?- users(*)")
        .has_defects());
}

/// A LITERAL WORD ALONE IS THE LITERAL: an unqualified reference never
/// offers `null` or `true` as a name, so a first row holding one is read
/// under any number of definitions above it. Behind a qualifier, as a
/// callee and as a relation's name the word is still a name.
#[test]
fn a_literal_word_in_a_first_row_is_the_literal() {
    let mut p = Parser::new();
    let givens = "solo(T(*))(*) :- T(*)\nother(T(a, b))(*) :- T(*)\n=====\n";
    for query in [
        "solo(\"k\", null; \"m\", 2)(*)",
        "solo(\"k\", true; \"m\", 2)(*)",
        "solo(1, null, false; 3, 2, 3)(*)",
        "solo(null, null; null, null)(*)",
    ] {
        let source = format!("{givens}{query}");
        let tree = p.parse_prompt(&source);
        assert!(!tree.has_defects(), "{query}: {:?}", tree.defects());
        assert!(
            !tree.raw().root_node().to_sexp().contains("(identifier (null))"),
            "{query}: null was read as a name"
        );
    }
    let names = p.parse_prompt("t(*), null.x = 1, t.null = 2, null:(3) = 4 |> (null.true, true.null)");
    assert!(!names.has_defects(), "{:?}", names.defects());
    assert!(!p.parse_prompt("null(*)").has_defects());
}

/// A VALUE ARGUMENT IS A DOMAIN EXPRESSION, and a name with one argument
/// group standing among the arguments is still a configured rule.
#[test]
fn a_value_argument_is_any_expression() {
    let mut p = Parser::new();
    for source in [
        "show([1, 2])(*)",
        "show({\"width\": 40})(*)",
        "show(1 + 1)(*)",
        "show(:\"a{1}\")(*)",
        "genre(*), show(upper:(name))(*)",
        "mix(5, \"k\", [1, 2])(*)",
        "show(a > 3)(*)",
        "show(%a)(*)",
        "bump!(ten:())(*)",
        "opt(o)(*) :- _(w @ $.o:.w)\n=====\nopt({\"w\": 1})(*)",
    ] {
        let tree = p.parse_prompt(source);
        assert!(!tree.has_defects(), "{source}: {:?}", tree.defects());
    }
    for source in [
        "apply(configured(\"x\", 2))(*)",
        "apply_within(within(2, 5), t(*))(*)",
        "pass_through(employees(_, dept, name, _, 25))(*)",
    ] {
        let tree = p.parse_prompt(source);
        assert!(!tree.has_defects(), "{source}: {:?}", tree.defects());
        assert_eq!(count::<ResidualDesignator>(&tree), 1, "{source}");
    }
}
