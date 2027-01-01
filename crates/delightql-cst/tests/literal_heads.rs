// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund

//! A LITERAL IN A VALUE OR TRUTH HEAD IS ITS GUARD (top-grammar FN.58).
//!
//! The head position derives a literal beside a name. `null`, `true` and
//! `false` derive as both, and the literal is the ranked reading — the name
//! is what backticks spell.

mod support;

use delightql_cst::cst::*;
use support::{admits, count, refuses};

#[test]
fn a_function_head_takes_a_literal() {
    for (source, literals) in [
        ("f:(7) :- 42\n=====\nt(*)", 1),
        ("f:(\"a\") :- 42\n=====\nt(*)", 1),
        ("f:(1, n) :- n\n=====\nt(*)", 1),
        ("f:(1, n | n > 5) :- n\n=====\nt(*)", 1),
        ("f:(1, 1) :- 0\n=====\nt(*)", 2),
        ("(~~ddl f:(7) :- 42 ~~)\nt(*)", 1),
    ] {
        let tree = admits(source);
        assert_eq!(count::<LiteralParam>(&tree), literals, "{source:?}");
    }
}

#[test]
fn a_predicate_head_takes_a_literal() {
    for source in [
        "p(7) :- 1 = 1\n=====\nt(*)",
        "p(7, n) :- n > 2\n=====\nt(*)",
        "(~~ddl p(7) :- 1 = 1 ~~)\nt(*)",
    ] {
        let tree = admits(source);
        assert_eq!(count::<LiteralParam>(&tree), 1, "{source:?}");
    }
}

/// THE LITERAL WORD IS THE LITERAL. Read as a name, `f:(null)` would bind a
/// parameter that accepts every argument and that its own body cannot read.
#[test]
fn a_literal_word_in_a_head_is_the_literal() {
    for source in [
        "f:(null) :- 1\n=====\nt(*)",
        "f:(true) :- 1\n=====\nt(*)",
        "f:(false, n) :- n\n=====\nt(*)",
        "p(null) :- 1 = 1\n=====\nt(*)",
        "p(true) :- 1 = 1\n=====\nt(*)",
    ] {
        let tree = admits(source);
        assert_eq!(count::<LiteralParam>(&tree), 1, "{source:?}");
    }
    let named = admits("f:(`null`) :- `null`\n=====\nt(*)");
    assert_eq!(count::<LiteralParam>(&named), 0);
}

/// A guard needs a name to test, and a mention is not a value a function
/// receives.
#[test]
fn a_literal_takes_no_guard_and_a_mention_is_not_one() {
    refuses("f:(1 | 1 = 1) :- 2\n=====\nt(*)");
    refuses("f:(::a) :- 2\n=====\nt(*)");
}
