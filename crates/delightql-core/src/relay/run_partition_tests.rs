// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! THE IMPLICIT RUN, witnessed at the decider: the run each act of a
//! statement's program belongs to (`decide::effect::program`), read from the
//! frozen graph a real session compiles. A `;` opens a new run wherever it
//! stands in the run sequence; `,`, the set operators and a definition's
//! clauses are one run; a pipe into `stdout!`/`returning!` and an invocation
//! whose actual holds no act keep their input's runs.

use super::pump_tests::fresh_system;
use crate::system::ReadySystem;

/// The effect labels the shapes compose: `one!`, `two!` and `three!` each
/// create one table, `both!` is one label of two arms, and `inner!` is a
/// rule whose body is `returning!` of its relation formal, then `three!`.
/// The shapes are only compiled.
const LABELS: &str = "\
one!(*) :- _(t @ 1) |> temp_table!(t1(*))(*)
two!(*) :- _(t @ 2) |> temp_table!(t2(*))(*)
three!(*) :- _(t @ 3) |> temp_table!(t3(*))(*)
both!(*) :- _(t @ 4) |> temp_table!(t4(*))(*)
both!(*) :- _(t @ 5) |> temp_table!(t5(*))(*)
inner!(U(*))(*) :- returning!(U(*))(*) ; three!(*)
=====
";

/// The run of each act of `shape`'s program, in program order, the labels
/// bound before it.
fn runs(system: &mut ReadySystem, shape: &str) -> Vec<usize> {
    let text = format!("#!dql query-sequence\n{LABELS}{shape}");
    let graph = crate::pipeline::middle::api::inspect(system, "graph", &text)
        .unwrap_or_else(|error| panic!("{shape}: {error}"));
    let line = graph
        .lines()
        .find(|l| l.starts_with("statement program"))
        .unwrap_or_else(|| panic!("{shape}: not a program\n{graph}"));
    line.split("@run")
        .skip(1)
        .map(|rest| rest.split(|c: char| !c.is_ascii_digit()).next().and_then(|n| n.parse().ok()).expect("a run"))
        .collect()
}

#[test]
fn a_semicolon_in_the_run_sequence_opens_a_run() {
    let mut system = fresh_system();
    assert_eq!(runs(&mut system, "one!(*) ; two!(*)"), [0, 1]);
    assert_eq!(runs(&mut system, "one!(*) ; two!(*) ; three!(*)"), [0, 1, 2]);
}

#[test]
fn a_comma_is_one_run() {
    let mut system = fresh_system();
    assert_eq!(runs(&mut system, "one!(*), two!(*)"), [0, 0]);
}

/// Chains accumulate left to right: `(one ; two), three`, and the effectful
/// `,` encloses the `;` it reads.
#[test]
fn a_semicolon_under_an_effectful_comma_keeps_the_commas_run() {
    let mut system = fresh_system();
    assert_eq!(runs(&mut system, "one!(*) ; two!(*), three!(*)"), [0, 0, 0]);
}

/// `stdout!` and `returning!` do not merge their input's runs, whether the
/// pipe keeps the receipt (`|>`) or unwraps its payload (`!>`): the unwrap's
/// drill re-reads the receipt and holds no act of its own.
#[test]
fn a_pipe_into_a_directive_that_does_not_transact_keeps_its_inputs_runs() {
    let mut system = fresh_system();
    for text in [
        "one!(*) ; two!(*) |> stdout!(*)",
        "one!(*) ; two!(*) !> stdout!(*)",
        "one!(*) ; two!(*) |> returning!(*)",
        "one!(*) ; two!(*) !> returning!(*)",
    ] {
        assert_eq!(runs(&mut system, text), [0, 1, 1], "{text}");
    }
}

#[test]
fn set_operators_between_effects_other_than_semicolon_are_one_run() {
    let mut system = fresh_system();
    for text in ["one!(*) |;| two!(*)", "one!(*) || two!(*)", "one!(*) - two!(*)"] {
        assert_eq!(runs(&mut system, text), [0, 0], "{text}");
    }
}

#[test]
fn the_clauses_of_one_definition_are_one_run() {
    let mut system = fresh_system();
    assert_eq!(runs(&mut system, "both!(*)"), [0, 0]);
}

/// A rule's invocation keeps the runs of its body where its relation actual
/// holds no act, its own ledger standing where the body ends; an actual that
/// holds one encloses the whole ledger, the body then consuming what the
/// actual produced.
#[test]
fn an_invocation_keeps_its_bodys_runs_unless_an_actual_acts() {
    let mut system = fresh_system();
    // returning!, three!, the invocation's ledger.
    assert_eq!(runs(&mut system, "inner!(_(a @ 1))(*)"), [0, 1, 1]);
    // one!, then the same three.
    assert_eq!(runs(&mut system, "one!(*) |> inner!(*)"), [0, 0, 0, 0]);
}
