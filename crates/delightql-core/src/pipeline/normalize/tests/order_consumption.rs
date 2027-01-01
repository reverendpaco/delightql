// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! ORDERING IS ADMITTED; PRESERVATION IS NOT IMPLIED. An ordering normalizes
//! wherever it is written: before any later step, ending a relation something
//! else reads, in a definition's body, in a goal read as a relation. No
//! normalization step judges where an ordering stands; its lowering is the
//! realizer's.

use super::support::{file, queries, query};

const R: &str = "r(*) :- _(id, s @ 1, 20; 2, 30; 3, 10)\n";

#[test]
fn a_consumed_ordering_normalizes() {
    for source in [
        // presentation: the statement's last step, in either spelling
        "=====\nr(*) |> #(s desc)",
        "=====\nr(*), s > 1, #(s desc)",
        // the adjacent bound: every later step reads the chosen members
        "=====\nr(*) |> #(s desc), #<2 |> (id)",
        "=====\nr(*) |> #(s desc), #>1, #<1 |> (id)",
        "=====\nr(*) |> #(s desc), #<2 as top |> (top.id)",
        "t(*) :- r(*) |> #(s), #<1\n=====\nt(*)",
        "=====\nr(, #(s desc), #<1)",
        // order-consuming specs own their ordering outright
        "=====\nr(*) |> (id, row_number:(<~ #(s desc)) as rn)",
        "=====\nr(*) |> %(id ~> (s) <~ #(s desc))",
        "=====\n_(k @ 1) |> (k, _:(, r(*) |> (s) |> #(s desc), #<1) as top)",
        // a later ordering presents the members an earlier bound chose
        "=====\nr(*) |> #(id), #<2 |> #(s desc)",
    ] {
        query(&format!("{R}{source}"));
    }
}

/// An ordering another step follows normalizes, whatever the step.
#[test]
fn an_ordering_a_later_step_follows_normalizes() {
    for source in [
        "=====\nr(*) |> #(s) |> (id)",
        "=====\nr(*), #(s), id > 1",
        "=====\nr(*), #(s) |> (id)",
        "=====\nr(*) |> #(s) |> +(row_number:(<~ #(id)) as rn)",
        "=====\nr(*) |> #(s) |> (id, lag:(id <~ #(id)) as p)",
        "=====\nr(*) |> #(s) |> %(id ~> (s) <~ #(id))",
        "=====\nr(*) |> #(s) ~> [id] as ids",
        "=====\nr(*) |> #(s) ; r(*)",
        "=====\nr(*) |> #(s), _(k @ 1)",
        "=====\nr(*) |> #(s) |> #(id)",
        "=====\nr(*) |> #(s) as n |> (n.id)",
        "=====\nr(*) |> #(s) |> (id), #<1",
        "=====\nr(*) |> #(s), id > 0, #<1",
    ] {
        query(&format!("{R}{source}"));
    }
}

/// An ordering ending a relation something else reads normalizes.
#[test]
fn an_ordering_ending_a_relation_something_reads_normalizes() {
    for source in [
        "t(*) :- r(*) |> #(s)\n=====\nt(*)",
        "=====\nr(, #(s))",
        "=====\nr(*) as a, r(, #(s)) as b, a.id = b.id",
        "=====\n_(k @ 1) |> (k, _:(, r(*) |> #(s) ~> sum:(s)) as total)",
        "=====\nr(*) |> #(s) !> assert!(exists(*))(*)",
        "(~~ddl v(*) :- _(id @ 2; 1) |> #(id) ~~)\n=====\nv(*)",
    ] {
        query(&format!("{R}{source}"));
    }
}

/// A definition's body may order, ending in the ordering or not.
#[test]
fn a_definition_body_may_order() {
    for source in [
        "v(*) :- _(id @ 1; 2) |> #(id)",
        "v(*) :- _(id @ 1; 2) |> #(id) |> (id)",
        "f:(x) :- x + _:(, _(v @ 1; 2) |> #(v) ~> sum:(v))",
        "v(*) :- _(id @ 1; 2) |> #(id), #<1",
    ] {
        file(source);
    }
}

/// A goal read as a relation is the same query a statement runs.
#[test]
fn a_goal_read_as_a_relation_keeps_its_ordering() {
    for source in ["_(id @ 2; 1) |> #(id)", "_(id @ 2; 1) |> #(id), #<1"] {
        queries(source).into_queries().remove(0).into_query();
    }
}
