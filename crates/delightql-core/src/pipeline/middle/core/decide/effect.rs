// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The judgments over a statement's acts: where an act may stand in a comma
//! run (THE EFFECT FENCE; SET-AT-A-TIME), which marked reads its row writes
//! consume, and the program they make: their order and the run each belongs
//! to (THE IMPLICIT RUN).

use crate::pipeline::middle::core::graph::Judging;
use crate::pipeline::middle::core::ids::{PassengerId, RelId};
use crate::pipeline::middle::core::node::effect::{self, Standing, Write};
use crate::pipeline::middle::core::node::walk::{self, Child};
use crate::pipeline::middle::core::node::{Arms, RelKind, SetOpKind};
use crate::pipeline::middle::core::refuse::{self, Refusal};
use std::collections::{BTreeMap, BTreeSet};

/// The acts a relation holds: the receipts reachable from it.
pub(crate) fn acts(arena: &impl Judging, rel: RelId) -> BTreeSet<RelId> {
    walk::reachable(arena, &[Child::Rel(rel)])
        .rels
        .into_iter()
        .filter(|r| matches!(arena.rel(*r).kind(), RelKind::Receipt { .. }))
        .collect()
}

/// A relation standing in an enclosed position holds no act (THE EFFECT
/// FENCE).
pub(crate) fn fence(arena: &impl Judging, rel: RelId, position: &str) -> Result<(), Refusal> {
    if acts(arena, rel).is_empty() {
        Ok(())
    } else {
        Err(refuse::effect_fence(position))
    }
}

/// A comma run's members against the acts they hold, and the acts each
/// member's gate opens. An act is a direct operand of the run's join: a
/// member written optional never holds one (THE EFFECT FENCE). A member
/// after the first that holds acts its earlier members do not opens them:
/// they run only when the members before it have a row (SET-AT-A-TIME:
/// conjunction is evaluated left to right; a NO empties the join and
/// nothing after it evaluates).
pub(crate) fn judge_run(arena: &impl Judging, members: &[RelId], marked: &[bool]) -> Result<Vec<BTreeSet<RelId>>, Refusal> {
    let mut earlier: BTreeSet<RelId> = BTreeSet::new();
    let mut opens = Vec::with_capacity(members.len());
    for (j, rel) in members.iter().enumerate() {
        let held = acts(arena, *rel);
        if !held.is_empty() && marked.get(j).copied().unwrap_or(false) {
            return Err(refuse::effect_fence("an outer member"));
        }
        opens.push(if j > 0 { held.difference(&earlier).copied().collect() } else { BTreeSet::new() });
        earlier.extend(held);
    }
    Ok(opens)
}

/// The row locators the acts under `rel` reach their rows by: each
/// replacement's and each removal's marked occurrence.
pub(crate) fn consumed_locators(arena: &impl Judging, rel: RelId) -> Vec<PassengerId> {
    walk::reachable(arena, &[Child::Rel(rel)])
        .rels
        .iter()
        .flat_map(|r| match arena.rel(*r).kind() {
            RelKind::Receipt { act, .. } => match act.write() {
                Write::Rows { rows, .. } => effect::locator(rows),
                Write::None | Write::Object(_) | Write::Session { .. } | Write::Terminal(_) => Vec::new(),
            },
            _ => Vec::new(),
        })
        .collect()
}

/// The row locators the marked reads under `rel` bear.
pub(crate) fn born_locators(arena: &impl Judging, rel: RelId) -> Vec<PassengerId> {
    walk::reachable(arena, &[Child::Rel(rel)])
        .rels
        .iter()
        .flat_map(|r| match arena.rel(*r).kind() {
            RelKind::Read {
                source: crate::pipeline::middle::core::node::ReadSource::Catalog { locator, .. },
                ..
            } => locator.clone(),
            _ => Vec::new(),
        })
        .collect()
}

/// A program as its statement performs it, decided once when the statement
/// freezes: its acts in the order evaluation reaches them
/// ([`program`]), the run each belongs to, and each run's bracket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Program {
    result: RelId,
    acts: Vec<ProgramAct>,
    runs: Vec<ProgramRun>,
    pure_session: bool,
}

impl Program {
    pub(crate) fn result(&self) -> RelId {
        self.result
    }
    /// Whether the program is pure session control: every act is a session
    /// act (`mount!`, `consult!`, `alias!`, …), which the runtime performs
    /// against the session's own world, and the program computes nothing
    /// beside them — every relation its result reaches is a receipt, an
    /// act's own input, or a relation derived from those alone. Such a
    /// program that demands no connection runs on the session's connection.
    /// Any other program — one shipping, checking or stopping over data, or
    /// one holding a session act BESIDE a data computation (`_(x @ 1; 2; 3)
    /// ~> median:(x) as m, alias!("main", "M")(*) |> (m)`) — is user data
    /// and takes the query default: the data computes where the query alone
    /// would, and the session act still acts on the catalog from there
    /// (materialization-law: Connection attribution).
    pub(crate) fn pure_session_control(&self) -> bool {
        self.pure_session
    }
    pub(crate) fn acts(&self) -> &[ProgramAct] {
        &self.acts
    }
    /// The runs, in order; every act's run is one of them.
    pub(crate) fn runs(&self) -> &[ProgramRun] {
        &self.runs
    }
}

/// One act of a program.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramAct {
    receipt: RelId,
    run: usize,
    ordinal: usize,
    source_holds_acts: bool,
    reads: Vec<RelId>,
}

impl ProgramAct {
    pub(crate) fn receipt(&self) -> RelId {
        self.receipt
    }
    pub(crate) fn run(&self) -> usize {
        self.run
    }
    /// The number naming the act's occurrence where no label does: the acts
    /// its run holds before it, the acts its own source holds aside.
    pub(crate) fn ordinal(&self) -> usize {
        self.ordinal
    }
    /// Whether the relation the act consumes holds acts of its own.
    pub(crate) fn source_holds_acts(&self) -> bool {
        self.source_holds_acts
    }
    /// The program's arguments (the relations acts read as inputs) this act
    /// reaches and that do not hold it: each is ready before the act runs.
    pub(crate) fn reads(&self) -> &[RelId] {
        &self.reads
    }
}

/// One run of a program.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramRun {
    bracketed: bool,
}

impl ProgramRun {
    /// Whether the run plays inside one transaction bracket. A run holding a
    /// session act has none: the act's own catalog transaction is its
    /// atomicity, and the run holds no data write beside it.
    pub(crate) fn bracketed(&self) -> bool {
        self.bracketed
    }
}

/// The program a statement returning `result` performs. A run holding a
/// session act beside a data write refuses: the act commits its own change
/// to the session's world, which the run's bracket could not roll back with
/// the write.
pub(crate) fn program(arena: &impl Judging, result: RelId) -> Result<Program, Refusal> {
    let (receipts, run_of): (Vec<RelId>, Vec<usize>) = sequence(arena, result)?.into_iter().unzip();
    let count = run_of.last().map_or(1, |r| r + 1);
    let held = |r: &RelId| match arena.rel(*r).kind() {
        RelKind::Receipt { act, .. } => Some(act),
        _ => None,
    };
    let mut runs = Vec::with_capacity(count);
    let mut every_act_session = !receipts.is_empty();
    for run in 0..count {
        let writes: Vec<&Write> =
            receipts.iter().zip(&run_of).filter(|(_, k)| **k == run).filter_map(|(r, _)| held(r)).map(|a| a.write()).collect();
        let session = writes.iter().any(|w| matches!(w, Write::Session { .. }));
        if session && writes.iter().any(|w| matches!(w, Write::Rows { .. } | Write::Object(_))) {
            return Err(refuse::outside("a run holding a session act beside a data write"));
        }
        every_act_session &= writes.iter().all(|w| matches!(w, Write::Session { .. }));
        runs.push(ProgramRun { bracketed: !session });
    }
    // A relation the result reaches that no act reaches is the program's
    // own computation; it is user data when it is a source (a literal, a
    // read, a function, a served relation), and only a derivation of the
    // acts' receipts when every such relation has a relation child.
    let from_acts = walk::reachable(arena, &receipts.iter().map(|r| Child::Rel(*r)).collect::<Vec<_>>()).rels;
    let beside_the_acts = walk::reachable(arena, &[Child::Rel(result)])
        .rels
        .into_iter()
        .filter(|r| !from_acts.contains(r))
        .any(|r| !walk::of_rel(arena, arena.rel(r).kind()).iter().any(|c| matches!(c, Child::Rel(_))));
    let pure_session = every_act_session && !beside_the_acts;
    let inputs: BTreeSet<RelId> = receipts.iter().filter_map(held).flat_map(|a| a.inputs().iter().copied()).collect();
    let mut out = Vec::with_capacity(receipts.len());
    for (index, r) in receipts.iter().enumerate() {
        let act = held(r).ok_or_else(|| refuse::contract("an act that no receipt holds"))?;
        let sourced = act.source().map(|s| acts(arena, s)).unwrap_or_default();
        let ordinal = receipts[..index]
            .iter()
            .zip(&run_of[..index])
            .filter(|(a, k)| **k == run_of[index] && !sourced.contains(a))
            .count();
        let reached = walk::reachable(arena, &[Child::Rel(*r)]).rels;
        let reads = inputs.iter().copied().filter(|i| reached.contains(i) && !acts(arena, *i).contains(r)).collect();
        out.push(ProgramAct {
            receipt: *r,
            run: run_of[index],
            ordinal,
            source_holds_acts: !sourced.is_empty(),
            reads,
        });
    }
    Ok(Program {
        result,
        acts: out,
        runs,
        pure_session,
    })
}

/// Where a relation stands toward its statement's run sequence (THE
/// IMPLICIT RUN).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position {
    /// In the run sequence: a written `;` standing here opens a new run.
    Sequence,
    /// Composed into one run: beside another operand that holds an act, or
    /// consumed by an act that transacts. A `;` standing here keeps the run
    /// around it.
    Enclosed,
}

/// One step of the walk that sequences a statement's acts.
enum Visit {
    Enter(Child, Position),
    Leave(RelId),
    /// The seam of a written `;` in the run sequence, between its arms.
    Seam,
}

/// The acts under `result` in the order evaluation reaches them, each with
/// the run it belongs to.
///
/// ORDER (EVERY OCCURRENCE EFFECTUATES; SET-AT-A-TIME): every node's
/// children in the order they are written (a run's members left to right, a
/// pipe's input before its stage, a union's arms left to right, a family's
/// clauses in definition order, a local binding where it is read), and an
/// act after every relation it reads. A node reached twice is evaluated
/// where it is first reached. Where two operands of one call hold acts, the
/// law does not say whose happen first: PIPE SUBSTITUTION makes the piped
/// spelling the direct one, and left to right reads differently in each;
/// that refuses.
///
/// RUNS: an act belongs to the run the seams evaluation has passed open. A
/// written `;` standing in the run sequence is a seam between its arms
/// ([`position`]); a seam after a run holding no act opens nothing.
fn sequence(arena: &impl Judging, result: RelId) -> Result<Vec<(RelId, usize)>, Refusal> {
    let holders = holders(arena, result);
    let holds = |r: RelId| holders.contains(&Child::Rel(r));
    let reached: std::cell::RefCell<BTreeMap<RelId, std::rc::Rc<BTreeSet<RelId>>>> = Default::default();
    let held = |r: RelId| {
        if !holds(r) {
            return std::rc::Rc::default();
        }
        std::rc::Rc::clone(reached.borrow_mut().entry(r).or_insert_with(|| std::rc::Rc::new(acts(arena, r))))
    };
    let mut order: Vec<(RelId, usize)> = Vec::new();
    let mut run = 0;
    let mut run_holds = false;
    let mut seen = walk::Reach::default();
    let mut pending = vec![Visit::Enter(Child::Rel(result), Position::Sequence)];
    while let Some(visit) = pending.pop() {
        let (node, at) = match visit {
            Visit::Seam => {
                if run_holds {
                    run += 1;
                    run_holds = false;
                }
                continue;
            }
            Visit::Leave(r) => {
                if let RelKind::Receipt { act, .. } = arena.rel(r).kind() {
                    let operands: BTreeSet<RelId> = act.source().into_iter().chain(act.inputs().iter().copied()).collect();
                    if operands.iter().filter(|o| holds(**o)).count() > 1 {
                        return Err(refuse::unruled(
                            "the order in which the acts held by two operands of one call happen",
                        ));
                    }
                    order.push((r, run));
                    run_holds = true;
                }
                continue;
            }
            Visit::Enter(node, at) => (node, at),
        };
        let first = match node {
            Child::Rel(r) => seen.rels.insert(r),
            Child::Expr(e) => seen.exprs.insert(e),
            Child::Truth(t) => seen.truths.insert(t),
        };
        if !first {
            continue;
        }
        let Child::Rel(r) = node else {
            // A value or a condition is an enclosed position (THE EFFECT
            // FENCE).
            pending.extend(walk::of(arena, node).into_iter().rev().map(|c| Visit::Enter(c, Position::Enclosed)));
            continue;
        };
        let kind = arena.rel(r).kind();
        // A read of a created object is evaluated where it is reached, so
        // the act creating the object must be complete by then.
        if let RelKind::Read {
            source: crate::pipeline::middle::core::node::ReadSource::Created { receipt, name, .. },
            ..
        } = kind
        {
            if !order.iter().any(|(done, _)| done == receipt) {
                return Err(refuse::table(name.as_str()));
            }
        }
        pending.push(Visit::Leave(r));
        let seam = matches!(
            kind,
            RelKind::SetOp {
                op: SetOpKind::Corresponding,
                arms: Arms::Written,
                ..
            }
        ) && at == Position::Sequence;
        let children = walk::of_rel(arena, kind);
        for (k, child) in children.iter().enumerate().rev() {
            let placed = match child {
                Child::Rel(c) => position(kind, *c, at, &held),
                Child::Expr(_) | Child::Truth(_) => Position::Enclosed,
            };
            pending.push(Visit::Enter(*child, placed));
            // A union's children are its arms, left then right.
            if seam && k == 1 {
                pending.push(Visit::Seam);
            }
        }
    }
    Ok(order)
}

/// Where `child`, a relation `kind` reads, stands when the relation stands
/// `at` (THE IMPLICIT RUN; TERMINAL DISPOSITIONS AND ASSERTION).
///
/// A stage stands its input where it stands. An operand beside another
/// operand holding an act it does not itself hold is enclosed, `,` being
/// one run; beside pure operands, or operands that reach only its own acts
/// (a read of its receipt, as the unwrap pipe's drill is), it keeps its
/// position. A written `;` keeps both arms where it
/// stands, and in the run sequence their seam opens a run. The clauses of
/// one definition are one run. A directive that transacts encloses what it
/// consumes; one that does not (`stdout!`, `exit!`, `returning!`,
/// `returning_other!`) leaves it where it stands. A rule's invocation
/// encloses its relation actuals, and its ledger stands where the
/// invocation does unless an actual holds an act, the body then consuming
/// what the actual produced. Every other relation encloses what it reads.
///
/// The law rules `,` and `;` alone. The rest is unruled; the answers in
/// force: a `;` under an effectful `,` or
/// piped into a directive that transacts, the clauses and same-label arms
/// of one definition, and `|;|`, `||` and `-` between effects each compose
/// one run; `stdout!`, `exit!`, `returning!` and `returning_other!` do not
/// merge their input's runs.
fn position(kind: &RelKind, child: RelId, at: Position, held: &impl Fn(RelId) -> std::rc::Rc<BTreeSet<RelId>>) -> Position {
    let beside = |operands: Vec<RelId>| {
        let own = held(child);
        if operands.into_iter().any(|o| o != child && !held(o).is_subset(&own)) {
            Position::Enclosed
        } else {
            at
        }
    };
    match kind {
        RelKind::Read { .. }
        | RelKind::Pipe { .. }
        | RelKind::Order { .. }
        | RelKind::Meta { .. }
        | RelKind::Witnessed { .. }
        | RelKind::Unnest { .. } => at,
        RelKind::Run(run) => beside(run.members().map(|m| m.rel()).collect()),
        RelKind::SetOp {
            arms: Arms::Clauses, ..
        } => Position::Enclosed,
        RelKind::SetOp {
            op: SetOpKind::Corresponding,
            arms: Arms::Written,
            ..
        } => at,
        RelKind::SetOp {
            left,
            right,
            op: SetOpKind::Positional | SetOpKind::Smart,
            arms: Arms::Written,
            ..
        }
        | RelKind::Minus { left, right, .. } => beside(vec![*left, *right]),
        RelKind::Receipt { act, cells, .. } => match act.standing() {
            Standing::Directive { transacts: true } => Position::Enclosed,
            Standing::Directive { transacts: false } => beside(
                act.reads()
                    .into_iter()
                    .chain(cells.iter().filter_map(|c| match c {
                        effect::ReceiptCell::Interior(r) => Some(*r),
                        effect::ReceiptCell::Const(_) => None,
                    }))
                    .collect(),
            ),
            Standing::Invocation { inputs } => {
                if inputs.contains(&child) || inputs.iter().any(|i| !held(*i).is_empty()) {
                    Position::Enclosed
                } else {
                    at
                }
            }
        },
        RelKind::Lit { .. } | RelKind::Family { .. } | RelKind::Fix(_) | RelKind::Apply { .. } => Position::Enclosed,
    }
}

/// The nodes under `root` from which an act is reachable.
fn holders(arena: &impl Judging, root: RelId) -> BTreeSet<Child> {
    let mut parents: BTreeMap<Child, Vec<Child>> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    let mut pending = vec![Child::Rel(root)];
    while let Some(node) = pending.pop() {
        if !seen.insert(node) {
            continue;
        }
        if let Child::Rel(r) = node {
            if matches!(arena.rel(r).kind(), RelKind::Receipt { .. }) {
                found.push(node);
            }
        }
        for child in walk::of(arena, node) {
            parents.entry(child).or_default().push(node);
            pending.push(child);
        }
    }
    let mut holders = BTreeSet::new();
    while let Some(node) = found.pop() {
        if holders.insert(node) {
            found.extend(parents.get(&node).into_iter().flatten().copied());
        }
    }
    holders
}

/// The reads among `reads` that a creation's session object will shadow
/// (NAME CLASH: a session creation takes its name in the connection's
/// session pool): each read of a catalog relation of that name on the
/// creation's connection whose spelling names no schema, so that once the
/// object exists the same spelling would resolve to the object.
pub(crate) fn shadowed_reads(
    arena: &impl Judging,
    reads: impl IntoIterator<Item = RelId>,
    created: &crate::pipeline::middle::core::heading::Name,
    connection: i64,
) -> Vec<(RelId, String)> {
    use crate::pipeline::middle::core::node::{ReadSource, RelKind};
    reads
        .into_iter()
        .filter_map(|r| match arena.rel(r).kind() {
            RelKind::Read {
                source: ReadSource::Catalog { name, namespace, physical, .. },
                ..
            } if name == created && physical.connection == connection && physical.schema.is_none() => {
                Some((r, namespace.clone()))
            }
            _ => None,
        })
        .collect()
}
