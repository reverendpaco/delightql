// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! THE PARTS A REFUSED PART LEFT UNREAD. Where a value or truth body is read
//! where it is declared, a part that refuses for anything but a
//! self-reference stands in and the reading goes on
//! (`Elaborator::declared_part`). The road that refused may have returned
//! before reaching what the part holds: a stage before its later items, a
//! chain before its later stages, a call before its arguments, a relation
//! no definition answers before its access. Each of those is read here,
//! through the elaborator's own entry points, where the refused part stands,
//! so every call and citation among them is selected and judged as at a use.
//! The one walk of the tree's structure (`AstVisit`) enumerates them: no
//! road is skipped for want of a hand-written list.
//!
//! A call's arguments are read by what its callee's formals take, selected
//! where the call stands as a use selects it (`Elaborator::formals`), place
//! by place. What a binding no definition has made decides is not read: an
//! argument written as a callable (`calls::supplied_callable`) where no
//! definition answers the callee yet, or where, past a spread whose width is
//! a heading's, a formal taking a callable may receive it; a rule designator;
//! and a query, whose block binds names its body reads.

use super::calls::{supplied_callable, Formals, Place};
use super::Elaborator;
use crate::pipeline::ast_visit::{self, AstVisit, Descent};
use crate::pipeline::asts::core::Unresolved;
use crate::pipeline::middle::core::decide::grade::CallPosition;
use crate::pipeline::middle::core::node::Consumer;
use crate::pipeline::middle::core::refuse::Refusal;
use crate::pipeline::middle::facade::{
    CallArguments, Callable, Chain, Clause, DomainExpression, FunctionApplication, GroundForm,
    HoArgument, NamedProof, Query, Relation, ScalarArgument, StandardApplication, TruthExpression,
};

/// A part of a body that one entry point reads where it is declared.
#[derive(Clone, Copy)]
pub(super) enum Part<'a> {
    Value(&'a DomainExpression),
    Truth(&'a TruthExpression),
    Chain(&'a Chain),
    /// A chain's head term and the access its own parens ask for.
    Head(&'a Chain),
    Clause(&'a Clause),
}

/// A part, while the body holding it is read: its kind and where it lives.
/// A node and its first field can share an address; their kinds differ.
pub(super) type Key = (u8, usize);

impl Part<'_> {
    pub(super) fn key(self) -> Key {
        fn at<T>(node: &T) -> usize {
            std::ptr::from_ref(node) as usize
        }
        match self {
            Part::Value(value) => (0, at(value)),
            Part::Truth(truth) => (1, at(truth)),
            Part::Chain(chain) => (2, at(chain)),
            Part::Head(chain) => (3, at(chain)),
            Part::Clause(clause) => (4, at(clause)),
        }
    }
}

/// What a declaration read whole through a copy of it.
pub(super) enum Copied<'a> {
    /// A scalar subquery, read as its body with the compression put back.
    Scalarized(&'a crate::pipeline::asts::core::ScalarizedRelation),
    /// A guarded call's arguments, read as the plain application's.
    Call(&'a StandardApplication),
}

/// The walk over one refused part (`root`), or (`marks`) over what a copy
/// read. `read` holds the parts already read since the refused part was
/// entered: they are read whole and are not read again.
struct Unread<'x, 'e, 's> {
    e: &'x mut Elaborator<'e, 's>,
    root: Option<Key>,
    read: Vec<Key>,
    marks: bool,
}

impl Elaborator<'_, '_> {
    /// The parts `part` holds that its refused road left unread
    /// (`read_parts` from `from` on are those it read), each read here.
    pub(super) fn read_unread(&mut self, part: Part<'_>, from: usize) -> Result<(), Refusal> {
        let read = self.read_parts[from..].to_vec();
        let mut walk = Unread {
            e: self,
            root: Some(part.key()),
            read,
            marks: false,
        };
        match part {
            Part::Value(value) => walk.value(value),
            Part::Truth(truth) => walk.truth(truth),
            Part::Chain(chain) => walk.chain(chain),
            Part::Head(chain) => walk.head(chain),
            // A clause's formals are judged where the family is
            // registered: no clause refuses before its body is read.
            Part::Clause(_) => Ok(()),
        }
    }

    /// The parts of a call no definition answers yet: its arguments that
    /// are values whatever binds the callee, its window and its guard.
    pub(super) fn read_call(&mut self, standard: &StandardApplication) -> Result<(), Refusal> {
        Unread {
            e: self,
            root: None,
            read: Vec::new(),
            marks: false,
        }
        .call(standard, &Formals::Unanswered)
    }

    /// Where a value or truth body is read where it is declared: the parts
    /// of `copied` count as read, since its copy was.
    pub(super) fn read_through_copy(&mut self, copied: Copied<'_>) -> Result<(), Refusal> {
        if self.declaration_stand_in().is_none() {
            return Ok(());
        }
        let mut walk = Unread {
            e: self,
            root: None,
            read: Vec::new(),
            marks: true,
        };
        match copied {
            Copied::Scalarized(body) => {
                ast_visit::walk_visit_scalarized(&mut walk, body).map(|_| ())
            }
            Copied::Call(standard) => {
                let formals = walk.formals(standard)?;
                walk.arguments(&standard.call.call().arguments, &formals)
            }
        }
    }
}

impl Unread<'_, '_, '_> {
    /// One part beneath the root: read through its entry point (which reads
    /// it whole, standing it in where it refuses), unless it was read.
    fn part(&mut self, part: Part<'_>) -> Result<Descent, Refusal> {
        let key = part.key();
        if self.root == Some(key) {
            return Ok(Descent::Continue);
        }
        if !self.read.contains(&key) {
            match (self.marks, part) {
                (true, _) => self.e.read_parts.push(key),
                (false, Part::Value(value)) => {
                    self.e.value(value, CallPosition::Value)?;
                }
                (false, Part::Truth(truth)) => {
                    self.e.truth(truth, Consumer::Value)?;
                }
                (false, Part::Chain(chain)) => {
                    self.e.chain(chain)?;
                }
                (false, Part::Head(_) | Part::Clause(_)) => {}
            }
        }
        Ok(Descent::SkipSubtree)
    }

    fn value(&mut self, value: &DomainExpression) -> Result<(), Refusal> {
        match value {
            DomainExpression::Application(FunctionApplication::Standard(standard)) => {
                let formals = self.formals(standard)?;
                self.call(standard, &formals)
            }
            // Only a fact function answers a field select, and it takes
            // values.
            DomainExpression::Application(FunctionApplication::FieldSelect(select)) => {
                self.call(&select.application, &Formals::Values)
            }
            _ => ast_visit::walk_visit_domain(self, value).map(|_| ()),
        }
    }

    fn truth(&mut self, truth: &TruthExpression) -> Result<(), Refusal> {
        match truth {
            // A citation's arguments are values whatever answers it.
            TruthExpression::Sigma(sigma) => match &sigma.proof {
                NamedProof::Call(call) => self.arguments(&call.call().arguments, &Formals::Values),
                NamedProof::Body(_) => ast_visit::walk_visit_boolean(self, truth).map(|_| ()),
            },
            _ => ast_visit::walk_visit_boolean(self, truth).map(|_| ()),
        }
    }

    fn chain(&mut self, chain: &Chain) -> Result<(), Refusal> {
        if !self.read.contains(&Part::Head(chain).key()) {
            self.head(chain)?;
        }
        for step in chain.steps() {
            ast_visit::walk_visit_continuation(self, step.form())?;
        }
        Ok(())
    }

    fn head(&mut self, chain: &Chain) -> Result<(), Refusal> {
        match chain.head().form() {
            GroundForm::Reference(relation) => ast_visit::walk_visit_relation(self, relation)?,
            GroundForm::Literal(anon) => anon.visited_by(self)?,
        };
        if let Some(access) = chain.head_access() {
            ast_visit::walk_visit_access(self, access)?;
        }
        Ok(())
    }

    /// What the formals of a call's callee take where it stands; where the
    /// lookup refuses, as the use's does, nothing decides it.
    fn formals(&mut self, standard: &StandardApplication) -> Result<Formals, Refusal> {
        match self.e.formals(standard) {
            Err(refusal) if !crate::pipeline::middle::core::refuse::is_self_reference(&refusal) => {
                Ok(Formals::Unanswered)
            }
            formals => formals,
        }
    }

    /// A call's arguments, by what its callee's formals take; its window
    /// and guard.
    fn call(&mut self, standard: &StandardApplication, formals: &Formals) -> Result<(), Refusal> {
        self.arguments(&standard.call.call().arguments, formals)?;
        if let Some(window) = &standard.window {
            for value in &window.partition {
                self.part(Part::Value(value))?;
            }
            for ordering in &window.ordering {
                self.part(Part::Value(&ordering.column))?;
            }
            if let Some(frame) = &window.frame {
                ast_visit::walk_visit_window_frame(self, frame)?;
            }
        }
        if let Some(guard) = &standard.guard {
            self.part(Part::Truth(guard))?;
        }
        Ok(())
    }

    /// The arguments that are values: a value argument unless the formal
    /// receiving it may take a callable and it is written as one; a
    /// relation argument; never a rule designator, which configures the
    /// formal that takes it. An argument row's value member is a value
    /// whatever answers it.
    fn arguments(&mut self, arguments: &CallArguments, formals: &Formals) -> Result<(), Refusal> {
        match arguments {
            CallArguments::None => {}
            CallArguments::Scalar(arguments) => {
                let marked = matches!(arguments.first(), Some(ScalarArgument::Context(_)));
                let mut place = Place::At(0);
                for argument in arguments {
                    match argument {
                        ScalarArgument::Value(argument) => {
                            if supplied_callable(argument, formals.may_take_callable(marked, place))
                                .is_none()
                            {
                                self.part(Part::Value(&argument.value))?;
                            }
                            place = place.next();
                        }
                        ScalarArgument::Callable(_) => place = place.next(),
                        ScalarArgument::Spread(_) | ScalarArgument::Star => place = place.spread(),
                        ScalarArgument::Context(_) => {}
                    }
                }
            }
            CallArguments::HigherOrder(row) => {
                for argument in row.members().iter() {
                    match argument {
                        HoArgument::Value(argument) => {
                            self.part(Part::Value(&argument.value))?;
                        }
                        HoArgument::Relation(chain) | HoArgument::Landed(chain) => {
                            self.part(Part::Chain(chain))?;
                        }
                        HoArgument::Rule(_) | HoArgument::Landing(_) | HoArgument::Skip => {}
                    }
                }
            }
        }
        Ok(())
    }
}

impl AstVisit<Unresolved> for Unread<'_, '_, '_> {
    /// A query's block binds names its body reads, so its body is read only
    /// within the block.
    fn enter_query(&mut self, _: &Query) -> Result<Descent, Refusal> {
        Ok(Descent::SkipSubtree)
    }

    fn enter_relational(&mut self, chain: &Chain) -> Result<Descent, Refusal> {
        self.part(Part::Chain(chain))
    }

    fn enter_boolean(&mut self, truth: &TruthExpression) -> Result<Descent, Refusal> {
        self.part(Part::Truth(truth))
    }

    fn enter_domain(&mut self, value: &DomainExpression) -> Result<Descent, Refusal> {
        self.part(Part::Value(value))
    }

    /// A head applying a relation: its arguments.
    fn enter_relation(&mut self, relation: &Relation) -> Result<Descent, Refusal> {
        match relation {
            Relation::FunctorCall { call, .. } => {
                self.arguments(&call.call().arguments, &Formals::Values)?;
                Ok(Descent::SkipSubtree)
            }
            _ => Ok(Descent::Continue),
        }
    }

    /// A cover's callable, which the cover applies: applied to the
    /// declaration's stand-in.
    fn enter_callable(&mut self, callable: &Callable) -> Result<Descent, Refusal> {
        let Some(stand_in) = self.e.declaration_stand_in().filter(|_| !self.marks) else {
            return Ok(Descent::SkipSubtree);
        };
        let Ok(application) = self.e.input.cover_application(callable) else {
            return Ok(Descent::Continue);
        };
        let outer = self.e.flowing.replace(stand_in);
        let read = self.e.value(&application, CallPosition::Value);
        self.e.flowing = outer;
        read?;
        Ok(Descent::SkipSubtree)
    }
}
