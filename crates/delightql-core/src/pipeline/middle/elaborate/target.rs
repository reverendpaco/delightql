// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Relations the target's engine serves and the catalog does not record: a
//! target table function `f(…)(…)`, and the `sys::target` provider's
//! introspection of the engine (`objects`, `columns`). Each is answered by
//! the engine's introspection where the statement is compiled; DQL never
//! catalogs the name.

use super::instances::call_term;
use super::{Elaborator, Term};
use crate::pipeline::middle::core::decide::grade::CallPosition;
use crate::pipeline::middle::core::heading::Name;
use crate::pipeline::middle::core::ids::{ExprId, RelId};
use crate::pipeline::middle::core::node::run::MergeRequest;
use crate::pipeline::middle::core::node::{CatalogColumn, Route};
use crate::pipeline::middle::core::refuse::{self, Refusal};
use crate::pipeline::middle::core::node::rel::HeaderSpec;
use crate::pipeline::middle::facade::{
    Access, CallArguments, EngineRelation, FunctorCall, HoArgument, QualifiedName, ScalarArgument, Slot,
    TargetAnswer, TargetIntrospection,
};

/// Which target callable a table-function call names.
pub(super) enum TargetCallee {
    /// An unqualified name no DQL entity answers, applied to values alone.
    /// The refusal is that selection's, raised when the statement or the
    /// catalog claims the name after all.
    Open(Refusal),
    /// `sys::target.f`: the target provider's, past any DQL identity of the
    /// name.
    Provider,
}

impl Elaborator<'_, '_> {
    /// An engine relation's columns as the core reads them, each classed
    /// by the statement target's own type vocabulary (the function is the
    /// target's). Its storage is the engine's, so no column is known to
    /// hold its declared type, and none is written.
    fn engine_columns(&self, engine: EngineRelation) -> Result<Vec<CatalogColumn>, Refusal> {
        let mut columns = Vec::with_capacity(engine.columns.len());
        for (name, declared) in engine.columns {
            let class = match self.input.target_declared_class(declared.as_deref())? {
                TargetAnswer::Known(class) => class,
                TargetAnswer::Open => None,
            };
            columns.push(CatalogColumn {
                class,
                name,
                declared,
                computed: None,
                stored: false,
            });
        }
        Ok(columns)
    }

    /// A relation of the `sys::target` provider: its introspection of the
    /// target engine (`objects`, `columns`), in the relation's fixed
    /// heading, as the statement target's engine answers where the
    /// statement is compiled. A statement holding acts may change what that
    /// answers before the read: not built. A name the provider serves no
    /// relation by refuses, as a missing table does.
    pub(super) fn target_relation(&mut self, identifier: &QualifiedName, access: Option<&Access>) -> Result<RelId, Refusal> {
        let Some(relation) = TargetIntrospection::named(identifier.name.as_str()) else {
            return Err(refuse::table(&self.mention_spelled(identifier)));
        };
        if self.statement_acts {
            return Err(refuse::outside(&format!(
                "{} in a statement that holds acts: its rows are the target's catalog where the statement is compiled",
                relation.spelled()
            )));
        }
        // An open target has no rows yet: the heading stands, and the
        // bound elaboration supplies the target's own.
        let rows = match self.input.target_rows(relation)? {
            TargetAnswer::Known(Some(rows)) => rows,
            TargetAnswer::Known(None) => {
                return Err(refuse::target_unrealized(relation.spelled(), &self.input.target_family()));
            }
            TargetAnswer::Open => Vec::new(),
        };
        let header = relation.heading().iter().map(|n| HeaderSpec::Bind(Name::new(*n))).collect();
        let rows = rows
            .into_iter()
            .map(|row| row.into_iter().map(|value| self.b.constant(value)).collect())
            .collect();
        let rel = self.b.lit(header, rows, false, &self.switches)?;
        let access = self.access_spec(access, relation.heading().len())?;
        self.b.local_read(rel, access, &self.switches)
    }

    /// A target table function applied to its arguments, as `callee` names
    /// it. Its heading is the function's own, and its access is the one
    /// access law's: one slot per column the function delivers, by position.
    pub(super) fn function_term(
        &mut self,
        call: &FunctorCall,
        access: Option<&Access>,
        merge: MergeRequest,
        alias: Option<Name>,
        callee: TargetCallee,
    ) -> Result<Term, Refusal> {
        let name = self.input.callee_name(&call.callee).0;
        // A name the statement's blocks or formals claim, or the catalog
        // answers, is no target function: the selection's refusal stands.
        // The provider is not a schema: its call is spelled bare.
        if let TargetCallee::Open(unknown) = callee {
            if self.claimed_kind(&name).is_some() || self.formal_relation(&name).is_some() || self.refer(&name, None)?.is_some()
            {
                return Err(unknown);
            }
        }
        let engine = match self.input.engine_relation(name.as_str())? {
            Some(engine) => engine,
            // The connection asked serves no heading: the target's own
            // answer under a bound target, an assumed authority's under an
            // open one (where this refusal is not the statement's own). The
            // call still follows default transpilation, and a target
            // disagreement is the target's own runtime error (caveat emptor).
            // A complete listed pattern of distinct names declares the
            // heading the call publishes; a read with no such declaration
            // carries an opaque heading, which this middle does not
            // represent.
            None => {
                let declared: Option<Vec<Name>> = match access {
                    Some(Access::Slots(slots)) => slots
                        .iter()
                        .map(|slot| match slot {
                            Slot::Bind(binder) => Some(binder.name.clone()),
                            Slot::Anon | Slot::Reuse(_) | Slot::Constraint(_) => None,
                        })
                        .collect(),
                    _ => None,
                };
                match declared {
                    Some(names) if names.iter().enumerate().all(|(i, n)| !names[..i].contains(n)) => EngineRelation {
                        columns: names.into_iter().map(|n| (n, None)).collect(),
                    },
                    _ => {
                        return Err(refuse::outside(
                            "a table function the target serves no heading of, read without a pattern naming each of \
                             its columns once (an opaque heading)",
                        ))
                    }
                }
            }
        };
        if !matches!(merge, MergeRequest::None) {
            return Err(refuse::outside("a table function merged by name with the run"));
        }
        let columns = self.engine_columns(engine)?;
        let spec = self.access_spec(access, columns.len())?;
        let args = self.function_arguments(&call.arguments)?;
        let rel = self.b.function_read(name.clone(), args, columns, spec, &self.switches)?;
        Ok(call_term(rel, call, access, alias, name, Route::Plain, MergeRequest::None))
    }

    /// A table function's arguments: values, each where the call stands.
    fn function_arguments(&mut self, arguments: &CallArguments) -> Result<Vec<ExprId>, Refusal> {
        let mut out = Vec::new();
        match arguments {
            CallArguments::None => {}
            CallArguments::Scalar(args) => {
                for arg in args {
                    match arg {
                        ScalarArgument::Value(value) if !value.distinct => {
                            out.push(self.value(&value.value, CallPosition::Value)?)
                        }
                        _ => return Err(refuse::outside("a table function argument that is not a value")),
                    }
                }
            }
            CallArguments::HigherOrder(part) => {
                for member in part.members() {
                    match member {
                        HoArgument::Value(value) if !value.distinct => {
                            out.push(self.value(&value.value, CallPosition::Value)?)
                        }
                        _ => return Err(refuse::outside("a table function argument that is not a value")),
                    }
                }
            }
        }
        Ok(out)
    }
}
