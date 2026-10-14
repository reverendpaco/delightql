// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Prelude Cartridge - Built-in pseudo-predicates
//!
//! This cartridge provides the core pseudo-predicates that are available
//! by default in all DelightQL sessions:
//!
//! - `mount!(db_path, namespace)` - Mount a database
//! - `enlist!(namespace)` - Enable unqualified access to namespace entities
//! - `delist!(namespace)` - Remove unqualified access to namespace entities
//! - `run!(file_path)` - Execute queries from a file
//!
//! It also carries the SQL-interoperability sigma predicates `sql_eq` and
//! `sql_ne`: the target's own three-valued comparison, distinct from
//! DelightQL's null-safe `=` / `!=`.
//!
//! The prelude cartridge is registered in the `std::prelude` namespace
//! and is marked as universal, making these predicates available everywhere
//! without needing an explicit `enlist!()`.

mod alias;
mod compile;
pub(crate) mod consult;
pub(crate) mod consult_tree;
mod delist;
mod doc;
mod enlist;
mod explain_run;
mod ground;
pub(crate) mod imprint;
mod mount;
mod mount_new;
pub(crate) mod mount_tree;
mod reconsult;
mod refresh;
mod retract;
mod run;
mod sql_comparison;
mod unconsult;
mod unmount;

pub use alias::AliasPredicate;
pub use compile::CompilePredicate;
pub use consult::ConsultPredicate;
pub use consult_tree::ConsultTreePredicate;
pub use delist::DelistPredicate;
pub use doc::DocPredicate;
pub use enlist::EnlistPredicate;
pub use explain_run::ExplainRunPredicate;
pub use ground::GroundPredicate;
pub use imprint::{ImprintPredicate, ImprintReplacePredicate};
pub use mount::MountPredicate;
pub use mount_new::MountNewPredicate;
pub use mount_tree::MountTreePredicate;
pub use reconsult::ReconsultPredicate;
pub use refresh::RefreshPredicate;
pub use retract::RetractPredicate;
pub use run::{RunNamespacePredicate, RunPredicate};
pub(crate) use sql_comparison::strict_comparison_operands;
pub use sql_comparison::{SqlEqPredicate, SqlNePredicate};
pub use unconsult::UnconsultPredicate;
pub use unmount::UnmountPredicate;

use super::{BinCartridge, BinCartridgeMetadata, BinEntity};
use crate::enums::Language;
use crate::system::{DirectiveReceipt, ReceiptInterior};
use crate::pipeline::asts::unresolved::*;
use std::sync::Arc;

/// The prelude's private admission to combine the unresolved rows returned by
/// its pure compile executable. It is not a general anonymous-relation
/// extraction capability; only the prelude result accumulator can construct
/// it.
pub(crate) struct CompileResultCombinationAuthority {
    _private: (),
}

fn compile_result_combination_authority() -> CompileResultCombinationAuthority {
    CompileResultCombinationAuthority { _private: () }
}

/// The only product that authorizes an anonymous receipt to avoid ordinary
/// bare-header reuse. Its constructor lives with the receipt authority, and
/// the value remains attached to the relation after construction, so a
/// different Core producer cannot claim receipt isolation by choosing a flag
/// or by re-pairing the value with another table.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReceiptIsolation(());

impl ReceiptIsolation {
    fn new() -> Self {
        Self(())
    }
}

impl crate::lispy::ToLispy for ReceiptIsolation {
    fn to_lispy(&self) -> String {
        "receipt_isolation".to_string()
    }
}

/// The descriptor-declared receipt heading for a built-in directive
/// Descriptor authority: entities' `output_schema`
/// calls THIS instead of hand-copying columns, so the descriptor is the
/// source and there is no second authority to drift.
pub(crate) fn descriptor_receipt_schema(bare_name: &str) -> Vec<(String, String)> {
    crate::pipeline::asts::effects::descriptor(bare_name)
        .unwrap_or_else(|| panic!("no directive descriptor for '{bare_name}'"))
        .receipt_columns()
}

/// Build a directive's CORE receipt FROM its descriptor: the echo
/// column NAMES come from the descriptor's declared
/// `receipt_echoes`; the caller supplies only the VALUES, in ledger
/// order. An arity mismatch is an internal invariant violation — the
/// entity and its descriptor disagree — and panics rather than shipping
/// a receipt the declared heading disowns.
pub(crate) fn descriptor_core_receipt(bare_name: &str, values: &[Option<String>]) -> DirectiveReceipt {
    let desc = crate::pipeline::asts::effects::descriptor(bare_name)
        .unwrap_or_else(|| panic!("no directive descriptor for '{bare_name}'"));
    assert_eq!(
        desc.receipt_echoes.len(),
        values.len(),
        "'{bare_name}!': echo values disagree with the descriptor's declared echoes"
    );
    DirectiveReceipt {
        operation: format!("{bare_name}!"),
        echoes: desc.receipt_echoes.iter().zip(values).map(|(e, v)| (e.name.to_string(), v.clone())).collect(),
        interiors: Vec::new(),
    }
}

/// A receipt as the prompt reads it: the relation its row is, under the
/// authored `alias` when the call names one.
pub(crate) fn receipt_form(receipt: &DirectiveReceipt, alias: Option<String>) -> GroundForm {
    let echoes: Vec<(&str, Option<String>)> = receipt.echoes.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
    if receipt.interiors.is_empty() {
        return core_receipt_result(&receipt.operation, &echoes, alias);
    }
    let headings: Vec<Vec<&str>> =
        receipt.interiors.iter().map(|i| i.heading.iter().map(String::as_str).collect()).collect();
    let interiors: Vec<(&str, &[&str], &[Vec<Option<String>>])> = receipt
        .interiors
        .iter()
        .zip(&headings)
        .map(|(i, heading)| (i.column.as_str(), heading.as_slice(), i.rows.as_slice()))
        .collect();
    receipt_with_interiors(&receipt.operation, &echoes, &interiors, alias)
}

/// One interior addition from its heading and rows.
fn interior(column: &str, heading: &[&str], rows: &[Vec<Option<String>>]) -> ReceiptInterior {
    ReceiptInterior {
        column: column.to_string(),
        heading: heading.iter().map(|h| h.to_string()).collect(),
        rows: rows.to_vec(),
    }
}

/// A CORE receipt with flat scalar echoes: one row —
/// `(success, operation, <declared echo columns>)`. The echoes are the
/// directive's declared additions; an optional echo is present with NULL.
/// Reached through `receipt_form`.
fn core_receipt_result(
    operation: &str,
    echoes: &[(&str, Option<String>)],
    alias: Option<String>,
) -> GroundForm {
    let mut headers = vec![
        DomainExpression::lvar_builder("success".to_string()).build(),
        DomainExpression::lvar_builder("operation".to_string()).build(),
    ];
    headers.extend(
        echoes
            .iter()
            .map(|(name, _)| DomainExpression::lvar_builder(name.to_string()).build()),
    );
    let mut values = vec![
        DomainExpression::Application(FunctionApplication::Ground(LiteralValue::integer(1))),
        DomainExpression::Application(FunctionApplication::Ground(LiteralValue::String(
            operation.to_string(),
        ))),
    ];
    values.extend(echoes.iter().map(|(_, v)| {
        DomainExpression::Application(FunctionApplication::Ground(match v {
            Some(s) => LiteralValue::String(s.clone()),
            None => LiteralValue::Null,
        }))
    }));
    // A generated receipt is an independent act, even when it sits beside
    // another receipt. The compiler-owned name policy isolates its heading
    // without inventing a public qualifier. An authored alias remains the
    // only name that crosses the boundary.
    let table = AnonTable::from_values(Some(headers), vec![values])
        .expect("an effect receipt has one nonempty row");
    GroundForm::Literal(match alias {
        Some(alias) => AnonRelation::authored_receipt(table, alias.into(), ReceiptIsolation::new()),
        None => AnonRelation::receipt(table, ReceiptIsolation::new()),
    })
}

/// A receipt carrying `input` and `returned` interiors: one row
/// `(success, operation, input, returned)` where `input` is the faithful
/// interior echo of the lifted argument table and `returned` carries the
/// directive's produced result.
pub(crate) fn interior_receipt_result(
    operation: &str,
    input_heading: &[&str],
    input_rows: &[Vec<Option<String>>],
    returned_heading: &[&str],
    returned_rows: &[Vec<Option<String>>],
) -> DirectiveReceipt {
    DirectiveReceipt {
        operation: operation.to_string(),
        echoes: Vec::new(),
        interiors: vec![
            interior("input", input_heading, input_rows),
            interior("returned", returned_heading, returned_rows),
        ],
    }
}

/// A descriptor-driven receipt with flat echoes AND a `returned`
/// packaged payload (the tree directives): echo
/// NAMES come from the descriptor's declared `receipt_echoes`; the
/// caller supplies echo VALUES in ledger order plus the payload's
/// heading and rows (one interior row per member of the produced
/// collection; no rows is the empty `[]`).
pub(crate) fn descriptor_tree_receipt(
    bare_name: &str,
    echo_values: &[Option<String>],
    returned_heading: &[&str],
    returned_rows: &[Vec<Option<String>>],
) -> DirectiveReceipt {
    let desc = crate::pipeline::asts::effects::descriptor(bare_name)
        .unwrap_or_else(|| panic!("no directive descriptor for '{bare_name}'"));
    assert!(
        desc.receipt_payload != crate::pipeline::asts::effects::ReceiptPayload::None,
        "'{bare_name}!': a tree receipt requires a declared `returned` payload"
    );
    assert_eq!(
        desc.receipt_echoes.len(),
        echo_values.len(),
        "'{bare_name}!': echo values disagree with the descriptor's declared echoes"
    );
    DirectiveReceipt {
        operation: format!("{bare_name}!"),
        echoes: desc.receipt_echoes.iter().zip(echo_values).map(|(e, v)| (e.name.to_string(), v.clone())).collect(),
        interiors: vec![interior("returned", returned_heading, returned_rows)],
    }
}

/// A receipt whose only declared addition is the interior `input` echo
/// `(success, operation, input)` — the shape of a
/// payload-free directive that takes a lifted argument relation (doc!).
pub(crate) fn input_receipt_result(
    operation: &str,
    input_heading: &[&str],
    input_rows: &[Vec<Option<String>>],
) -> DirectiveReceipt {
    DirectiveReceipt {
        operation: operation.to_string(),
        echoes: Vec::new(),
        interiors: vec![interior("input", input_heading, input_rows)],
    }
}

/// The receipt is CONSTRUCTED through the ordinary operators — one
/// packaging per declared interior (`~> {*} as input` / `as returned`,
/// each holding every row supplied) joined, widened with the guaranteed
/// core, reordered — so the resolver derives the interior schemas and
/// drill/narrow/brace release work with no receipt-special machinery.
/// The whole construction is wrapped in an inner relation so it splices
/// wherever a Relation sits.
fn receipt_with_interiors(
    operation: &str,
    echoes: &[(&str, Option<String>)],
    interiors: &[(&str, &[&str], &[Vec<Option<String>>])],
    alias: Option<String>,
) -> GroundForm {
    use crate::pipeline::asts::core::expressions::relational::InnerRelationPattern;
    use crate::pipeline::asts::core::metadata::NamespacePath;
    use crate::pipeline::asts::core::specs::{OneOut, OutItem};
    use crate::pipeline::asts::core::FunctionApplication;
    use crate::pipeline::asts::core::{Glob, GroundForm, Spread, Step};
    use crate::pipeline::asts::package::{host_rows, package};

    let pipe = |source: Chain, operator: PipeOp| {
        source.then(Step::authored(Continuation::Pipe {
            operator: operator,
            named: None,
        }))
    };

    // One-row packagings (one per declared interior) cross-join left to
    // right; each holds exactly the rows the host supplied.
    let mut groups = interiors
        .iter()
        .map(|(col, heading, rows)| package(host_rows(heading, rows), col));
    let mut joined = groups.next().expect("at least one declared interior");
    for right in groups {
        joined = joined.then(Step::authored(Continuation::Member {
            rhs: right,
            correlation: None,
            join: crate::pipeline::asts::core::JoinRoles::REQUIRED,
        }));
    }
    let named = |expr, naming: delightql_types::SqlIdentifier| {
        OutItem::One(OneOut::authored(expr, Some(naming)))
    };
    let mut widening = vec![
        OutItem::Many(Spread::Glob(Glob::whole())),
        named(
            DomainExpression::Application(FunctionApplication::Ground(LiteralValue::integer(1))),
            "success".into(),
        ),
        named(
            DomainExpression::Application(FunctionApplication::Ground(LiteralValue::String(
                operation.to_string(),
            ))),
            "operation".into(),
        ),
    ];
    // Flat echoes widen exactly like the core (an optional echo is a
    // NULL literal), so the ledger order below can place them between
    // the core and the interiors.
    widening.extend(echoes.iter().map(|(name, v)| {
        named(
            DomainExpression::Application(FunctionApplication::Ground(match v {
                Some(s) => LiteralValue::String(s.clone()),
                None => LiteralValue::Null,
            })),
            (*name).into(),
        )
    }));
    // The receipt projection always carries `success` and `operation`.
    let widening = crate::pipeline::asts::vocabulary::Vec1::try_from_vec(widening)
        .expect("the receipt projection carries success and operation");
    let widened = pipe(joined, PipeOp::Project(widening));
    let order: Vec<&str> = ["success", "operation"]
        .into_iter()
        .chain(echoes.iter().map(|(name, _)| *name))
        .chain(interiors.iter().map(|(col, _, _)| *col))
        .collect();
    let ordered = pipe(
        widened,
        PipeOp::Project(
            crate::pipeline::asts::vocabulary::Vec1::try_from_vec(
                order
                    .iter()
                    .map(|n| {
                        OutItem::one(OneOut::authored(
                            DomainExpression::lvar_builder(n.to_string()).build(),
                            None,
                        ))
                    })
                    .collect(),
            )
            .expect("the receipt ordering names success and operation"),
        ),
    );

    let identifier = alias
        .as_deref()
        .unwrap_or_else(|| operation.trim_end_matches('!'));
    GroundForm::Reference(Relation::InnerRelation {
        pattern: InnerRelationPattern::Indeterminate {
            identifier: crate::pipeline::asts::core::expressions::helpers::QualifiedName {
                namespace_path: NamespacePath::empty(),
                name: identifier.into(),
            },
            subquery: Box::new(ordered),
        },
        alias: alias.map(Into::into),
    })
}

/// Prelude cartridge - provides core pseudo-predicates
pub struct PreludeCartridge;

impl BinCartridge for PreludeCartridge {
    fn metadata(&self) -> BinCartridgeMetadata {
        BinCartridgeMetadata {
            source_uri: "bootstrap://prelude".to_string(),
            namespace_path: "std::prelude".to_string(),
            is_universal: true, // Available everywhere without enlist
            language: Language::DqlStandard,
            _description: Some("Built-in pseudo-predicates for state manipulation".to_string()),
        }
    }

    fn entities(&self) -> Vec<Arc<dyn BinEntity>> {
        // REALIZATION CONSUMES THE CLOSED IDENTITY: the directive entities
        // are derived from the one declaration, and construction asserts
        // that each realization site agrees with its declared realization
        // and its descriptor — drift is loud in every run, not in one test.
        let mut entities: Vec<Arc<dyn BinEntity>> = Vec::new();
        for kind in crate::pipeline::asts::effects::DirectiveKind::ALL {
            let descriptor = kind.descriptor();
            use crate::pipeline::asts::effects::DirectiveRealization;
            match (directive_realization(*kind), descriptor.realization) {
                (Some(entity), DirectiveRealization::Entity) => {
                    assert_directive_entity_agrees(descriptor, entity.as_ref());
                    entities.push(entity);
                }
                (
                    None,
                    DirectiveRealization::SyntaxPipeTerminal | DirectiveRealization::LiminalOnly,
                ) => {}
                (Some(_), realization) => panic!(
                    "directive '{}' supplies an entity its declared realization \
                     ({realization:?}) does not admit",
                    descriptor.name
                ),
                (None, DirectiveRealization::Entity) => panic!(
                    "directive '{}' declares Entity realization but supplies no entity",
                    descriptor.name
                ),
            }
        }
        // The prelude's NON-directive entities: catalog identities of their
        // own (`sys::execution`), never part of the directive universe.
        entities.push(Arc::new(CompilePredicate) as Arc<dyn BinEntity>);
        entities.push(Arc::new(ExplainRunPredicate) as Arc<dyn BinEntity>);
        // The prelude's sigma predicates: universal bare names, and the
        // qualified `std::prelude.sql_eq` identity a local shadow cannot
        // displace.
        entities.push(Arc::new(SqlEqPredicate) as Arc<dyn BinEntity>);
        entities.push(Arc::new(SqlNePredicate) as Arc<dyn BinEntity>);
        entities
    }
}

/// One realization site per declared directive, exhaustive over the closed
/// kind: adding a declaration forces an answer HERE at compile time. `None`
/// answers for the syntax-terminal and liminal-only realizations —
/// `entities()` refuses a `None` whose declaration says Entity, so an
/// unanswered realization cannot ship as an accidental absence.
fn directive_realization(
    kind: crate::pipeline::asts::effects::DirectiveKind,
) -> Option<Arc<dyn BinEntity>> {
    use crate::pipeline::asts::effects::DirectiveKind as K;
    match kind {
        K::Consult => Some(Arc::new(ConsultPredicate)),
        K::ConsultTree => Some(Arc::new(ConsultTreePredicate)),
        K::Reconsult => Some(Arc::new(ReconsultPredicate)),
        K::Unconsult => Some(Arc::new(UnconsultPredicate)),
        K::Mount => Some(Arc::new(MountPredicate)),
        K::MountNew => Some(Arc::new(MountNewPredicate)),
        K::MountTree => Some(Arc::new(MountTreePredicate)),
        K::Unmount => Some(Arc::new(UnmountPredicate)),
        K::Refresh => Some(Arc::new(RefreshPredicate)),
        K::Ground => Some(Arc::new(GroundPredicate)),
        K::Enlist => Some(Arc::new(EnlistPredicate)),
        K::Delist => Some(Arc::new(DelistPredicate)),
        K::Retract => Some(Arc::new(RetractPredicate)),
        K::Alias => Some(Arc::new(AliasPredicate)),
        K::Doc => Some(Arc::new(DocPredicate)),
        K::Imprint => Some(Arc::new(ImprintPredicate)),
        K::ImprintReplace => Some(Arc::new(ImprintReplacePredicate)),
        K::Run => Some(Arc::new(RunPredicate)),
        K::RunNamespace => Some(Arc::new(RunNamespacePredicate)),
        // Identity without an entity: the realization is a syntax terminal
        // or the liminal space, and the declaration says which.
        K::Expose
        | K::TempTable
        | K::Table
        | K::TempView
        | K::Insert
        | K::Update
        | K::Delete
        | K::Exit
        | K::Abort
        | K::Assert
        | K::Returning
        | K::ReturningOther
        | K::Stdout => None,
    }
}

/// The construction-time agreement fence: an Entity-realized directive's
/// entity must carry the declared identity — the bang name, the
/// descriptor's parameters (names, arity, optionality), and the
/// descriptor's receipt columns as its output schema. Disagreement is a
/// construction bug and panics where the cartridge is built.
fn assert_directive_entity_agrees(
    descriptor: &crate::pipeline::asts::effects::DirectiveDescriptor,
    entity: &dyn BinEntity,
) {
    let name = descriptor.name;
    assert_eq!(
        entity.name(),
        format!("{name}!"),
        "directive '{name}': entity name disagrees with the declaration"
    );
    assert_eq!(
        entity.entity_type(),
        crate::enums::EntityType::BinPseudoPredicate,
        "directive '{name}': an Entity-realized directive is a BinPseudoPredicate"
    );
    let signature = entity.signature();
    assert_eq!(
        signature.parameters.len(),
        descriptor.params.len(),
        "directive '{name}': entity arity disagrees with the descriptor"
    );
    for (entity_param, declared) in signature.parameters.iter().zip(descriptor.params.iter()) {
        assert_eq!(
            entity_param.name, declared.name,
            "directive '{name}': parameter name drift"
        );
        assert_eq!(
            entity_param._is_optional, declared.optional,
            "directive '{name}': parameter optionality drift"
        );
    }
    let crate::bin_cartridge::OutputSchema::Relation(columns) = signature.output_schema else {
        panic!("directive '{name}': directive entities declare Relation schemas");
    };
    assert_eq!(
        columns,
        descriptor.receipt_columns(),
        "directive '{name}': the output schema must BE the descriptor's receipt columns"
    );
}

/// Create a prelude cartridge instance
pub fn create_prelude_cartridge() -> Arc<dyn BinCartridge> {
    Arc::new(PreludeCartridge)
}

#[cfg(test)]
mod descriptor_agreement {
    //! The authoritative-descriptor pins.
    //! The descriptor table is the single authority; entity-local metadata
    //! must AGREE with it, and these tests are what makes drift impossible
    //! rather than merely discouraged.

    use super::*;
    use crate::enums::EntityType;
    use crate::pipeline::asts::effects::{
        directive_category, is_liminal_eligible, DirectiveCategory, DirectiveRealization,
        DIRECTIVE_DESCRIPTORS,
    };

    #[test]
    fn the_declaration_carries_the_ruled_category_counts() {
        assert_eq!(DIRECTIVE_DESCRIPTORS.len(), 32);
        let mut names: Vec<&str> = DIRECTIVE_DESCRIPTORS.iter().map(|d| d.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), 32, "descriptor names must be unique");

        let count = |want: fn(&DirectiveCategory) -> bool| {
            DIRECTIVE_DESCRIPTORS
                .iter()
                .filter(|d| want(&d.category))
                .count()
        };
        assert_eq!(count(|c| matches!(c, DirectiveCategory::Session)), 16);
        assert_eq!(count(|c| matches!(c, DirectiveCategory::Ddl)), 5);
        assert_eq!(count(|c| matches!(c, DirectiveCategory::Dml(_))), 3);
        assert_eq!(count(|c| matches!(c, DirectiveCategory::Execution)), 2);
        assert_eq!(count(|c| matches!(c, DirectiveCategory::Utility)), 6);
    }

    #[test]
    fn liminal_eligibility_is_exactly_the_session_category() {
        for d in DIRECTIVE_DESCRIPTORS {
            assert_eq!(
                is_liminal_eligible(d.name),
                d.category == DirectiveCategory::Session,
                "{}",
                d.name
            );
        }
        assert!(!is_liminal_eligible("some_user_rule"));
        assert_eq!(directive_category("no_such"), DirectiveCategory::User);
    }

    #[test]
    fn construction_runs_the_agreement_fences() {
        // entities() asserts entity/descriptor agreement at construction —
        // name, type, arity, parameter names/optionality, output schema —
        // so building the cartridge IS the check, in every run rather than
        // in one test.
        let built = PreludeCartridge.entities();
        let directive_entities = built
            .iter()
            .filter(|e| e.entity_type() == EntityType::BinPseudoPredicate)
            .count();
        let declared_entities = DIRECTIVE_DESCRIPTORS
            .iter()
            .filter(|d| d.realization == DirectiveRealization::Entity)
            .count();
        assert_eq!(directive_entities, declared_entities);
    }

    #[test]
    fn declared_echoes_are_unique_and_never_shadow_core_or_interior_columns() {
        for d in DIRECTIVE_DESCRIPTORS {
            let mut seen = std::collections::HashSet::new();
            for e in d.receipt_echoes {
                assert!(
                    !matches!(e.name, "success" | "operation" | "input" | "returned"),
                    "'{}': echo '{}' shadows a core/interior column",
                    d.name,
                    e.name
                );
                assert!(
                    seen.insert(e.name),
                    "'{}': duplicate echo '{}'",
                    d.name,
                    e.name
                );
            }
        }
    }

    #[test]
    fn interior_additions_are_declared_where_shipped() {
        // consult!'s descriptor declares both interior additions where
        // the entity ships them.
        use crate::pipeline::asts::effects::{descriptor, ReceiptPayload};
        let consult = descriptor("consult").unwrap();
        assert_eq!(consult.receipt_input_echo, &["path", "namespace"]);
        assert_eq!(consult.receipt_payload, ReceiptPayload::Namespaces);
        let doc = descriptor("doc").unwrap();
        assert!(doc.receipt_input_echo.is_empty());
        assert_eq!(doc.receipt_payload, ReceiptPayload::None);
    }

    #[test]
    fn compile_identity_is_qualified_only() {
        let mut registry = crate::bin_cartridge::registry::BinCartridgeRegistry::new();
        registry.register_cartridge(create_prelude_cartridge());
        // Qualified identity resolves...
        assert!(registry
            .lookup_qualified_entity(&["sys", "execution"], "compile")
            .is_some());
        // ...unqualified visibility refuses (sys::execution is not universal)...
        assert!(registry.lookup_entity("compile").is_none());
        // ...and a single-string sys::execution.compile name is not resolvable.
        assert!(registry.lookup_entity("sys::execution.compile").is_none());
        // The prelude namespace does NOT own compile.
        assert!(registry
            .lookup_qualified_entity(&["std", "prelude"], "compile")
            .is_none());
        // While ordinary prelude directives resolve both ways.
        assert!(registry.lookup_entity("enlist!").is_some());
        assert!(registry
            .lookup_qualified_entity(&["std", "prelude"], "enlist!")
            .is_some());
    }
}

#[cfg(test)]
mod receipt_name_policy {
    use super::*;

    #[test]
    fn generated_receipts_are_isolated_and_only_authored_aliases_are_public() {
        let generated = receipt_form(&descriptor_core_receipt("alias", &[None, None]), None);
        let GroundForm::Literal(generated) = generated else {
            panic!("a core receipt must be an anonymous relation literal");
        };
        assert!(generated.is_receipt_isolated());
        assert!(generated.table().is_none());
        let renamed = generated.set_authored_name("receipt".into());
        assert!(renamed.is_receipt_isolated());
        assert!(renamed.has_authored_name());
        assert!(renamed.table().is_none());

        let authored = receipt_form(&descriptor_core_receipt("alias", &[None, None]), Some("alias".to_string()));
        let GroundForm::Literal(authored) = authored else {
            panic!("an authored receipt must be an anonymous relation literal");
        };
        assert!(authored.has_authored_name());
        assert!(authored.is_receipt_isolated());
        assert!(authored.table().is_none());
    }
}
