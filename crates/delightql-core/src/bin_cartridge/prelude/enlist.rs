// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `enlist!()` pseudo-predicate implementation
//!
//! Syntax: `enlist!(namespace_path)`
//!
//! Example: `enlist!("mfg")`
//!
//! ## Behavior
//!
//! 1. Looks up the namespace in the bootstrap database
//! 2. Creates an enlisted_namespace record (enables unqualified entity resolution)
//! 3. Returns a single-row result table indicating success

use crate::bin_cartridge::{
    BinEntity, EffectExecutable, EntityResult, EntitySignature, OutputSchema, Parameter,
};
use crate::diagnostic::DirectiveBinding;
use crate::enums::EntityType;
use crate::error::{DelightQLError, Result};
use crate::pipeline::asts::unresolved::*;

/// enlist!() pseudo-predicate entity
pub struct EnlistPredicate;

impl BinEntity for EnlistPredicate {
    fn name(&self) -> &str {
        "enlist!"
    }

    fn entity_type(&self) -> EntityType {
        EntityType::BinPseudoPredicate
    }

    fn signature(&self) -> EntitySignature {
        EntitySignature {
            parameters: vec![Parameter {
                name: "namespace".to_string(),
                data_type: "String".to_string(),
                _is_optional: false,
            }],
            // The receipt heading is the DESCRIPTOR's declaration
            // Core plus the descriptor's declared echoes.
            output_schema: OutputSchema::Relation(super::descriptor_receipt_schema("enlist")),
        }
    }

    fn as_effect_executable(&self) -> Option<&dyn EffectExecutable> {
        Some(self)
    }
}

impl EffectExecutable for EnlistPredicate {
    fn class(&self) -> crate::bin_cartridge::ExecutionClass {
        crate::bin_cartridge::ExecutionClass::Effect
    }

    fn execute(
        &self,
        arguments: &[DomainExpression],
        _alias: Option<String>,
        system: &mut crate::system::DelightQLSystem,
    ) -> Result<EntityResult> {
        if arguments.len() != 1 {
            return Err(DelightQLError::from(DirectiveBinding::Arity {
    message: format!(
                    "enlist!() expects exactly 1 argument (namespace), got {}. Use alias!() for namespace shortcuts.",
                    arguments.len()
                ),
}));
        }

        let namespace = extract_string_literal(&arguments[0], "namespace")?;

        let namespace = system.namespace_as_stored(&namespace)?;

        if namespace.is_empty() {
            return Err(DelightQLError::from(DirectiveBinding::Value {
                message: "enlist!() namespace cannot be empty".to_string(),
            }));
        }

        // Execute the side effect - delegate to system. Propagate the original
        // error unchanged (as ground!() does) so its badge survives — e.g. the
        // imprint/blueprint/inert refusal when enlisting an archived blueprint.
        // Re-wrapping as a generic runtime error would erase the URI the
        // whole error family exists to carry.
        system.enlist_namespace(&namespace)?;

        Ok(EntityResult::Receipt(receipt(&namespace)))
    }
}

/// `enlist!`'s receipt: the `input` echo of the namespace it enlisted; it
/// names no destination (`into` NULL).
pub(crate) fn receipt(namespace: &str) -> crate::system::DirectiveReceipt {
    super::input_receipt_result("enlist!", &["namespace", "into"], &[vec![Some(namespace.to_string()), None]])
}

/// Extract a string literal from a domain expression
///
/// Returns an error if the expression is not a string literal.
fn extract_string_literal(expr: &DomainExpression, param_name: &str) -> Result<String> {
    match expr {
        DomainExpression::Application(FunctionApplication::Ground(LiteralValue::String(s))) => {
            Ok(s.clone())
        }
        _ => Err(DelightQLError::from(DirectiveBinding::Value {
            message: format!(
                "enlist!() expects '{}' to be a string literal, got: {:?}",
                param_name, expr
            ),
        })),
    }
}
