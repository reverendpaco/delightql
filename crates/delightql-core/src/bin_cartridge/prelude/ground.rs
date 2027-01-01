// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `ground!()` pseudo-predicate implementation
//!
//! Syntax: `ground!(data_ns, lib_ns, new_ns_name)`
//!
//! Example: `ground!("data::production", "lib::analytics", "lib::analytics_prod")`
//!
//! ## Behavior
//!
//! 1. Validates all entities in `lib_ns` resolve against `data_ns` (strict/atomic)
//! 2. Creates a new namespace `new_ns_name` with `default_data_ns` = `data_ns`
//! 3. Copies all entities from `lib_ns` into the new namespace
//! 4. Entities in the new namespace are pre-grounded (no `^` operator needed)
//! 5. Returns a single-row status table

use crate::bin_cartridge::{
    BinEntity, EffectExecutable, EntityResult, EntitySignature, OutputSchema, Parameter,
};
use crate::diagnostic::DirectiveBinding;
use crate::enums::EntityType;
use crate::error::{DelightQLError, Result};
use crate::pipeline::asts::unresolved::*;

/// ground!() pseudo-predicate entity
pub struct GroundPredicate;

impl BinEntity for GroundPredicate {
    fn name(&self) -> &str {
        "ground!"
    }

    fn entity_type(&self) -> EntityType {
        EntityType::BinPseudoPredicate
    }

    fn signature(&self) -> EntitySignature {
        EntitySignature {
            parameters: vec![
                Parameter {
                    name: "data_ns".to_string(),
                    data_type: "String".to_string(),
                    _is_optional: false,
                },
                Parameter {
                    name: "lib_ns".to_string(),
                    data_type: "String".to_string(),
                    _is_optional: false,
                },
                Parameter {
                    name: "new_ns_name".to_string(),
                    data_type: "String".to_string(),
                    _is_optional: false,
                },
            ],
            // The receipt heading is the DESCRIPTOR's declaration
            // Core plus the descriptor's declared echoes.
            output_schema: OutputSchema::Relation(super::descriptor_receipt_schema("ground")),
        }
    }

    fn as_effect_executable(&self) -> Option<&dyn EffectExecutable> {
        Some(self)
    }
}

impl EffectExecutable for GroundPredicate {
    fn class(&self) -> crate::bin_cartridge::ExecutionClass {
        crate::bin_cartridge::ExecutionClass::Effect
    }

    fn execute(
        &self,
        arguments: &[DomainExpression],
        _alias: Option<String>,
        system: &mut crate::system::DelightQLSystem,
    ) -> Result<EntityResult> {
        if arguments.len() != 3 {
            return Err(DelightQLError::from(DirectiveBinding::Arity {
                message: format!(
                    "ground!() expects 3 arguments (data_ns, lib_ns, new_ns_name), got {}",
                    arguments.len()
                ),
            }));
        }

        let data_ns = extract_string_literal(&arguments[0], "data_ns")?;

        let data_ns = system.namespace_as_stored(&data_ns)?;
        let lib_ns = extract_string_literal(&arguments[1], "lib_ns")?;
        let lib_ns = system.namespace_as_stored(&lib_ns)?;
        let new_ns_name = extract_string_literal(&arguments[2], "new_ns_name")?;
        let new_ns_name = system.namespace_as_stored(&new_ns_name)?;

        if data_ns.is_empty() || lib_ns.is_empty() || new_ns_name.is_empty() {
            return Err(DelightQLError::from(DirectiveBinding::Value {
                message: "ground!() arguments cannot be empty".to_string(),
            }));
        }

        let _count = system.ground_namespace(&data_ns, &lib_ns, &new_ns_name)?;

        Ok(EntityResult::Receipt(super::descriptor_core_receipt(
            "ground",
            &[
                Some(data_ns.clone()),
                Some(lib_ns.clone()),
                Some(new_ns_name.clone()),
            ],
        )))
    }
}

/// Extract a string literal value from a DomainExpression
fn extract_string_literal(expr: &DomainExpression, arg_name: &str) -> Result<String> {
    match expr {
        DomainExpression::Application(FunctionApplication::Ground(LiteralValue::String(s))) => {
            Ok(s.clone())
        }
        _ => Err(DelightQLError::from(DirectiveBinding::Value {
            message: format!("ground!() {} must be a string literal", arg_name),
        })),
    }
}
