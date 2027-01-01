// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `consult_tree!()` pseudo-predicate implementation
//!
//! Syntax: `consult_tree!(dir_path, root_namespace)`
//!
//! Example: `consult_tree!("models/", "models")`
//!
//! Recursively walks a directory tree, discovers `.dql` files, and consults
//! each one into a namespace derived from the directory structure.
//!
//! Returns a single-row receipt whose `returned` interior lists the
//! consulted files (one interior row per file).

use crate::bin_cartridge::{
    BinEntity, EffectExecutable, EntityResult, EntitySignature, OutputSchema, Parameter,
};
use crate::diagnostic::{DirectiveBinding, Runtime};
use crate::enums::EntityType;
use crate::error::{DelightQLError, Result};
use crate::pipeline::asts::unresolved::*;
use std::path::Path;

/// consult_tree!() pseudo-predicate entity
pub struct ConsultTreePredicate;

impl BinEntity for ConsultTreePredicate {
    fn name(&self) -> &str {
        "consult_tree!"
    }

    fn entity_type(&self) -> EntityType {
        EntityType::BinPseudoPredicate
    }

    fn signature(&self) -> EntitySignature {
        EntitySignature {
            parameters: vec![
                Parameter {
                    name: "dir_path".to_string(),
                    data_type: "String".to_string(),
                    _is_optional: false,
                },
                Parameter {
                    name: "root_namespace".to_string(),
                    data_type: "String".to_string(),
                    _is_optional: false,
                },
            ],
            // The receipt heading is the DESCRIPTOR's declaration
            // Core + `path, namespace` echoes +
            // the `returned` tree of consulted files.
            output_schema: OutputSchema::Relation(super::descriptor_receipt_schema("consult_tree")),
        }
    }

    fn as_effect_executable(&self) -> Option<&dyn EffectExecutable> {
        Some(self)
    }
}

impl EffectExecutable for ConsultTreePredicate {
    fn class(&self) -> crate::bin_cartridge::ExecutionClass {
        crate::bin_cartridge::ExecutionClass::Effect
    }

    fn execute(
        &self,
        arguments: &[DomainExpression],
        _alias: Option<String>,
        system: &mut crate::system::DelightQLSystem,
    ) -> Result<EntityResult> {
        if arguments.len() != 2 {
            return Err(DelightQLError::from(DirectiveBinding::Arity {
                message: format!(
                    "consult_tree!() expects 2 arguments (dir_path, root_namespace), got {}",
                    arguments.len()
                ),
            }));
        }

        let dir_path = super::consult::extract_string_literal(&arguments[0], "dir_path")?;
        let root_namespace =
            super::consult::extract_string_literal(&arguments[1], "root_namespace")?;
        let root_namespace = system.namespace_as_stored(&root_namespace)?;
        let returned_rows = consult_tree_act(system, &dir_path, &root_namespace)?;

        Ok(EntityResult::Receipt(super::descriptor_tree_receipt(
            "consult_tree",
            &[Some(dir_path.clone()), Some(root_namespace.clone())],
            crate::pipeline::asts::effects::ReceiptPayload::ConsultedFiles.heading().unwrap_or_default(),
            &returned_rows,
        )))
    }
}

/// THE ACT: consult every `.dql` file under `dir_path`, each into its path's
/// namespace beneath `root_namespace`, and answer one row per consulted file
/// (`⟦path, namespace, definitions⟧`).
pub(crate) fn consult_tree_act(
    system: &mut crate::system::DelightQLSystem,
    dir_path: &str,
    root_namespace: &str,
) -> Result<Vec<Vec<Option<String>>>> {
    if root_namespace.is_empty() {
        return Err(DelightQLError::from(DirectiveBinding::Value {
            message: "consult_tree!() root_namespace cannot be empty".to_string(),
        }));
    }

    // A relative path resolves against the base directory in force; there is
    // no fallback to the process directory.
    let resolved_dir = system.resolve_path(dir_path)?;
    let dir = resolved_dir.as_path();
    if !dir.exists() || !dir.is_dir() {
        return Err(DelightQLError::from(Runtime::Io {
            message: format!(
                "consult_tree!() directory '{}' does not exist or is not a directory",
                dir_path
            ),
        }));
    }

    // Collect all .dql files recursively
    let mut dql_files = Vec::new();
    collect_dql_files(dir, &mut dql_files)?;
    dql_files.sort();

    // Consult each file: one reported row per consulted file.
    let mut returned_rows: Vec<Vec<Option<String>>> = Vec::new();
    for file_path in &dql_files {
        let relative = file_path.strip_prefix(dir).unwrap_or(file_path.as_path());
        let stem = relative
            .to_string_lossy()
            .strip_suffix(".dql")
            .unwrap_or(&relative.to_string_lossy())
            .to_string();
        let ns_suffix = stem.replace('/', "::");
        let namespace = format!("{}::{}", root_namespace, ns_suffix);

        let file_path_str = file_path.to_string_lossy().to_string();
        let count = super::consult::execute_consult(
            system,
            &file_path_str,
            &namespace,
            Some(root_namespace),
        )?;

        returned_rows.push(vec![
            Some(file_path_str),
            Some(namespace),
            Some(count.to_string()),
        ]);
    }

    if returned_rows.is_empty() {
        return Err(DelightQLError::from(Runtime::General {
            message: format!("consult_tree!() found no .dql files in '{}'", dir_path),
            details: "Empty directory tree".to_string(),
        }));
    }
    Ok(returned_rows)
}

/// Recursively collect all `.dql` files under a directory.
fn collect_dql_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        DelightQLError::from(Runtime::Io {
            message: format!(
                "consult_tree!() failed to read directory '{}': {}",
                dir.display(),
                e
            ),
        })
    })?;

    for entry in entries {
        let entry = entry.map_err(|e| {
            DelightQLError::from(Runtime::Io {
                message: format!("consult_tree!() directory entry error: {}", e),
            })
        })?;
        let path = entry.path();
        if path.is_dir() {
            collect_dql_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("dql") {
            out.push(path);
        }
    }

    Ok(())
}
