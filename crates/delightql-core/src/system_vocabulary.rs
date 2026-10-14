// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Target-neutral values exchanged between the compiler and a system host.

use crate::diagnostic::NamespaceName;
use crate::error::{DelightQLError, Result};

/// The user-selected target connection. Host implementations may add other
/// connections, but an unattributed query executes here.
pub(crate) const PRIMARY_CONNECTION_ID: i64 = 2;

/// The runtime database's own connection: the catalog, and the tables a
/// grounded library's companions create.
pub(crate) const BOOTSTRAP_CONNECTION_ID: i64 = 1;

#[derive(Debug, Clone)]
pub(crate) struct PhysicalRead {
    pub(crate) connection_id: i64,
    pub(crate) backend_schema: Option<String>,
}

/// A directive's receipt row as the act that produced it answers it:
/// `success`, `operation`, then the declared additions
/// — the flat echoes in their declared order, then each interior (`input`,
/// `returned`) with its heading and rows. The one owner of a receipt's
/// content: the prompt reads it as a relation, a consulted file's ledger as
/// a JSON object ([`DirectiveReceipt::json`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirectiveReceipt {
    pub(crate) operation: String,
    pub(crate) echoes: Vec<(String, Option<String>)>,
    pub(crate) interiors: Vec<ReceiptInterior>,
}

/// One interior addition of a receipt: its column, its heading, its rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReceiptInterior {
    pub(crate) column: String,
    pub(crate) heading: Vec<String>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
}

impl DirectiveReceipt {
    /// The row whole as a JSON object: `success`, `operation`, each flat
    /// echo, then each interior as an array of row objects.
    pub(crate) fn json(&self) -> String {
        let value = |value: &Option<String>| {
            value
                .as_ref()
                .map(|value| serde_json::to_string(value).expect("a receipt value serializes"))
                .unwrap_or_else(|| "null".to_string())
        };
        let key = |name: &str| serde_json::to_string(name).expect("a receipt column serializes");
        let mut members = vec![
            format!("{}:1", key("success")),
            format!("{}:{}", key("operation"), key(&self.operation)),
        ];
        members.extend(self.echoes.iter().map(|(name, v)| format!("{}:{}", key(name), value(v))));
        members.extend(self.interiors.iter().map(|interior| {
            let rows: Vec<String> = interior
                .rows
                .iter()
                .map(|row| {
                    let cells: Vec<String> =
                        interior.heading.iter().zip(row).map(|(name, v)| format!("{}:{}", key(name), value(v))).collect();
                    format!("{{{}}}", cells.join(","))
                })
                .collect();
            format!("{}:[{}]", key(&interior.column), rows.join(","))
        }));
        format!("{{{}}}", members.join(","))
    }
}

#[derive(Debug, Clone)]
pub(crate) enum LiminalRow {
    Directive(DirectiveReceipt),
    Define { entity: String },
    Goal { met: bool, goal: String },
}

impl LiminalRow {
    pub fn operation(&self) -> &str {
        match self {
            LiminalRow::Directive(receipt) => &receipt.operation,
            LiminalRow::Define { .. } => "DEFINE",
            LiminalRow::Goal { .. } => "GOAL",
        }
    }

    /// Every recorded form succeeded: an aborted load leaves no ledger.
    pub fn success(&self) -> i64 {
        1
    }

    /// The witness row's `met`; NULL for any other form.
    pub fn met(&self) -> Option<bool> {
        match self {
            LiminalRow::Goal { met, .. } => Some(*met),
            LiminalRow::Directive(_) | LiminalRow::Define { .. } => None,
        }
    }

    /// The witness row's `goal`; NULL for any other form.
    pub fn goal(&self) -> Option<&str> {
        match self {
            LiminalRow::Goal { goal, .. } => Some(goal),
            LiminalRow::Directive(_) | LiminalRow::Define { .. } => None,
        }
    }

    /// The defined entity's canonical spelling; NULL for any other form.
    pub fn name(&self) -> Option<&str> {
        match self {
            LiminalRow::Define { entity } => Some(entity),
            LiminalRow::Directive(_) | LiminalRow::Goal { .. } => None,
        }
    }

    /// A directive's own receipt row, whole, as a JSON object; NULL for a
    /// form, which has no receipt.
    pub fn receipt_json(&self) -> Option<String> {
        match self {
            LiminalRow::Directive(receipt) => Some(receipt.json()),
            LiminalRow::Define { .. } | LiminalRow::Goal { .. } => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ImprintMode {
    Strict,
    Replace,
}

/// Which live session an external registration binds its namespace to.
/// A registration opened a session of its own, or it binds another
/// schema of a session an earlier registration opened — the one child
/// `mount_tree!` opens for every schema of a database. Nothing else
/// shares a session: a mount reaching a resource another live session
/// already reaches is a second session, never that session's replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveSession {
    /// The registration's components hold a session this host now routes
    /// to under a connection id of its own.
    Opened,
    /// The components describe another schema of the session routed under
    /// this connection id; the routing map is left as that registration
    /// set it.
    SharedWith(i64),
}

impl ImprintMode {
    /// The directive this mode is the act of, as the user spells it.
    pub fn verb(self) -> &'static str {
        match self {
            ImprintMode::Strict => "imprint!",
            ImprintMode::Replace => "imprint_replace!",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadPhase {
    Parse,
    Consult,
}

#[derive(Debug)]
pub enum StdlibLoad {
    NotAModule,
    AlreadyLoaded,
    Loaded,
    Failed {
        phase: LoadPhase,
        error: DelightQLError,
    },
}

/// The source of the embedded module the manifest lists under a namespace,
/// by the fully qualified name its own row holds.
pub(crate) fn embedded_module(namespace_fq: &str) -> Option<&'static str> {
    crate::stdlib_manifest::STDLIB_MODULES
        .iter()
        .find(|(module, _)| *module == namespace_fq)
        .map(|(_, source)| *source)
}

pub(crate) fn builtin_registry() -> crate::bin_cartridge::registry::BinCartridgeRegistry {
    let mut registry = crate::bin_cartridge::registry::BinCartridgeRegistry::new();
    registry.register_cartridge(crate::bin_cartridge::prelude::create_prelude_cartridge());
    registry.register_cartridge(crate::bin_cartridge::predicates::create_predicates_cartridge());
    registry
}

/// Validate a user-authored namespace without consulting host state.
/// What a producer makes a namespace hold: authored definitions, or a
/// mounted database's tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Producer {
    Library,
    Data,
}

/// THE BACKING CONTRACT's placement law for a producer's target, beside the
/// name guard: `main` is always a leaf, so nothing is created beneath it;
/// authored definitions refuse in `main`; mounted tables refuse in `home`.
pub(crate) fn validate_producer_target(fq: &str, producer: Producer) -> Result<()> {
    let segments: Vec<&str> = fq.split("::").collect();
    let top = segments[0].to_ascii_lowercase();
    let refusal = match (top.as_str(), segments.len(), producer) {
        ("main", 1, Producer::Data) => return Ok(()),
        ("main", 1, Producer::Library) => format!(
            "cannot consult into '{fq}': 'main' is the session's data mount, and authored definitions refuse in it"
        ),
        ("main", _, _) => format!("cannot create namespace '{fq}': 'main' is always a leaf and holds no child namespace"),
        ("home", _, Producer::Data) => format!(
            "cannot mount '{fq}': 'home' holds authored definitions, and a mounted database's tables refuse in it"
        ),
        _ => return Ok(()),
    };
    Err(DelightQLError::from(NamespaceName::Reserved { message: refusal }))
}

pub(crate) fn validate_user_namespace_target(fq: &str) -> Result<()> {
    let segments: Vec<&str> = fq.split("::").collect();
    let top = segments[0];
    let top_lc = top.to_ascii_lowercase();

    if top_lc == "main" || (top_lc == "home" && segments.len() > 1) {
        return Ok(());
    }

    if (top_lc == "sys" || top_lc == "std") && segments.len() > 1 {
        return Err(DelightQLError::from(NamespaceName::SystemSubtree {
            message: format!(
                "cannot create namespace '{}': the '{}::' subtree is reserved for \
                 system machinery. Create your namespace at the top level (or under \
                 home::) instead.",
                fq, top_lc
            ),
        }));
    }

    if matches!(top_lc.as_str(), "sys" | "std" | "home") {
        return Err(DelightQLError::from(NamespaceName::Reserved {
            message: format!(
                "cannot create namespace '{}': '{}' is a reserved system name. \
                 Choose a different top-level name (to author scratch under home, \
                 write home::{}).",
                fq, top_lc, top_lc
            ),
        }));
    }

    if top_lc.starts_with("sys") || top_lc.starts_with("std") {
        return Err(DelightQLError::from(NamespaceName::Reserved {
            message: format!(
                "cannot create namespace '{}': the top-level name '{}' begins with a \
                 reserved system prefix (sys*/std*). Choose a name not beginning with \
                 sys or std (the prefix relaxes under home:: — home::{} is legal).",
                fq, top, top
            ),
        }));
    }

    Ok(())
}
