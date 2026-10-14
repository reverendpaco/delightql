// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
// Danger Gate System
//
// Named safety boundaries that are OFF by default. Each gate is identified
// by a badge-form URI (e.g. "delightql-danger://semantics/min_multiplicity")
// and controls whether the compiler uses a safe or dangerous code path.
// Annotations and flags carry the bare hierarchy (their sigil declares
// the kind); canonical_danger_uri() normalizes.

use crate::diagnostic::{DelightQLError, Parse};

use super::asts::core::{DangerSpec, DangerState};

/// Known danger URIs, their default states, and whether CLI override is allowed.
///
/// Semantic dangers (those that change what operators mean) are inline-only.
/// Guardrail dangers (execution policy) may be overridden from the CLI.
const KNOWN_DANGERS: &[(&str, DangerState, bool)] = &[
    //                                          default           cli_overridable
    (
        "delightql-danger://semantics/min_multiplicity",
        DangerState::Off,
        false,
    ), // semantic — inline-only
];

/// The danger badge scheme's URI prefix.
pub const DANGER_URI_SCHEME: &str = "delightql-danger://";

/// Canonicalize a danger URI: bare hierarchy (annotation/flag sugar)
/// gains the badge scheme; badge forms pass through.
pub fn canonical_danger_uri(input: &str) -> String {
    if input.starts_with(DANGER_URI_SCHEME) {
        input.to_string()
    } else {
        format!("{DANGER_URI_SCHEME}{input}")
    }
}

/// Bare hierarchies of all known dangers (for teaching errors).
pub fn known_danger_hierarchies() -> Vec<&'static str> {
    KNOWN_DANGERS
        .iter()
        .map(|(uri, _, _)| uri.trim_start_matches(DANGER_URI_SCHEME))
        .collect()
}

/// Check whether a danger URI may be overridden from CLI flags.
/// Returns false for semantic dangers that must be specified inline.
pub fn is_cli_overridable(uri: &str) -> bool {
    KNOWN_DANGERS
        .iter()
        .find(|(known_uri, _, _)| *known_uri == uri)
        .map(|(_, _, cli)| *cli)
        .unwrap_or(false)
}

/// Parse a CLI `--danger hierarchy=STATE` argument into a validated
/// `DangerSpec`. Every failure is a loud teaching error: a `--danger`
/// that cannot take effect refuses, never no-ops — a silently ignored
/// safety flag is worse than no flag.
pub fn parse_cli_danger_spec(input: &str) -> crate::error::Result<DangerSpec> {
    let (hierarchy, state_text) = input.split_once('=').ok_or_else(|| {
        DelightQLError::from(Parse::DangerUnknown {
            message: format!("a danger override takes hierarchy=STATE, got '{input}'"),
        })
    })?;
    let uri = canonical_danger_uri(hierarchy.trim());

    if !KNOWN_DANGERS.iter().any(|(known, _, _)| *known == uri) {
        return Err(DelightQLError::from(Parse::DangerUnknown {
            message: format!(
                "unknown danger '{}'. Known dangers: {}",
                hierarchy.trim(),
                known_danger_hierarchies().join(", ")
            ),
        }));
    }

    if !is_cli_overridable(&uri) {
        return Err(DelightQLError::from(Parse::DangerUnknown {
            message: format!(
                "danger '{}' cannot be opened from the CLI: it changes what the \
                 query MEANS, so it must be visible in the query text — spell it \
                 inline: (~~danger://{}~~)",
                hierarchy.trim(),
                hierarchy.trim(),
            ),
        }));
    }

    let state = match state_text.trim().to_ascii_uppercase().as_str() {
        "ON" => DangerState::On,
        "OFF" => DangerState::Off,
        "ALLOW" => DangerState::Allow,
        other => match other.parse::<u8>() {
            Ok(n @ 1..=9) => DangerState::Severity(n),
            _ => {
                return Err(DelightQLError::from(Parse::DangerUnknown {
                    message: format!(
                        "--danger state must be ON, OFF, ALLOW, or a severity 1-9, \
                         got '{state_text}'"
                    ),
                }))
            }
        },
    };

    Ok(DangerSpec { uri, state })
}

#[cfg(test)]
mod cli_danger_spec_tests {
    use super::*;

    /// Every gate today changes what a query means, so none may be opened
    /// from outside the query text.
    #[test]
    fn no_gate_is_cli_overridable() {
        assert!(KNOWN_DANGERS.iter().all(|(_, _, cli)| !cli));
    }

    // The refusal must be LOUD — a silently ignored override spec is
    // the tempting regression.
    #[test]
    fn non_overridable_gate_refuses_with_inline_teaching() {
        let err = parse_cli_danger_spec("semantics/min_multiplicity=ON").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("inline"),
            "must teach the inline spelling: {msg}"
        );
        assert!(
            msg.contains("(~~danger://semantics/min_multiplicity~~)"),
            "{msg}"
        );
    }

    #[test]
    fn unknown_gate_lists_known_hierarchies() {
        let err = parse_cli_danger_spec("cardinality/typo=ON").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("semantics/min_multiplicity"), "{msg}");
    }

    #[test]
    fn missing_equals_refuses() {
        assert!(parse_cli_danger_spec("semantics/min_multiplicity").is_err());
    }
}

