// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
/// DelightQL CLI library
///
/// Exposes shared modules for use by binary targets
// Core modules (always available)
pub mod args;
pub mod cli_surface;
pub mod client;
pub mod commands;
pub mod connection;
pub mod connection_factory;
pub mod embedded_db;
pub mod exec_ng;
pub mod file_inputs; // File input tracking with auto-numbering
pub mod man_scrub;
pub mod modifiers; // Modifier parsing for CSV/TSV files
pub mod output_format;
pub mod pipe_exec;
pub mod sanitize;
pub mod server;
pub mod util;
pub mod version_info;

// REPL module (only available with 'repl' feature)
#[cfg(feature = "repl")]
pub mod repl;
