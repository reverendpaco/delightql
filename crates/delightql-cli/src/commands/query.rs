// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Query command handler — plumbing layer.
//!
//! Creates connections, handles, and sessions. Passes the session to exec_ng.
//! Like listener.rs is plumbing for handler.rs.

use crate::args::{self, CliArgs, Command};
use crate::output_format::OutputFormat;
use crate::{connection, exec_ng};
use anyhow::Result;
use std::io::{self, IsTerminal, Read};
use std::path::Path;

fn check_database_exists(db_path: &str, create_db: bool) -> Result<()> {
    // URI schemes are not files; their reachability (or refusal, for
    // unsupported schemes) is handled by the connection path — never by
    // file existence, and never by --create-db.
    if delightql_fatboy_relay::looks_like_uri(db_path) {
        return Ok(());
    }
    if !create_db && !Path::new(db_path).exists() {
        anyhow::bail!(
            "Database file '{}' does not exist. Use --create-db to create it.",
            db_path
        );
    }
    Ok(())
}

/// A plain-file `--db` target is CREATE intent when `--create-db`
/// is set and the path is missing or a 0-byte stub: the primary mount then
/// routes through `mount_new!` (which materializes a VALID empty database)
/// rather than the attach-only `mount!` (`mount!`
/// rejects missing/empty/invalid files). An
/// existing non-empty database, or any URI, keeps `mount!`.
/// Pinned by tests/mount_validation.rs::create_db_creates_and_works.
fn wants_provision(db_path: &str, create_db: bool) -> bool {
    if !create_db || delightql_fatboy_relay::looks_like_uri(db_path) {
        return false;
    }
    match std::fs::metadata(db_path) {
        Ok(m) => m.len() == 0, // 0-byte stub → provision
        Err(_) => true,        // missing → provision
    }
}

fn make_connection(
    db_path: &Option<String>,
    create_db: bool,
    via: Option<&str>,
) -> Result<connection::ConnectionManager> {
    if let Some(ref path) = db_path {
        check_database_exists(path, create_db)?;
        Ok(connection::ConnectionManager::open(path, via)?)
    } else {
        Ok(connection::ConnectionManager::new_memory()?)
    }
}

/// Execute a query string on the road its `--to` chooses (exec_ng owns the
/// choice). The one-shot road is the console: mid-run `stdout!` result
/// sets print live as an executing run proceeds (the
/// run's return value still arrives as the ordinary result).
fn run_query(
    source: &str,
    handle: &mut dyn delightql_core::api::DqlHandle,
    to: Option<args::Stage>,
    output_format: OutputFormat,
    no_headers: bool,
    no_sanitize: bool,
    sequential: bool,
) -> Result<()> {
    exec_ng::execute_query(
        source,
        handle,
        to,
        exec_ng::Rendering {
            format: output_format,
            no_headers,
            no_sanitize,
        },
        exec_ng::ShippedSets::Console,
        sequential,
    )?;
    Ok(())
}

/// The road a `query` invocation is on: the prompt when there is no query,
/// no file, and a terminal on stdin; one-shot otherwise. The ONE place
/// that decides it — the process database and the dispatch both ask here.
pub fn mode_of(command: &Command) -> crate::client::context::Mode {
    use crate::client::context::Mode;
    match command {
        // The replay driver is neither prompt nor one-shot: it types into
        // a child that is the prompt.
        #[cfg(feature = "repl")]
        Command::Query {
            replay_repl: Some(_),
            ..
        } => Mode::Other,
        Command::Query { query, file, .. }
            if query.is_none() && file.is_none() && io::stdin().is_terminal() =>
        {
            Mode::Repl
        }
        Command::Query { .. } => Mode::Query,
        _ => Mode::Other,
    }
}

/// Handle query subcommand
pub fn handle_query_subcommand(command: &Command, base_args: &CliArgs) -> Result<()> {
    let Command::Query {
        query,
        file,
        to,
        format,
        no_headers,
        no_sanitize,
        sequential,
        #[cfg(feature = "repl")]
        quiet,
        #[cfg(feature = "repl")]
        replay_repl,
        ..
    } = command
    else {
        unreachable!("handle_query_subcommand called with non-Query command")
    };

    // The replay driver: no connection, no handle of its own — it spawns
    // this executable on a pty and types the recorded session into it.
    #[cfg(feature = "repl")]
    if let Some(source) = replay_repl {
        let argv: Vec<String> = std::env::args().collect();
        let fallback = crate::client::replay::arguments_without_replay(&argv);
        let code = crate::client::replay::run(source, &fallback)?;
        crate::client::exit::finish(None, code);
        crate::client::exit::announce();
        std::process::exit(code);
    }

    let output_format = OutputFormat::resolve(format.clone());
    let db_path = base_args
        .database
        .as_ref()
        .map(|p| p.to_string_lossy().to_string());

    if *no_sanitize {
        crate::client::incident::warning(
            "argument",
            delightql_types::diagnostic::Client::SanitizeDisabled {
                message: "output sanitization disabled, terminal injection possible".to_string(),
            },
        );
    }

    // Build the connection manager. For a fatboy target this classifies the
    // route WITHOUT spawning a child (the relay's FatboyManager is lazy);
    // for SQLite it opens (and, with --create-db, creates) the
    // file. It also validates existence/provisioning intent. The session's
    // one backend is created by the mount! below (one-shot) or by the REPL's
    // own mount (interactive) — never by this manager directly.
    let conn = make_connection(&db_path, base_args.create_db, base_args.via.as_deref())?;

    // Interactive REPL: it builds AND mounts its own session
    // (repl::run_interactive_with_connection → new_with_connection), so
    // opening a handle and mounting here would create a backend only to
    // discard it. Hand the manager over and let the REPL be the SOLE
    // backend-opener on its path — one child, mirroring the one-shot mount!
    // (pinned indirectly by the
    // REPL smoke path — no ball coverage).
    if mode_of(command) == crate::client::context::Mode::Repl {
        #[cfg(feature = "repl")]
        {
            return crate::repl::run_interactive_with_connection(
                db_path,
                output_format,
                *quiet,
                Some(conn),
            );
        }
        #[cfg(not(feature = "repl"))]
        {
            drop(conn);
            anyhow::bail!("Interactive REPL mode requires the 'repl' feature")
        }
    }

    let mut handle = connection::open_handle(connection::SessionProfile::client())?;

    // mount! the user database as "main" (if specified). Under
    // --create-db a missing/empty target is CREATE intent and
    // routes through mount_new! (see wants_provision). This is the sole
    // backend-creating step on the one-shot path.
    if let Some(ref path) = db_path {
        let mut session = handle.session().map_err(|e| anyhow::anyhow!("{}", e))?;
        let directive = if wants_provision(path, base_args.create_db) {
            format!("mount_new!(\"{}\", \"main\")(*)", path)
        } else {
            format!("mount!(\"{}\", \"main\")(*)", path)
        };
        crate::exec_ng::run_dql_query(&directive, &mut *session)?;
    }

    // Run, then close the session while the handle — and core's findings
    // in it — are alive, then answer. `?` would skip the close on error,
    // which is the case the session files exist for.
    let result = run_one_shot(
        query.as_deref(),
        file.as_deref(),
        &mut *handle,
        to.clone(),
        output_format,
        *no_headers,
        *no_sanitize,
        *sequential,
    );
    crate::client::exit::finish(Some(&mut *handle), if result.is_ok() { 0 } else { 1 });
    result
}

#[allow(clippy::too_many_arguments)]
fn run_one_shot(
    query: Option<&str>,
    file: Option<&std::path::Path>,
    handle: &mut dyn delightql_core::api::DqlHandle,
    to: Option<crate::args::Stage>,
    output_format: OutputFormat,
    no_headers: bool,
    no_sanitize: bool,
    sequential: bool,
) -> Result<()> {
    if let Some(q) = query {
        run_query(
            q,
            handle,
            to,
            output_format,
            no_headers,
            no_sanitize,
            sequential,
        )
    } else if let Some(f) = file {
        // `--file -` means stdin, per convention — otherwise the
        // OS goes looking for a file literally named "-".
        let source_code = if f.as_os_str() == "-" {
            let mut buffer = Vec::new();
            io::stdin().read_to_end(&mut buffer)?;
            source_text(buffer, "standard input")?
        } else {
            source_text(std::fs::read(f)?, &format!("--file '{}'", f.display()))?
        };
        run_query(
            &source_code,
            handle,
            to,
            output_format,
            no_headers,
            no_sanitize,
            sequential,
        )
    } else {
        // No query, no file, and (per the interactive check above) stdin is
        // NOT a terminal: read the piped program from stdin. ANNOUNCE the
        // wait first — a pipe that never delivers EOF (a common agent/CI
        // wiring) otherwise blocks here with zero output, and the eventual
        // timeout-kill leaves no evidence of why. Every state the tool
        // enters must emit evidence of that state on stderr; stdout stays
        // machine-clean.
        eprintln!(
            "reading query from stdin (end with EOF; or pass the query as \
             an argument, or --file <path>)"
        );
        let mut buffer = Vec::new();
        io::stdin().read_to_end(&mut buffer)?;
        let buffer = source_text(buffer, "standard input")?;
        if buffer.trim().is_empty() {
            anyhow::bail!("No input provided via stdin");
        }
        run_query(
            &buffer,
            handle,
            to,
            output_format,
            no_headers,
            no_sanitize,
            sequential,
        )
    }
}

/// Bytes this command read as the program, admitted as source text: a
/// malformed sequence refuses the whole input before any of it is sent.
/// The refusal is the client's own, so its incident is recorded here.
fn source_text(bytes: Vec<u8>, input: &str) -> Result<String> {
    delightql_types::source::text(bytes, input).map_err(|refused| {
        let refused = delightql_types::DelightQLError::from(refused);
        if let Some(db) = crate::client::context::process_database() {
            db.record_incident(crate::client::incident::Incident::of(
                crate::client::incident::IncidentKind::Error,
                "query",
                &refused,
            ));
        }
        anyhow::Error::new(refused)
    })
}
