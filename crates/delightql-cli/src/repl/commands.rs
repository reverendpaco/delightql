// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
/// Shared REPL command handler
use anyhow::Result;
use std::time::Instant;

use super::config::InputMode;
use super::surface::Message;
use crate::args::Stage;
use crate::connection::ConnectionManager;
use crate::output_format::OutputFormat;
use std::sync::Arc;

/// A captured REPL query, stored as a named view in the repl namespace.
pub struct ReplCapture {
    pub name: String,
    pub query_text: String,
    pub seq: u32,
    pub captured_at: String,
}

/// State maintained across REPL interactions
pub struct ReplState {
    pub db_path: Option<String>,
    pub last_query: Option<String>,
    pub last_execution_time: Option<std::time::Duration>,
    /// The database engine the session's route names, for the welcome
    /// banner. The session opens its own backend.
    pub engine: String,
    pub dql_handle: Arc<std::sync::Mutex<Box<dyn delightql_core::api::DqlHandle>>>, // Persistent DqlHandle (wrapped in Arc<Mutex> for thread-safe mutation)
    /// The handle's stop, held apart from the handle: a running submission
    /// holds the handle's lock, and C-c must reach it all the same.
    stop_signal: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// The typed operational configuration — the one authority. Private to
    /// this module; every mutation crosses the typed operations below, which
    /// also project the option row.
    config: super::config::ReplConfig,
    pub name_generator: super::name_generator::ReplNameGenerator,
    pub captures: Vec<ReplCapture>,
    pub repl_namespace_initialized: bool,
    /// The live client database. `None` only when its construction failed at
    /// startup — the REPL then runs with `repl::*` unavailable, loudly.
    pub repl_db: Option<Arc<crate::client::database::ClientDatabase>>,
    /// Whether the `repl::*` namespace is currently installed over the live
    /// database. Cleared by a Core session reset until the remount succeeds.
    pub repl_namespace_available: bool,
    /// The parser containment boundary. The interactive entry point replaces
    /// this with its own controller before any probe runs.
    pub parser_worker: Arc<super::parser_worker::ParserWorkerController>,
}

impl ReplState {
    /// What the REPL says as `message`, in the wording `repl::surface`
    /// holds, its placeholders filled in from `fills`.
    pub fn say(&self, message: Message, fills: &[(&str, &str)]) -> String {
        super::surface::say(self.repl_db.as_deref(), message, fills)
    }

    /// The interactive state over the PROCESS's client database.
    pub fn new(db_path: Option<String>, output_format: OutputFormat) -> Result<Self> {
        Self::new_with_connection(db_path, output_format, None)
    }

    pub fn new_with_connection(
        db_path: Option<String>,
        output_format: OutputFormat,
        connection: Option<ConnectionManager>,
    ) -> Result<Self> {
        Self::new_over(
            db_path,
            output_format,
            connection,
            crate::client::context::process_database(),
        )
    }

    /// The same over a NAMED client database. The state never chooses its
    /// database: production hands it the process's one; a test hands it a
    /// private one so ledgers do not bleed between states in one process.
    pub fn new_over(
        db_path: Option<String>,
        output_format: OutputFormat,
        connection: Option<ConnectionManager>,
        repl_db: Option<Arc<crate::client::database::ClientDatabase>>,
    ) -> Result<Self> {
        // The route's engine, for the welcome banner only: the session
        // below opens and mounts its own backend.
        let engine = connection
            .as_ref()
            .map_or("SQLite", |connection| connection.database_type())
            .to_string();

        // Mounted by the ordinary handle opener like every other mode;
        // `None` when the in-memory engine refused, which degrades
        // `repl::*` loudly and never blocks access to the user's database.
        let (mut handle, repl_namespace_available) =
            crate::connection::SessionProfile::Client(repl_db.clone()).open()?;

        // mount! the user database as "main" if specified
        if let Some(ref path) = db_path {
            let mut session = handle.session().map_err(|e| anyhow::anyhow!("{}", e))?;
            crate::exec_ng::run_dql_query(
                &format!("mount!(\"{}\", \"main\")(*)", path),
                &mut *session,
            )?;
        }

        let stop_signal = handle.stop_signal();
        let dql_handle = Arc::new(std::sync::Mutex::new(handle));

        // ONE configuration authority: the controller takes this config's
        // budgets and its SHARED helper policy, then the same config moves
        // into the state — startup cannot mint two authorities.
        let config = super::config::ReplConfig::new(output_format);
        let parser_worker = Arc::new(super::parser_worker::ParserWorkerController::new(
            *config.parser_budgets(),
            Arc::clone(config.editor_helper_policy()),
            repl_db.clone(),
        ));

        let state = Self {
            db_path,
            last_query: None,
            last_execution_time: None,
            engine,
            dql_handle,
            stop_signal,
            config,
            name_generator: super::name_generator::ReplNameGenerator::new(),
            captures: Vec::new(),
            repl_namespace_initialized: false,
            parser_worker,
            repl_db,
            repl_namespace_available,
        };
        state.seed_config_options();
        Ok(state)
    }

    /// The typed configuration, read-only. Mutation crosses the operations
    /// below.
    pub fn config(&self) -> &super::config::ReplConfig {
        &self.config
    }

    /// Seed every `repl::config.option` row from the typed state.
    fn seed_config_options(&self) {
        let Some(db) = &self.repl_db else { return };
        for (name, value, kind, default) in self.config.option_rows() {
            if let crate::client::database::WriteOutcome::Lost(reason) = db.set_option(
                name,
                Some(value),
                kind,
                Some(default.to_string()),
                "startup",
            ) {
                crate::client::incident::warning(
                    "ledger",
                    delightql_types::diagnostic::Client::LedgerWriteLost {
                        message: format!("repl::config.option '{name}' seed failed ({reason})"),
                    },
                );
            }
        }
    }

    /// Re-project ONE option row from the typed state. A lost write is loud;
    /// terminal behavior still follows the typed value, and a queued write
    /// retries before the next prompt — the row never silently claims an old
    /// value without a warning.
    fn project_config_option(&self, name: &'static str, source: &str) {
        let Some(db) = &self.repl_db else { return };
        let Some((_, value, kind, default)) = self
            .config
            .option_rows()
            .into_iter()
            .find(|(n, ..)| *n == name)
        else {
            return;
        };
        if let crate::client::database::WriteOutcome::Lost(reason) =
            db.set_option(name, Some(value), kind, Some(default.to_string()), source)
        {
            crate::client::incident::warning(
                "ledger",
                delightql_types::diagnostic::Client::LedgerWriteLost {
                    message: format!(
                        "repl::config.option '{name}' projection failed ({reason}); \
                     the typed value stands"
                    ),
                },
            );
        }
    }

    // --- typed configuration operations: validate, change the typed value,
    // --- project the option row — one act.

    pub fn set_output_format(&mut self, format: OutputFormat, source: &str) {
        self.config.set_output_format(format);
        self.project_config_option("output_format", source);
    }

    pub fn set_target_stage(&mut self, stage: Option<Stage>, source: &str) {
        self.config.set_target_stage(stage);
        self.project_config_option("target_stage", source);
    }

    /// Switch what the prompt reads. The helpers' parses follow: in
    /// definition input the prompt's text is definitions, not a goal.
    pub fn set_input_mode(&mut self, mode: InputMode, source: &str) {
        self.config.set_input_mode(mode);
        self.parser_worker.set_road(match mode {
            InputMode::Definitions => super::parser_worker::HelperRoad::Definitions,
            InputMode::Query => super::parser_worker::HelperRoad::Prompt,
        });
        self.project_config_option("input_mode", source);
    }

    pub fn set_no_headers(&mut self, no_headers: bool, source: &str) {
        self.config.set_no_headers(no_headers);
        self.project_config_option("headers", source);
    }

    pub fn set_show_meta_output(&mut self, show: bool, source: &str) {
        self.config.set_show_meta_output(show);
        self.project_config_option("meta_output", source);
    }

    pub fn set_multiline(&mut self, multiline: bool, source: &str) {
        self.config.set_multiline(multiline);
        self.project_config_option("multiline", source);
    }

    /// Manual breaker control: change the shared policy and project the row
    /// — one act. Enabling arms the breaker again.
    pub fn set_editor_parser_helpers(&mut self, enabled: bool, source: &str) {
        self.config.set_editor_parser_helpers(enabled);
        self.project_config_option("editor_parser_helpers", source);
    }
}

pub enum CommandResult {
    Continue,
    Exit,
}

/// What the prompt's recovery boundary decided.
///
/// A REPL prompt is a recovery boundary: an ordinary DQL prompt is never
/// presented backed by a quarantined session. The decision is taken over the
/// TYPED health report — never by matching error text.
pub enum ReplRecovery {
    /// The session is healthy; present the prompt.
    NotNeeded,
    /// The session was quarantined and has been replaced. The strings are
    /// the report the host prints: the incident, and what the reset rebuilt,
    /// lost, and retained.
    Recovered {
        incident: String,
        rebuilt: String,
        lost: String,
        retained: String,
    },
    /// Recovery failed. The session remains quarantined; the host must
    /// report a terminal connection failure instead of presenting a prompt.
    Terminal { incident: String, failure: String },
}

/// The recovery decision, over the typed API alone. Re-mounting the host's
/// database after a successful reset is part of "replace the session": a
/// prompt over an unmounted main is not the session the user was in, and a
/// failed re-mount is a failed recovery.
pub fn recover_repl_session(
    handle: &mut dyn delightql_core::api::DqlHandle,
    db_path: Option<&str>,
) -> ReplRecovery {
    use delightql_core::api::SessionHealthReport;
    let (operation, message) = match handle.session_health() {
        SessionHealthReport::Healthy => return ReplRecovery::NotNeeded,
        SessionHealthReport::Quarantined { operation, message } => (operation, message),
    };
    let incident = format!("{operation}: {message}");
    let recovery = match handle.recover_session() {
        Ok(recovery) => recovery,
        Err(failure) => return ReplRecovery::Terminal { incident, failure },
    };
    let mut lost = recovery.lost;
    if let Some(path) = db_path {
        let remount = handle
            .session()
            .map_err(|e| e.to_string())
            .and_then(|mut session| {
                crate::exec_ng::run_dql_query(
                    &format!("mount!(\"{}\", \"main\")(*)", path),
                    &mut *session,
                )
                .map_err(|e| e.to_string())
            });
        match remount {
            Ok(_) => lost.push_str(&format!("; '{path}' was re-mounted as main")),
            Err(failure) => {
                return ReplRecovery::Terminal {
                    incident,
                    failure: format!(
                        "the session was reset but '{path}' failed to re-mount: {failure}"
                    ),
                }
            }
        }
    }
    ReplRecovery::Recovered {
        incident,
        rebuilt: recovery.rebuilt,
        lost,
        retained: recovery.retained,
    }
}

/// Run the recovery boundary before a prompt is presented: report, recover
/// or terminate, and reset the REPL bookkeeping that lived in the replaced
/// session. Returns `Exit` exactly when recovery failed.
pub fn prompt_recovery_boundary(repl_state: &mut ReplState) -> CommandResult {
    let decision = {
        let mut handle = repl_state
            .dql_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        recover_repl_session(&mut **handle, repl_state.db_path.as_deref())
    };
    match decision {
        ReplRecovery::NotNeeded => {
            // The prompt boundary is also the pending-write boundary: a
            // write queued behind a busy connection flushes before the next
            // prompt, and a loss is loud — never a silent disappearance
            // from repl::*, dumps, and bug reports.
            if let Some(db) = &repl_state.repl_db {
                db.drain_panics();
                let (_, lost, reason) = db.flush_pending();
                if lost > 0 {
                    crate::client::incident::warning(
                        "ledger",
                        delightql_types::diagnostic::Client::LedgerWriteLost {
                            message: format!(
                                "{lost} pending repl-database writes were lost ({})",
                                reason.unwrap_or_default()
                            ),
                        },
                    );
                }
            }
            CommandResult::Continue
        }
        ReplRecovery::Recovered {
            incident,
            rebuilt,
            lost,
            retained,
        } => {
            eprintln!("!! the session was quarantined after {incident}");
            eprintln!("!! the session was reset before this prompt:");
            eprintln!("!!   rebuilt:  {rebuilt}");
            eprintln!("!!   lost:     {lost}");
            eprintln!("!!   retained: {retained}");
            // The repl:: capture namespace and its views lived in the
            // replaced session's catalog.
            repl_state.repl_namespace_initialized = false;
            repl_state.captures.clear();
            // The live client database survived the reset; the catalog
            // mapping did not. Remount, reinstall the projections, verify,
            // and flush pending client writes — all before another prompt.
            // Failure is degraded client diagnostics, never disguised as a
            // successful restoration and never a reason to block the user's
            // database.
            repl_state.repl_namespace_available = false;
            if let Some(db) = repl_state.repl_db.clone() {
                let reinstall = {
                    let mut handle = repl_state
                        .dql_handle
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    crate::client::mount::install_repl_namespace(&mut **handle)
                };
                match reinstall {
                    Ok(()) => repl_state.repl_namespace_available = true,
                    Err(e) => {
                        eprintln!("!! degraded: the repl::* namespace could not be restored ({e})")
                    }
                }
                let (_, lost_writes, reason) = db.flush_pending();
                if lost_writes > 0 {
                    eprintln!(
                        "!! degraded: {lost_writes} pending repl-database writes were lost ({})",
                        reason.unwrap_or_default()
                    );
                }
            }
            CommandResult::Continue
        }
        ReplRecovery::Terminal { incident, failure } => {
            eprintln!("!! the session was quarantined after {incident}");
            eprintln!("!! session recovery failed: {failure}");
            eprintln!("!! terminal connection failure — the session remains quarantined; closing this REPL");
            CommandResult::Exit
        }
    }
}

/// Check if input is a dot command
pub fn is_dot_command(input: &str) -> bool {
    input.trim().starts_with('.')
}

/// One REPL dot command, as data.
pub struct DotCommand {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    /// Argument hint for display, "" when the command takes none.
    pub args: &'static str,
    /// Help-screen section this command renders under.
    pub section: &'static str,
    pub summary: &'static str,
    /// Worked example for the help screen, "" when self-evident.
    pub example: &'static str,
    /// The input mode the command names. Alone it switches the prompt to
    /// that mode; with text after it, it runs just that text in it — a
    /// one-off, whose run records its own ledger row after the command's.
    pub mode: Option<InputMode>,
    /// Accepted when typed, but absent from `.help`, tab completion and
    /// `repl::surface.dot_command`.
    pub hidden: bool,
}

/// THE enumerable dot-command surface — every other surface is a
/// projection of this table: `repl::surface.dot_command` (and so the `.help`
/// screen) and tab completion render from it, and the dispatcher's match
/// arms are welded to it in both directions by `registry_and_dispatch_agree`.
/// Adding an arm without a row (or a row without an arm) fails that test —
/// there is no second source to drift.
pub const DOT_COMMANDS: &[DotCommand] = &[
    DotCommand {
        name: ".help",
        aliases: &[],
        args: "",
        section: "Commands",
        summary: "List commands, keys and examples",
        example: "",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".exit",
        aliases: &[".quit"],
        args: "",
        section: "Commands",
        summary: "Leave the REPL",
        example: "",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".format",
        aliases: &[],
        args: "[FORMAT]",
        section: "Commands",
        summary: "Show or set the output format",
        example: "",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".to",
        aliases: &[],
        args: "[STAGE]",
        section: "Commands",
        summary: "Show a compile stage instead of results (sql, …)",
        example: "",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".dql",
        aliases: &[],
        args: "[query]",
        section: "Commands",
        summary: "Query input (the default); with a query, run just that query",
        example: "",
        mode: Some(InputMode::Query),
        hidden: false,
    },
    DotCommand {
        name: ".ddl",
        aliases: &[],
        args: "[definitions]",
        section: "Commands",
        summary:
            "Definition input: rules and functions land in home; with definitions, admit just those",
        example: ".ddl adults(*) :- users(*), age >= 18",
        mode: Some(InputMode::Definitions),
        hidden: false,
    },
    DotCommand {
        name: ".multiline",
        aliases: &[],
        args: "[on|off]",
        section: "Commands",
        summary: "Multiline input: Enter continues, an empty line runs (default on)",
        example: "",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".bug",
        aliases: &[],
        args: "[description…]",
        section: "Commands",
        summary: "Package this session for a bug report, as bug-<stamp>.tgz",
        example: ".bug the join drops rows after the second pipe",
        mode: None,
        hidden: false,
    },
    DotCommand {
        name: ".repl",
        aliases: &[],
        args: "helpers [status|on|off]",
        section: "Commands",
        summary: "Show or switch the optional parser helpers",
        example: ".repl helpers status",
        mode: None,
        hidden: true,
    },
];

/// Every spelling the dispatcher accepts (names + aliases), in registry
/// order.
pub fn dot_command_spellings() -> impl Iterator<Item = &'static str> {
    DOT_COMMANDS
        .iter()
        .flat_map(|c| std::iter::once(c.name).chain(c.aliases.iter().copied()))
}

/// The spellings of the commands that are not hidden, in registry order —
/// the projection consumed by tab completion.
pub fn listed_dot_command_spellings() -> impl Iterator<Item = &'static str> {
    DOT_COMMANDS
        .iter()
        .filter(|c| !c.hidden)
        .flat_map(|c| std::iter::once(c.name).chain(c.aliases.iter().copied()))
}

/// The input mode a dot-command spelling — its name or an alias — names,
/// from its registry row: what dispatch runs a mode command in, and what a
/// replay reads a one-off's following row as.
pub fn input_mode_of(spelling: &str) -> Option<InputMode> {
    DOT_COMMANDS
        .iter()
        .find(|cmd| cmd.name == spelling || cmd.aliases.contains(&spelling))
        .and_then(|cmd| cmd.mode)
}

/// Handle a dot command, recorded in the one ordered input ledger: the row
/// opens as `started` before dispatch, and closes with the dispatched
/// outcome — an unknown spelling is `refused`, an error is `failed`, and
/// `.exit` closes successfully before the client exits.
pub fn handle_dot_command(cmd: &str, repl_state: &mut ReplState) -> Result<CommandResult> {
    let cmd = cmd.trim();
    let parts: Vec<&str> = cmd.split_whitespace().collect();

    if parts.is_empty() {
        return Ok(CommandResult::Continue);
    }

    use crate::client::database::{InputKind, InputOutcome};
    let ledger_id = repl_state.repl_db.as_ref().map(|db| {
        let (id, outcome) = db.record_input(InputKind::DotCommand, cmd);
        note_lost_ledger_write(&outcome);
        id
    });
    let known = dot_command_spellings().any(|spelling| spelling == parts[0]);
    let started = Instant::now();

    let result = dispatch_dot_command(cmd, &parts, repl_state);

    if let (Some(id), Some(db)) = (ledger_id, repl_state.repl_db.clone()) {
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let (outcome, error) = match (&result, known) {
            (Err(e), _) => (InputOutcome::Failed, Some(e.to_string())),
            (Ok(_), false) => (InputOutcome::Refused, None),
            (Ok(_), true) => (InputOutcome::Succeeded, None),
        };
        note_lost_ledger_write(&db.close_input(id, outcome, error, Some(elapsed_ms)));
    }
    result
}

/// History write failures are loud and bounded, and never change dispatch:
/// a lost row costs one warning line, nothing else.
fn note_lost_ledger_write(outcome: &crate::client::database::WriteOutcome) {
    if let crate::client::database::WriteOutcome::Lost(reason) = outcome {
        crate::client::incident::warning(
            "ledger",
            delightql_types::diagnostic::Client::LedgerWriteLost {
                message: format!("a repl::history.input write was lost ({reason})"),
            },
        );
    }
}

/// The dispatcher proper — the arms the registry is welded to.
fn dispatch_dot_command(
    cmd: &str,
    parts: &[&str],
    repl_state: &mut ReplState,
) -> Result<CommandResult> {
    match parts[0] {
        ".exit" | ".quit" => Ok(CommandResult::Exit),

        ".help" => {
            let surface = super::surface::of(repl_state.repl_db.as_deref());
            print!("{}", super::surface::render_help(&surface));
            Ok(CommandResult::Continue)
        }

        ".format" => {
            let formats = OutputFormat::all_formats().join(", ");
            if parts.len() > 1 {
                match OutputFormat::from_str(parts[1]) {
                    Some(format) => {
                        repl_state.set_output_format(format, ".format");
                        if repl_state.config().show_meta_output() {
                            println!(
                                "{}",
                                repl_state.say(Message::OutputFormat, &[("format", format.name())])
                            );
                        }
                    }
                    None => eprintln!(
                        "{}",
                        repl_state.say(
                            Message::UnknownFormat,
                            &[("format", parts[1]), ("formats", &formats)]
                        )
                    ),
                }
            } else if repl_state.config().show_meta_output() {
                let format = repl_state.config().output_format().name();
                println!(
                    "{}",
                    repl_state.say(Message::OutputFormat, &[("format", format)])
                );
                println!(
                    "{}",
                    repl_state.say(Message::FormatChoices, &[("formats", &formats)])
                );
            }
            Ok(CommandResult::Continue)
        }

        ".dql" | ".ddl" => {
            let mode =
                input_mode_of(parts[0]).expect("a mode command's registry row names its mode");
            input_mode_command(cmd, parts, mode, repl_state)
        }

        ".to" => {
            use clap::ValueEnum;
            // `--to`'s vocabulary: one spelling per stage, `results` the
            // default that names no stage. A hidden stage is accepted but
            // not listed.
            let stages = Stage::value_variants()
                .iter()
                .filter_map(|stage| stage.to_possible_value())
                .filter(|value| !value.is_hide_set())
                .map(|value| value.get_name().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            if parts.len() > 1 {
                match Stage::from_str(parts[1], false) {
                    Ok(stage) => {
                        let stage = (stage != Stage::Results).then_some(stage);
                        repl_state.set_target_stage(stage, ".to");
                        if repl_state.config().show_meta_output() {
                            let stage = repl_state.config().target_stage_rendered();
                            println!(
                                "{}",
                                repl_state.say(Message::OutputStage, &[("stage", stage)])
                            );
                        }
                    }
                    Err(_) => eprintln!(
                        "{}",
                        repl_state.say(
                            Message::UnknownStage,
                            &[("stage", parts[1]), ("stages", &stages)]
                        )
                    ),
                }
            } else if repl_state.config().show_meta_output() {
                let stage = repl_state.config().target_stage_rendered();
                println!(
                    "{}",
                    repl_state.say(Message::OutputStage, &[("stage", stage)])
                );
                println!(
                    "{}",
                    repl_state.say(Message::StageChoices, &[("stages", &stages)])
                );
            }
            Ok(CommandResult::Continue)
        }

        ".bug" => {
            // The description is the rest of the line, verbatim.
            let description = cmd.trim_start().strip_prefix(".bug").unwrap_or("").trim();
            handle_bug_command(repl_state, description)?;
            Ok(CommandResult::Continue)
        }

        ".multiline" => {
            if parts.len() > 1 {
                match parts[1] {
                    "on" => repl_state.set_multiline(true, ".multiline"),
                    "off" => repl_state.set_multiline(false, ".multiline"),
                    _ => eprintln!(
                        "{}",
                        super::surface::usage(repl_state.repl_db.as_deref(), ".multiline")
                    ),
                }
            } else {
                let toggled = !repl_state.config().multiline();
                repl_state.set_multiline(toggled, ".multiline");
            }
            if repl_state.config().show_meta_output() {
                let state = if repl_state.config().multiline() {
                    "on"
                } else {
                    "off"
                };
                println!(
                    "{}",
                    repl_state.say(Message::Multiline, &[("state", state)])
                );
            }
            Ok(CommandResult::Continue)
        }

        ".repl" => {
            handle_repl_command(parts, repl_state);
            Ok(CommandResult::Continue)
        }

        _ => {
            eprintln!(
                "{}",
                repl_state.say(Message::UnknownCommand, &[("command", parts[0])])
            );
            Ok(CommandResult::Continue)
        }
    }
}

/// `.dql`, `.ddl`: alone, switch what the prompt reads; with text
/// after the command, run just that text in the mode the command names —
/// through the ledger-owning road, the configured mode unchanged.
fn input_mode_command(
    cmd: &str,
    parts: &[&str],
    mode: InputMode,
    repl_state: &mut ReplState,
) -> Result<CommandResult> {
    let show = repl_state.config().show_meta_output();
    if parts.len() > 1 {
        let text = cmd[parts[0].len()..].trim();
        let said = match mode {
            InputMode::Query => Some(Message::QueryOneOff),
            InputMode::Definitions => None,
        };
        if let (true, Some(said)) = (show, said) {
            println!("{}", repl_state.say(said, &[("query", text)]));
        }
        // The REPL's own C-c flag: a one-off is stopped as any submission is.
        process_query_in_mode(text, repl_state, &super::QUERY_INTERRUPTED, mode)?;
    } else {
        repl_state.set_input_mode(mode, parts[0]);
        if show {
            let said = match mode {
                InputMode::Query => Message::QueryMode,
                InputMode::Definitions => Message::DdlMode,
            };
            println!("{}", repl_state.say(said, &[]));
        }
    }
    Ok(CommandResult::Continue)
}

/// `.repl helpers [status|on|off]`: the optional parser assistance.
/// Submission safety preflight is not configurable.
fn handle_repl_command(parts: &[&str], repl_state: &mut ReplState) {
    match parts {
        // The omitted action reads as `status`.
        [_, "helpers"] | [_, "helpers", "status"] => {
            let state = if repl_state.config().editor_helpers_enabled() {
                "on"
            } else {
                "off"
            };
            println!("{}", repl_state.say(Message::Helpers, &[("state", state)]));
            println!("{}", repl_state.say(Message::Preflight, &[]));
        }
        [_, "helpers", "on"] => {
            repl_state.set_editor_parser_helpers(true, ".repl helpers");
            if repl_state.config().show_meta_output() {
                println!("{}", repl_state.say(Message::HelpersOn, &[]));
            }
        }
        [_, "helpers", "off"] => {
            repl_state.set_editor_parser_helpers(false, ".repl helpers");
            if repl_state.config().show_meta_output() {
                println!("{}", repl_state.say(Message::HelpersOff, &[]));
            }
        }
        _ => eprintln!(
            "{}",
            super::surface::usage(repl_state.repl_db.as_deref(), ".repl")
        ),
    }
}

/// `.bug [description…]`: the session files now, the client database
/// serialized, and every database and DDL file the session mounted, as
/// one tarball beside the session files. The words become an info row
/// so they travel in error.log with the incidents they describe.
pub(crate) fn handle_bug_command(repl_state: &mut ReplState, description: &str) -> Result<()> {
    let Some(db) = repl_state.repl_db.clone() else {
        crate::client::incident::error(
            "dot_command",
            delightql_types::diagnostic::Client::DatabaseUnavailable {
                message: "no client database this session; there is nothing to report from"
                    .to_string(),
            },
        );
        return Ok(());
    };
    let primary = repl_state.db_path.clone().map(std::path::PathBuf::from);
    let report = {
        let mut handle = repl_state
            .dql_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        crate::client::bug::write_bug_report(
            &db,
            &mut **handle,
            (!description.is_empty()).then_some(description),
            primary.as_deref(),
        )
    };
    match report {
        Ok(report) => {
            let archive = report.archive.display().to_string();
            let databases = report.databases.len().to_string();
            let ddl_files = report.ddl_files.len().to_string();
            println!(
                "{}",
                repl_state.say(Message::BugWritten, &[("archive", &archive)])
            );
            println!(
                "{}",
                repl_state.say(
                    Message::BugContents,
                    &[("databases", &databases), ("ddl_files", &ddl_files)]
                )
            );
            println!(
                "{}",
                repl_state.say(Message::BugReplay, &[("archive", &archive)])
            );
        }
        Err(e) => crate::client::incident::error(
            "dot_command",
            delightql_types::diagnostic::Client::Config {
                message: format!("the bug report could not be written: {e}"),
            },
        ),
    }
    Ok(())
}

/// Process a query using the new pipeline, in the configured input mode.
pub fn process_query(
    query: &str,
    repl_state: &mut ReplState,
    interrupted_flag: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    let mode = repl_state.config().input_mode();
    process_query_in_mode(query, repl_state, interrupted_flag, mode)
}

/// How often the wait for a query looks for C-c and for its result.
const WAIT_POLL: std::time::Duration = std::time::Duration::from_millis(25);

/// How long a stop waits before saying the query is still stopping.
const STOP_PATIENCE: std::time::Duration = std::time::Duration::from_secs(2);

/// Test hook, bound only under `DQL_TEST_QUERY_STALL` — `compile:<ms>` or
/// `return:<ms>`: the query thread waits that long before it compiles, as a
/// slow compile does, or after it finishes, before it returns. Hidden,
/// test-only: those are the two moments a stop can land where no statement
/// runs, and only a stall makes them reachable on time.
fn query_stall_for_tests() -> Option<(bool, std::time::Duration)> {
    let spec = std::env::var("DQL_TEST_QUERY_STALL").ok()?;
    let (when, ms) = spec.split_once(':')?;
    let wait = std::time::Duration::from_millis(ms.parse().ok()?);
    match when {
        "compile" => Some((true, wait)),
        "return" => Some((false, wait)),
        _ => None,
    }
}

/// The identity SQLite's interrupt carries: result code 9, SQLITE_INTERRUPT.
const SQLITE_INTERRUPT: &str = "delightql-error://target/sqlite/timeout/9";

/// The identity a walk the stop ended answers with.
const WALK_STOPPED: &str = "delightql-error://runtime/interrupted";

/// Whether a submission's failure is the stop taking effect: the walk
/// stopped between steps, or SQLite's interrupt landed on a running
/// statement. The error carries the identity, typed or rendered.
fn is_interruption(error: &anyhow::Error) -> bool {
    let stopped = |identity: &str| identity == WALK_STOPPED || identity == SQLITE_INTERRUPT;
    error.chain().any(
        |cause| match cause.downcast_ref::<delightql_core::api::ApiError>() {
            Some(api) => api.identity.as_deref().is_some_and(stopped),
            None => {
                let text = cause.to_string();
                [WALK_STOPPED, SQLITE_INTERRUPT]
                    .iter()
                    .any(|identity| text.contains(&format!("[{identity}]")))
            }
        },
    )
}

/// The same, in a NAMED mode — the `.dql`/`.ddl` one-offs execute
/// in their own mode without flipping the configuration.
pub fn process_query_in_mode(
    query: &str,
    repl_state: &mut ReplState,
    interrupted_flag: &std::sync::atomic::AtomicBool,
    mode: InputMode,
) -> Result<()> {
    use std::sync::{atomic::Ordering, mpsc};
    use std::thread;

    let start_time = Instant::now();

    repl_state.last_query = Some(query.to_string());

    // The one ordered ledger: the submission opens as `started` and closes
    // with its dispatched outcome below.
    let ledger_kind = mode.ledger_kind();
    let ledger_id = repl_state.repl_db.as_ref().map(|db| {
        let (id, outcome) = db.record_input(ledger_kind, query);
        note_lost_ledger_write(&outcome);
        id
    });
    let close_ledger = |repl_state: &ReplState,
                        outcome: crate::client::database::InputOutcome,
                        error: Option<String>,
                        elapsed_ms: Option<f64>| {
        if let (Some(id), Some(db)) = (ledger_id, repl_state.repl_db.as_ref()) {
            note_lost_ledger_write(&db.close_input(id, outcome, error, elapsed_ms));
        }
    };

    // Submission preflight: the EXACT submitted bytes, at the exact entrance
    // the compiler will take, parsed inside the containment worker BEFORE
    // the in-process compiler sees them. The gate FAILS CLOSED: only a
    // validated Preflight answer admits the bytes to the in-process
    // compiler — whatever the verdict, the compiler is the judge of
    // defects. A timeout refuses with its incident recorded; a worker that
    // cannot serve (after one bounded retry against the already-spawned
    // replacement) refuses DISTINCTLY, because the in-process parser is
    // unkillable and crossing it without a containment verdict is exactly
    // the freeze this boundary exists to prevent.
    {
        use super::parser_worker::ProbeOutcome;
        use super::worker::WorkerResult;
        // The bytes the compiler will take are preflighted: a query behind
        // the host's wrap (`exec_ng::query`), definitions as written
        // (`exec_ng::define`).
        let submitted = match mode {
            InputMode::Definitions => std::borrow::Cow::Borrowed(query),
            InputMode::Query => delightql_cst::prompt_wrap(query),
        };
        let mut refusal: Option<String> = None;
        for attempt in 0..2 {
            match repl_state.parser_worker.probe(
                super::config::ReplParserOperation::SubmissionPreflight,
                &submitted,
                None,
            ) {
                ProbeOutcome::Answer(WorkerResult::Preflight { .. }) => {
                    refusal = None;
                    break;
                }
                ProbeOutcome::TimedOut => {
                    refusal = Some("submission preflight exceeded its parser budget".to_string());
                    break;
                }
                // The worker panicked on these exact bytes and said so; the
                // in-process parser reads the same bytes through the same
                // code, so crossing it would be the freeze this boundary
                // exists to prevent — with a panic in place of a freeze.
                ProbeOutcome::Panicked { message, recorded } => {
                    let record = match recorded {
                        crate::client::database::IncidentRecordOutcome::Recorded {
                            incident_id,
                        } => format!("repl::errors.incident #{incident_id}"),
                        crate::client::database::IncidentRecordOutcome::Queued { .. } => {
                            "repl::errors.incident (pending)".to_string()
                        }
                        crate::client::database::IncidentRecordOutcome::Lost(reason) => {
                            format!("NOT recorded: {reason}")
                        }
                    };
                    refusal = Some(format!(
                        "the parser worker panicked on this submission ({message}); \
                         see {record}"
                    ));
                    break;
                }
                // probe() never answers Disabled for the mandatory
                // preflight — the breaker is not consulted for it. If it
                // ever did, the gate still fails CLOSED.
                ProbeOutcome::Disabled => {
                    refusal = Some("the parser containment worker is unavailable".to_string());
                    break;
                }
                // A probe that could not serve replaced its worker; one
                // retry meets the replacement, then the gate closes.
                ProbeOutcome::Unavailable | ProbeOutcome::Answer(_) if attempt == 0 => {
                    refusal = Some("the parser containment worker is unavailable".to_string());
                }
                ProbeOutcome::Unavailable | ProbeOutcome::Answer(_) => {
                    refusal = Some("the parser containment worker is unavailable".to_string());
                    break;
                }
            }
        }
        if let Some(reason) = refusal {
            // The refusal is its own incident: the submission never
            // reached the compiler, so nothing else records that it was
            // turned away, or why.
            let said = if reason.contains("budget") {
                "the parser preflight for this submission exceeded its budget; \
                 the submission is refused and its exact input is recorded in \
                 repl::errors.incident"
                    .to_string()
            } else if reason.contains("panicked") {
                format!("{reason}; the submission is refused")
            } else {
                "the parser containment worker is unavailable, so this \
                 submission cannot be preflighted; it is refused rather than \
                 handed to the in-process parser without a verdict"
                    .to_string()
            };
            eprintln!("error: {said}");
            if let Some(db) = &repl_state.repl_db {
                use crate::client::incident::{Incident, IncidentKind};
                let mut incident = Incident::of(
                    IncidentKind::Error,
                    "preflight",
                    &delightql_types::diagnostic::Client::PreflightRefused { message: said }.into(),
                );
                incident.input = Some(submitted.to_string());
                db.record_incident(incident);
            }
            close_ledger(
                repl_state,
                crate::client::database::InputOutcome::Refused,
                Some(reason),
                Some(start_time.elapsed().as_secs_f64() * 1000.0),
            );
            return Ok(());
        }
    }

    interrupted_flag.store(false, Ordering::Relaxed);

    let query_str = query.to_string();
    let target_stage = repl_state.config().target_stage();
    let output_format = repl_state.config().output_format();
    let no_headers = repl_state.config().no_headers();
    let dql_handle = Arc::clone(&repl_state.dql_handle); // Clone Arc reference for thread
                                                         // Filled on the query thread, where the client database is out of reach.
    let defined_wording = super::surface::wording(repl_state.repl_db.as_deref(), Message::Defined);
    let stall = query_stall_for_tests();

    super::ready_signal().executing();

    // Execute query in a separate thread (stacker grows the stack on demand).
    // Named, so a panic's incident row names its road; caught, so the
    // ledger closes with the panic's own words rather than "disconnected".
    let (tx, rx) = mpsc::channel();
    thread::Builder::new()
        .name("query".to_string())
        .spawn(move || {
            let run_all = || -> Result<Option<crate::exec_ng::ResultMetadata>> {
                let result = if mode == InputMode::Definitions {
                    // Definitions execute whatever the output stage: there is
                    // no compilation of them to inspect.
                    let mut handle = dql_handle.lock().unwrap_or_else(|e| e.into_inner());
                    let defined = crate::exec_ng::define(&mut **handle, &query_str)?;
                    let entities = defined
                        .iter()
                        .map(|(namespace, entity)| format!("{namespace}.{entity}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    println!(
                        "{}",
                        super::surface::fill(&defined_wording, &[("entities", &entities)])
                    );
                    Ok(None)
                } else {
                    let run = || -> Result<Option<crate::exec_ng::ResultMetadata>> {
                        let mut handle = dql_handle.lock().unwrap_or_else(|e| e.into_inner());
                        let ran = crate::exec_ng::execute_query(
                            &query_str,
                            &mut **handle,
                            target_stage,
                            crate::exec_ng::Rendering {
                                format: output_format,
                                no_headers,
                                no_sanitize: false,
                            },
                            crate::exec_ng::ShippedSets::Discarded,
                            false,
                        );
                        // Raw adds nothing, so its result can end mid-line.
                        // One newline after the whole result gives the
                        // prompt a line of its own; the result's bytes are
                        // untouched, and `dql query` adds nothing.
                        if ran.is_ok() && output_format == OutputFormat::Raw {
                            println!();
                        }
                        ran
                    };
                    run()
                };
                result
            };
            if let Some((true, wait)) = stall {
                thread::sleep(wait);
            }
            let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run_all)) {
                Ok(result) => result,
                Err(payload) => {
                    let message = if let Some(s) = payload.downcast_ref::<&str>() {
                        (*s).to_string()
                    } else if let Some(s) = payload.downcast_ref::<String>() {
                        s.clone()
                    } else {
                        "panic with non-string payload".to_string()
                    };
                    Err(anyhow::Error::new(
                        delightql_core::error::DelightQLError::from(
                            delightql_types::diagnostic::Internal::Panic {
                                message: format!("the query thread panicked: {message}"),
                                location: None,
                            },
                        ),
                    ))
                }
            };
            if let Some((false, wait)) = stall {
                thread::sleep(wait);
            }
            let _ = tx.send(result);
        })
        .expect("the query thread spawns");

    // Wait for the query. C-c stops it: the handle's stop ends its walk
    // before the next step — rolling back and retiring its staging as any
    // failure does — and SQLite's interrupt stops the statement it is
    // running. The prompt comes back only once the query has returned, and
    // what is said and recorded is what happened.
    let stop_signal = repl_state.stop_signal.clone();
    let mut stopping: Option<Instant> = None;
    let mut warned = false;
    loop {
        if interrupted_flag.swap(false, Ordering::Relaxed) {
            if stopping.is_none() {
                stopping = Some(Instant::now());
                if let Some(stop) = &stop_signal {
                    stop.store(true, Ordering::SeqCst);
                }
                crate::connection::interrupt_sqlite_statements();
            } else if warned {
                // Nothing reaches the query where it is — compiling, or on
                // an engine the interrupt does not reach — and the next
                // prompt needs the session it holds: leaving is the way out.
                eprintln!("{}", repl_state.say(Message::QueryUnstoppable, &[]));
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Interrupted,
                    Some("the query could not be stopped; the REPL left".to_string()),
                    Some(start_time.elapsed().as_secs_f64() * 1000.0),
                );
                std::process::exit(130);
            }
        }
        if let Some(since) = stopping {
            if !warned && since.elapsed() >= STOP_PATIENCE {
                println!("{}", repl_state.say(Message::QueryStillStopping, &[]));
                warned = true;
            }
        }
        let result = match rx.recv_timeout(WAIT_POLL) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if let Some(stop) = &stop_signal {
                    stop.store(false, Ordering::SeqCst);
                }
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Failed,
                    Some("query execution thread disconnected".to_string()),
                    Some(start_time.elapsed().as_secs_f64() * 1000.0),
                );
                return Err(anyhow::anyhow!(
                    "Query execution thread disconnected unexpectedly"
                ));
            }
        };
        // The query has returned: the next submission must not find the
        // stop still standing.
        if let Some(stop) = &stop_signal {
            stop.store(false, Ordering::SeqCst);
        }
        let stopped = stopping.is_some();
        let execution_time = start_time.elapsed();
        repl_state.last_execution_time = Some(execution_time);
        let execution_ms = execution_time.as_secs_f64() * 1000.0;
        return match (result, stopped) {
            (Ok(_), false) => {
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Succeeded,
                    None,
                    Some(execution_ms),
                );
                Ok(())
            }
            // It completed before the stop reached it, and whatever it
            // did stands.
            (Ok(_), true) => {
                println!("{}", repl_state.say(Message::QueryFinishedFirst, &[]));
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Succeeded,
                    None,
                    Some(execution_ms),
                );
                Ok(())
            }
            (Err(e), true) if is_interruption(&e) => {
                println!("{}", repl_state.say(Message::QueryInterrupted, &[]));
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Interrupted,
                    Some(e.to_string()),
                    Some(execution_ms),
                );
                Ok(())
            }
            // A failure of its own, before the stop reached it.
            (Err(e), _) => {
                close_ledger(
                    repl_state,
                    crate::client::database::InputOutcome::Failed,
                    Some(e.to_string()),
                    Some(execution_ms),
                );
                Err(e)
            }
        };
    }
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    /// The weld: the dispatcher's match arms and DOT_COMMANDS must agree
    /// in BOTH directions. Arm literals are extracted from this file's
    /// own source (an arm is a line containing `=>` whose quoted strings
    /// start with '.'), so neither side can drift without failing here.
    #[test]
    fn registry_and_dispatch_agree() {
        const SRC: &str = include_str!("commands.rs");
        let mut arm_spellings = std::collections::BTreeSet::new();
        for line in SRC.lines() {
            let Some(arrow) = line.find("=>") else {
                continue;
            };
            let head = &line[..arrow];
            // Quoted literals in the arm head: ".exit" | ".quit"
            let mut parts = head.split('"');
            while let (Some(_), Some(lit)) = (parts.next(), parts.next()) {
                if lit.starts_with('.')
                    && lit.len() > 1
                    && lit[1..].chars().all(|c| c.is_ascii_lowercase() || c == '-')
                {
                    arm_spellings.insert(lit.to_string());
                }
            }
        }
        let registry: std::collections::BTreeSet<String> =
            dot_command_spellings().map(String::from).collect();

        let arms_not_registered: Vec<_> = arm_spellings.difference(&registry).collect();
        assert!(
            arms_not_registered.is_empty(),
            "dispatch arms missing from DOT_COMMANDS (help/completion/surface \
             will not know them): {:?}",
            arms_not_registered
        );
        let registered_not_arms: Vec<_> = registry.difference(&arm_spellings).collect();
        assert!(
            registered_not_arms.is_empty(),
            "DOT_COMMANDS rows with no dispatch arm (help/completion/surface \
             would advertise a command the REPL rejects): {:?}",
            registered_not_arms
        );
        assert!(!registry.is_empty(), "registry must not be empty");
    }

    /// The arm that runs input modes dispatches exactly the spellings whose
    /// registry row names a mode, so dispatch and replay, which both read
    /// the row, cannot disagree about an alias.
    #[test]
    fn the_mode_arm_dispatches_exactly_the_rows_that_name_a_mode() {
        const SRC: &str = include_str!("commands.rs");
        let arm = SRC
            .lines()
            .find(|line| line.contains("=> {") && line.contains("\".dql\""))
            .expect("the mode arm");
        let in_arm: std::collections::BTreeSet<&str> = arm.split('"').skip(1).step_by(2).collect();
        let with_mode: std::collections::BTreeSet<&str> = DOT_COMMANDS
            .iter()
            .filter(|cmd| cmd.mode.is_some())
            .flat_map(|cmd| std::iter::once(cmd.name).chain(cmd.aliases.iter().copied()))
            .collect();
        assert_eq!(in_arm, with_mode);
    }
}

/// The prompt recovery boundary's host decision, pinned over a scripted
/// handle. What the core latch does is pinned in core (relay pump tests);
/// what is pinned HERE is the REPL's behavior on top of the typed
/// report: healthy → no recovery; quarantined + reset ok → session replaced
/// and the host's database re-mounted; quarantined + reset failure →
/// terminal, never another prompt.
#[cfg(test)]
mod recovery_boundary_tests {
    use super::*;
    use delightql_core::api::{
        DqlHandle, DqlSession, FetchResult, QueryResult, ServerRelay, SessionHealthReport,
        SessionHooks, SessionRecovery,
    };
    use std::sync::{Arc, Mutex};

    struct ScriptedSession {
        queries: Arc<Mutex<Vec<String>>>,
    }

    impl DqlSession for ScriptedSession {
        fn query(&mut self, text: &str) -> Result<QueryResult, delightql_core::api::ApiError> {
            self.queries.lock().unwrap().push(text.to_string());
            Err("scripted session: no results".into())
        }
        fn fetch(
            &mut self,
            _handle: &delightql_core::api::QueryHandle,
            _count: u64,
        ) -> Result<FetchResult, delightql_core::api::ApiError> {
            Err("scripted".into())
        }
        fn close(
            &mut self,
            _handle: delightql_core::api::QueryHandle,
        ) -> Result<(), delightql_core::api::ApiError> {
            Ok(())
        }
    }

    struct ScriptedHandle {
        health: SessionHealthReport,
        recover_fails: bool,
        recover_calls: Arc<Mutex<u32>>,
        queries: Arc<Mutex<Vec<String>>>,
    }

    impl DqlHandle for ScriptedHandle {
        fn session(&mut self) -> Result<Box<dyn DqlSession + '_>, String> {
            Ok(Box::new(ScriptedSession {
                queries: Arc::clone(&self.queries),
            }))
        }
        fn session_with_hooks(
            &mut self,
            _hooks: SessionHooks,
        ) -> Result<Box<dyn DqlSession + '_>, String> {
            self.session()
        }
        fn create_relay(&mut self) -> Result<Box<dyn ServerRelay + '_>, String> {
            Err("scripted".to_string())
        }
        fn session_health(&self) -> SessionHealthReport {
            self.health.clone()
        }
        fn recover_session(&mut self) -> Result<SessionRecovery, String> {
            *self.recover_calls.lock().unwrap() += 1;
            if self.recover_fails {
                Err("reset could not complete pending compensation".to_string())
            } else {
                self.health = SessionHealthReport::Healthy;
                Ok(SessionRecovery {
                    rebuilt: "the session catalog".to_string(),
                    lost: "session-local state".to_string(),
                    retained: "the connected database".to_string(),
                })
            }
        }
    }

    fn quarantined() -> SessionHealthReport {
        SessionHealthReport::Quarantined {
            operation: "created-object registration".to_string(),
            message: "registration failed".to_string(),
        }
    }

    /// Healthy session: no recovery is attempted, no reset is issued.
    #[test]
    fn a_healthy_session_needs_no_recovery() {
        let recover_calls = Arc::new(Mutex::new(0));
        let mut handle = ScriptedHandle {
            health: SessionHealthReport::Healthy,
            recover_fails: false,
            recover_calls: Arc::clone(&recover_calls),
            queries: Arc::new(Mutex::new(Vec::new())),
        };
        assert!(matches!(
            recover_repl_session(&mut handle, Some("db.sqlite")),
            ReplRecovery::NotNeeded
        ));
        assert_eq!(*recover_calls.lock().unwrap(), 0);
    }

    /// Quarantined + reset succeeds: the report carries the incident and the
    /// reset's rebuilt/lost/retained account, and the host's database is
    /// re-mounted into the replaced session.
    #[test]
    fn a_quarantined_session_is_replaced_and_the_database_remounted() {
        let queries = Arc::new(Mutex::new(Vec::new()));
        let mut handle = ScriptedHandle {
            health: quarantined(),
            recover_fails: false,
            recover_calls: Arc::new(Mutex::new(0)),
            queries: Arc::clone(&queries),
        };
        // The scripted session refuses the re-mount query (it returns no
        // results), so a real recovery over THIS handle is terminal; what the
        // no-db path pins is the decision itself.
        match recover_repl_session(&mut handle, None) {
            ReplRecovery::Recovered {
                incident,
                rebuilt,
                lost,
                retained,
            } => {
                assert!(incident.contains("created-object registration"));
                assert!(!rebuilt.is_empty());
                assert!(!lost.is_empty());
                assert!(!retained.is_empty());
            }
            _ => panic!("a successful reset over no database is a recovery"),
        }
        assert!(
            queries.lock().unwrap().is_empty(),
            "no database, no re-mount"
        );

        // With a database, the re-mount is issued into the replaced session;
        // the scripted session refuses it, and a failed re-mount is a failed
        // recovery — terminal, not a prompt over a half-replaced session.
        let queries = Arc::new(Mutex::new(Vec::new()));
        let mut handle = ScriptedHandle {
            health: quarantined(),
            recover_fails: false,
            recover_calls: Arc::new(Mutex::new(0)),
            queries: Arc::clone(&queries),
        };
        match recover_repl_session(&mut handle, Some("db.sqlite")) {
            ReplRecovery::Terminal { failure, .. } => {
                assert!(failure.contains("failed to re-mount"));
            }
            _ => panic!("a refused re-mount is a failed recovery"),
        }
        assert_eq!(
            queries.lock().unwrap().as_slice(),
            ["?- mount!(\"db.sqlite\", \"main\")(*)"],
            "the re-mount is the same mount the REPL opened with"
        );
    }

    /// Quarantined + reset fails: terminal. The incident and the failure both
    /// reach the report; no prompt may follow.
    #[test]
    fn a_failed_reset_is_terminal() {
        let mut handle = ScriptedHandle {
            health: quarantined(),
            recover_fails: true,
            recover_calls: Arc::new(Mutex::new(0)),
            queries: Arc::new(Mutex::new(Vec::new())),
        };
        match recover_repl_session(&mut handle, Some("db.sqlite")) {
            ReplRecovery::Terminal { incident, failure } => {
                assert!(incident.contains("created-object registration"));
                assert!(failure.contains("pending compensation"));
            }
            _ => panic!("a failed reset must be terminal"),
        }
    }
}
