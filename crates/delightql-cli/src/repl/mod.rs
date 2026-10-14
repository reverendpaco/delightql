// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
/// REPL module for interactive DelightQL sessions
pub mod commands;
pub mod completions;
pub mod config;
pub mod name_generator;
pub mod parser_worker;
pub mod surface;
pub mod worker;

pub mod syntax_highlighter;

use anyhow::{Context, Result};
use rustyline::{
    Cmd, ConditionalEventHandler, Editor, Event, EventContext, EventHandler, KeyCode, KeyEvent,
    Modifiers,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::output_format::OutputFormat;
use std::sync::atomic::{AtomicBool, Ordering};

use self::commands::{handle_dot_command, is_dot_command, process_query, CommandResult, ReplState};
use self::completions::DotCommandCompleter;
use self::config::InputMode;
use self::parser_worker::ParserWorkerController;

/// The prompt's readiness, told to whoever holds the other end of the
/// pipe named by `DQL_REPL_READY_FD`: `\n` before every read and `x`
/// before every execution. A replay driver synchronizes on it instead of
/// scraping the prompt. With `DQL_REPL_FRAME` naming a nonce as well, the
/// terminal carries a marker before each read and another after it
/// returns, so a transcript can be cut at its readlines: the pipe and the
/// terminal are separate streams, and only a marker inside the terminal's
/// own stream is ordered with what the REPL printed. Unset, it is
/// nothing; a failed write is nothing too — the human at a real terminal
/// never needs it.
pub(crate) struct ReadySignal {
    fd: Option<std::os::fd::RawFd>,
    frame: Option<String>,
}

/// The one signal of this process, read from its environment once.
pub(crate) fn ready_signal() -> &'static ReadySignal {
    static SIGNAL: std::sync::OnceLock<ReadySignal> = std::sync::OnceLock::new();
    SIGNAL.get_or_init(ReadySignal::from_environment)
}

impl ReadySignal {
    /// Whether a driver holds the other end: then no person is at the
    /// terminal to answer a question.
    fn driven(&self) -> bool {
        self.fd.is_some()
    }

    fn from_environment() -> Self {
        let fd = std::env::var("DQL_REPL_READY_FD")
            .ok()
            .and_then(|v| v.trim().parse::<std::os::fd::RawFd>().ok())
            .filter(|fd| *fd >= 0);
        let frame = std::env::var("DQL_REPL_FRAME").ok().filter(|nonce| {
            (1..=64).contains(&nonce.len())
                && nonce
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        });
        ReadySignal { fd, frame }
    }

    fn byte(&self, byte: u8) {
        #[cfg(unix)]
        if let Some(fd) = self.fd {
            // SAFETY: one byte from a live buffer to a descriptor the
            // parent handed us; a bad descriptor fails, nothing else.
            let _ = unsafe { libc::write(fd, [byte].as_ptr().cast(), 1) };
        }
    }

    fn signal(&self) {
        self.byte(b'\n');
    }

    /// A submission passed its preflight and is about to execute. Says
    /// nothing about how far execution has got.
    pub(crate) fn executing(&self) {
        self.byte(b'x');
    }

    /// `R<n>` before readline `n`, `A<n>` once it returns: an APC string,
    /// which terminals do not display. Everything printed before it is
    /// flushed first.
    fn mark(&self, kind: char, ordinal: u64) {
        use std::io::Write;
        if let (Some(_), Some(nonce)) = (self.fd, &self.frame) {
            let mut out = std::io::stdout().lock();
            let _ = out.flush();
            let _ = write!(out, "\x1b_dql-repl;{nonce};{kind}{ordinal}\x1b\\");
            let _ = out.flush();
        }
    }
}

/// The prompt for what the REPL reads, and whether the line continues one:
/// fixed ASCII, never redrawn with a verdict. Definition input names the
/// namespace its definitions land in.
fn get_prompt(mode: InputMode, is_continuation: bool) -> &'static str {
    if is_continuation {
        return "  -> ";
    }
    match mode {
        InputMode::Definitions => "home> ",
        InputMode::Query => "dql> ",
    }
}

/// Test hook for a line editor that hangs inside a readline, after its
/// prompt: the key never returns. Bound only under `DQL_TEST_EDITOR_HANG`.
/// Hidden, test-only — the freeze class this simulates is a key handler
/// looping in the editor, where no parser-worker deadline reaches.
struct HangForTests;

impl ConditionalEventHandler for HangForTests {
    fn handle(
        &self,
        _: &Event,
        _: rustyline::RepeatCount,
        _: bool,
        _: &EventContext,
    ) -> Option<Cmd> {
        loop {
            std::thread::sleep(std::time::Duration::from_secs(3600));
        }
    }
}

/// Custom event handler for Alt+Enter to insert newline instead of submit
struct MultiLineHandler;

impl ConditionalEventHandler for MultiLineHandler {
    fn handle(
        &self,
        evt: &Event,
        _: rustyline::RepeatCount,
        _: bool,
        _ctx: &EventContext,
    ) -> Option<Cmd> {
        if let Some(k) = evt.get(0) {
            // Check for Alt+Enter (Option+Enter on Mac)
            if *k == KeyEvent::alt('\r') || *k == KeyEvent::alt('\n') {
                // Insert a newline instead of accepting the line
                Some(Cmd::Newline)
            } else {
                None
            }
        } else {
            None
        }
    }
}

/// Custom event handler for Tab to display schema (META-IZE) of current expression
///
/// Meta-izes the prefix LEFT OF THE CURSOR when the parser worker calls it
/// well-formed: Tab says what that prefix publishes. On a prefix that does
/// not stand alone, Tab falls through rather than interrupting the line to
/// print a parse error.
struct SchemaDisplayHandler {
    worker: Arc<ParserWorkerController>,
    trigger_schema_display: Arc<Mutex<bool>>,
    current_line: Arc<Mutex<String>>,
    /// Cursor byte offset at the moment Tab was pressed, so the span meta-ized
    /// and the cursor restored afterwards are both the ones the user saw.
    schema_cursor: Arc<Mutex<usize>>,
}

impl ConditionalEventHandler for SchemaDisplayHandler {
    fn handle(
        &self,
        evt: &Event,
        _: rustyline::RepeatCount,
        _: bool,
        ctx: &EventContext,
    ) -> Option<Cmd> {
        if let Some(k) = evt.get(0) {
            if *k == KeyEvent(KeyCode::Tab, Modifiers::NONE) {
                let line = ctx.line();

                // Fall through to dot-command completer for dot commands,
                // and in definition input, where there is no query to show.
                if line.starts_with('.')
                    || self.worker.road() == self::parser_worker::HelperRoad::Definitions
                {
                    return None;
                }

                let (left, _right) = self::completions::split_at_cursor(line, ctx.pos());

                // Meta-izing a prefix that does not parse builds `<junk> ^` and
                // prints a parse error, having already torn down the line to do
                // it. Fall through instead: no interrupt, no error, and Tab
                // stays available to the completer. A probe that does not
                // answer (budget exceeded, worker unavailable, helpers off)
                // falls through too.
                if self::completions::is_well_formed(&self.worker, left) != Some(true) {
                    return None;
                }

                // Save the line AND the cursor: the trigger block meta-izes the
                // prefix and restores the cursor to this offset.
                if let Ok(mut stored) = self.current_line.lock() {
                    *stored = line.to_string();
                }
                if let Ok(mut at) = self.schema_cursor.lock() {
                    *at = ctx.pos();
                }
                if let Ok(mut trigger) = self.trigger_schema_display.lock() {
                    *trigger = true;
                }
                return Some(Cmd::Interrupt);
            }
        }
        None
    }
}

// Global flag for query interruption
static QUERY_INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Run the interactive REPL
pub fn run_interactive(
    db_path: Option<String>,
    output_format: OutputFormat,
    quiet: bool,
) -> Result<()> {
    run_interactive_with_connection(db_path, output_format, quiet, None)
}

/// Run the interactive REPL with an optional existing connection
pub fn run_interactive_with_connection(
    db_path: Option<String>,
    output_format: OutputFormat,
    quiet: bool,
    connection: Option<crate::connection::ConnectionManager>,
) -> Result<()> {
    // A parser worker that died between probes is a closed pipe, which the
    // controller answers by replacing it. Under the default disposition
    // the write that finds the pipe closed would end the REPL instead.
    #[cfg(unix)]
    // SAFETY: setting a signal disposition; no handler runs Rust code.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }

    // Set up Ctrl-C handler once at the beginning
    ctrlc::set_handler(|| {
        QUERY_INTERRUPTED.store(true, Ordering::Relaxed);
    })
    .unwrap_or_else(|e| {
        crate::client::incident::warning(
            "terminal",
            delightql_types::diagnostic::Client::Terminal {
                message: format!("could not set the Ctrl-C handler: {e}"),
            },
        )
    });

    // In interactive mode, default is verbose unless quiet is specified
    let show_meta = !quiet;

    let mut repl_state =
        ReplState::new_with_connection(db_path.clone(), output_format, connection)?;
    repl_state.set_show_meta_output(show_meta, "startup");

    // The parser containment boundary: budgets from the typed config and
    // the raw incident writer. Replaces the default controller before
    // anything probes.
    let parser_worker = Arc::new(ParserWorkerController::new(
        *repl_state.config().parser_budgets(),
        Arc::clone(repl_state.config().editor_helper_policy()),
        repl_state.repl_db.clone(),
    ));
    repl_state.parser_worker = Arc::clone(&parser_worker);

    if show_meta {
        let connection = format!(
            "{}, {}",
            repl_state.engine,
            db_path.as_deref().unwrap_or("in memory")
        );
        let surface = surface::of(repl_state.repl_db.as_deref());
        print!(
            "{}",
            surface::render_welcome(&surface, env!("CARGO_PKG_VERSION"), &connection)
        );
    }

    // The editor is monochrome: the helper colors nothing and the prompt
    // carries no verdict, so the editor's highlighting hooks have nothing
    // to do and are switched off whatever NO_COLOR says.
    let completer = DotCommandCompleter::new();
    let config = rustyline::Config::builder()
        .color_mode(rustyline::ColorMode::Disabled)
        .build();
    // The session record certifies which road the prompt ran: a transcript
    // from a plain road (no tty, TERM unsupported) exercised none of the
    // per-keystroke hooks, and must not pass for one that did. The helper
    // witnesses the road from inside the editor (`DotCommandCompleter::
    // edited`), and the record is written once the first read returns.
    let edited = completer.edited();
    let mut road_recorded = false;
    let mut rl = Editor::with_config(config).context("Failed to create readline editor")?;
    rl.set_helper(Some(completer));

    // The line as it stood when a key handler interrupted the prompt.
    let current_line_storage = Arc::new(Mutex::new(String::new()));

    // Add custom event handler for Tab (schema display via META-IZE)
    let trigger_schema_display = Arc::new(Mutex::new(false));
    let schema_cursor = Arc::new(Mutex::new(0usize));
    let schema_handler = SchemaDisplayHandler {
        worker: Arc::clone(&parser_worker),
        trigger_schema_display: trigger_schema_display.clone(),
        current_line: current_line_storage.clone(),
        schema_cursor: schema_cursor.clone(),
    };
    rl.bind_sequence(
        KeyEvent(KeyCode::Tab, Modifiers::NONE),
        EventHandler::Conditional(Box::new(schema_handler)),
    );

    // Add custom event handler for Alt+Enter to insert newline
    let multiline_handler = MultiLineHandler;
    rl.bind_sequence(
        KeyEvent::alt('\r'),
        EventHandler::Conditional(Box::new(multiline_handler)),
    );

    // Test hook: C-t hangs the editor (`HangForTests`).
    if std::env::var_os("DQL_TEST_EDITOR_HANG").is_some() {
        for key in [KeyEvent::ctrl('t'), KeyEvent::ctrl('T')] {
            rl.bind_sequence(key, EventHandler::Conditional(Box::new(HangForTests)));
        }
    }

    // Main REPL loop.
    //
    // A restored line carries its cursor: `(before, after)` is exactly
    // `readline_with_initial`'s tuple, so an interrupt-and-restore round trip
    // (Tab's meta-ize) puts the caret back where the user left it. Storing
    // only the text forces it to end-of-line.
    let mut preserved_line: Option<(String, String)> = None;
    let mut multiline_buffer: Vec<String> = vec![];
    let ready = ready_signal();
    let mut readline_ordinal: u64 = 0;

    loop {
        // A REPL prompt is a recovery boundary: never present an ordinary
        // DQL prompt backed by a quarantined session. The check reads the
        // typed health report; a failed recovery is a terminal connection
        // failure, not another prompt.
        if let CommandResult::Exit = commands::prompt_recovery_boundary(&mut repl_state) {
            break;
        }

        // Show continuation prompt when buffer has content or preserved line has newlines
        let is_continuation = !multiline_buffer.is_empty()
            || preserved_line
                .as_ref()
                .map_or(false, |(l, r)| l.contains('\n') || r.contains('\n'));
        let prompt = get_prompt(repl_state.config().input_mode(), is_continuation);

        // The ready byte: a replay driver holding the other end of the
        // pipe waits for it before typing the next line. Written right
        // before the read, on every road, and nothing else changes.
        readline_ordinal += 1;
        ready.mark('R', readline_ordinal);
        ready.signal();

        let result = if let Some((before, after)) = preserved_line.take() {
            rl.readline_with_initial(prompt, (&before, &after))
        } else {
            rl.readline(prompt)
        };
        ready.mark('A', readline_ordinal);

        // The road is known once a read has run: the editing road draws the
        // prompt through the helper before it reads a key, the plain road
        // never calls the helper's hint. A session whose first read never
        // returns records no road.
        if !road_recorded {
            road_recorded = true;
            if let Some(db) = &repl_state.repl_db {
                use crate::client::context::EditorRoad;
                let road = if edited.load(Ordering::Relaxed) {
                    EditorRoad::Rich
                } else {
                    EditorRoad::Plain
                };
                db.record_editor_road(road);
            }
        }

        match result {
            Ok(line) => {
                if repl_state.config().multiline() {
                    let trimmed = line.trim();

                    if trimmed.is_empty() {
                        if multiline_buffer.is_empty() {
                            // Nothing buffered, nothing to submit — skip
                            continue;
                        }
                        // Submit the accumulated buffer
                        let full_query = multiline_buffer.join("\n");
                        multiline_buffer.clear();

                        // Add the full multi-line query as a single history entry
                        let _ = rl.add_history_entry(&full_query);

                        match process_input(full_query.trim(), &mut repl_state, &QUERY_INTERRUPTED)
                        {
                            Ok(CommandResult::Continue) => continue,
                            Ok(CommandResult::Exit) => break,
                            Err(e) => {
                                eprintln!("Error: {}", e);
                            }
                        }
                    } else if multiline_buffer.is_empty() && is_dot_command(trimmed) {
                        // Dot commands execute immediately when buffer is empty
                        let _ = rl.add_history_entry(&line);
                        match handle_dot_command(trimmed, &mut repl_state) {
                            Ok(CommandResult::Continue) => continue,
                            Ok(CommandResult::Exit) => break,
                            Err(e) => {
                                eprintln!("Error: {}", e);
                            }
                        }
                    } else {
                        // Accumulate into buffer
                        multiline_buffer.push(line.clone());
                        continue;
                    }
                } else {
                    // Multiline off — original behavior
                    if line.chars().all(|c| c.is_whitespace()) && !line.contains('\n') {
                        continue;
                    }

                    let line_to_process = line.trim();

                    let _ = rl.add_history_entry(&line);

                    match process_input(line_to_process, &mut repl_state, &QUERY_INTERRUPTED) {
                        Ok(CommandResult::Continue) => continue,
                        Ok(CommandResult::Exit) => break,
                        Err(e) => {
                            eprintln!("Error: {}", e);
                        }
                    }
                }
            }
            Err(rustyline::error::ReadlineError::Interrupted) => {
                // Check if this was triggered by Tab (schema display)
                if let Ok(trigger) = trigger_schema_display.lock() {
                    if *trigger {
                        drop(trigger);
                        if let Ok(mut trigger) = trigger_schema_display.lock() {
                            *trigger = false;
                        }

                        let saved_line = if let Ok(line) = current_line_storage.lock() {
                            line.clone()
                        } else {
                            String::new()
                        };

                        let at = schema_cursor.lock().map(|g| *g).unwrap_or(saved_line.len());
                        let (left, right) = self::completions::split_at_cursor(&saved_line, at);

                        // Meta-ize the prefix the cursor stood after — the same
                        // span the prompt was reporting on. The handler already
                        // established it is well-formed.
                        let schema_query = format!("{} ^", left.trim());
                        let _ = process_input(&schema_query, &mut repl_state, &QUERY_INTERRUPTED);

                        // Restore with the cursor where it was. `(left, right)`
                        // is readline_with_initial's (before-cursor,
                        // after-cursor); passing "" on the right
                        // silently jumps the cursor to end of line.
                        preserved_line = Some((left.to_string(), right.to_string()));
                        continue;
                    }
                }

                if !multiline_buffer.is_empty() {
                    // Discard partial multiline input
                    multiline_buffer.clear();
                    println!();
                } else {
                    println!("{}", repl_state.say(surface::Message::CtrlC, &[]));
                }
                continue;
            }
            Err(rustyline::error::ReadlineError::Eof) => {
                println!("{}", repl_state.say(surface::Message::CtrlD, &[]));
                break;
            }
            Err(err) => {
                crate::client::incident::error(
                    "terminal",
                    delightql_types::diagnostic::Client::Terminal {
                        message: format!("error reading line: {err}"),
                    },
                );
                break;
            }
        }
    }

    // Close the session while the handle — and core's findings in it —
    // is alive. The interactive road writes its three files only into a
    // directory the user named; otherwise the user is asked, and only
    // after a crash or a client error.
    {
        let mut handle = repl_state
            .dql_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        crate::client::exit::finish(Some(&mut **handle), 0);
    }
    if crate::client::exit::named_state_dir().is_none() && !ready_signal().driven() {
        offer_bug_report(&mut repl_state);
    }

    println!("{}", repl_state.say(surface::Message::Goodbye, &[]));
    Ok(())
}

/// At exit, when the session recorded a crash or a client error: ask
/// whether to write the `.bug` report, naming what it carries. Only a yes
/// writes; any other answer, Ctrl-C and Ctrl-D included, leaves nothing on
/// disk. A fresh plain editor reads the answer, so the parser helpers
/// never see it as a query.
fn offer_bug_report(repl_state: &mut ReplState) {
    let Some(db) = repl_state.repl_db.clone() else {
        return;
    };
    let primary = repl_state.db_path.clone().map(PathBuf::from);
    let (recorded, copies) = {
        let mut handle = repl_state
            .dql_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(recorded) = crate::client::exit::reportable(&db, &mut **handle).summary() else {
            return;
        };
        let (ddl_files, db_files) =
            crate::client::bug::mounted_resources(&mut **handle, primary.as_deref());
        let copies: Vec<String> = db_files
            .iter()
            .chain(&ddl_files)
            .filter_map(|path| path.file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        (recorded, copies)
    };
    let contents = if copies.is_empty() {
        "your inputs, arguments and environment".to_string()
    } else {
        format!(
            "your inputs, arguments and environment, and copies of {}",
            copies.join(", ")
        )
    };
    let directory = crate::util::asking::shown_dir(&crate::client::exit::state_dir());
    let question = repl_state.say(
        surface::Message::ReportOffer,
        &[
            ("recorded", &recorded),
            ("contents", &contents),
            ("directory", &directory),
        ],
    );
    let Ok(mut ask) = rustyline::DefaultEditor::new() else {
        return;
    };
    let consented = ask
        .readline(&question)
        .is_ok_and(|answer| crate::util::asking::consents(&answer));
    if consented {
        let _ = commands::handle_bug_command(repl_state, "");
    }
}

/// Process a line of input (dot command or query)
fn process_input(
    line: &str,
    repl_state: &mut ReplState,
    interrupted_flag: &AtomicBool,
) -> Result<CommandResult> {
    if is_dot_command(line) {
        handle_dot_command(line, repl_state)
    } else {
        process_query(line, repl_state, interrupted_flag)?;
        Ok(CommandResult::Continue)
    }
}
