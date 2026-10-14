// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `--replay-repl`: re-run a session's inputs through the REAL terminal
//! road. The driver spawns this executable's own `dql query …` as a
//! session leader on a pty it owns, types each dot command, pastes each
//! dql/ddl/sql block as a bracketed paste, types each `keys` block key by
//! key, and sends the interrupt character for each `interrupt` block. The
//! child's terminal output is copied to stdout verbatim; the child writes
//! its own session files at exit; the replay's exit code is the child's.
//!
//! The child says, on the pipe named by `DQL_REPL_READY_FD`, when it is
//! about to read a line (`\n`) and when it is about to execute a
//! submission (`x`). The driver types only at a prompt whose editor has
//! taken the terminal raw, so no keystroke is read by the cooked line
//! discipline; it interrupts only while a submission executes and the
//! terminal is cooked again, so the interrupt character is a signal.
//!
//! Every wait is bounded, the wait for the child's exit after the last
//! keystroke included. A replay that cannot finish as written is a
//! failure with a class (`stuck`, `no-exit`, `ended-early`, `interrupt`,
//! `protocol`, `io`); by the time it is reported the child's process
//! group has been killed and the child reaped.
//!
//! Given a bug tarball, `context.<MS>` supplies the original argv and
//! environment, and every database and DDL path the session named is
//! rewritten to the extracted copy. Given a bare script, the current
//! invocation's arguments and environment apply.

use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use super::context::{DEPENDENCY_CONSULTED, WORKSPACE_CONSULTED};
use super::exit::{parse_replay_script, ReplayBlock};

/// One replay, loaded: the blocks, and — from a tarball — the original
/// argv, environment and the extracted resources.
pub struct Replay {
    pub blocks: Vec<ReplayBlock>,
    pub arguments: Option<Vec<String>>,
    /// `(name, value)`; `None` is unset in the original.
    pub environment: Vec<(String, Option<String>)>,
    pub terminal: (u16, u16),
    /// Original path (as typed) → extracted copy, for argv and inputs.
    pub rewrites: Vec<(String, PathBuf)>,
    /// Keeps the extracted tarball alive for the run.
    _extracted: Option<tempfile::TempDir>,
}

impl Replay {
    /// A bare script, or a `bug-<MS>.tgz`.
    pub fn load(source: &Path) -> anyhow::Result<Replay> {
        if is_tarball(source) {
            Self::load_tarball(source)
        } else {
            let text = std::fs::read_to_string(source)
                .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", source.display()))?;
            let blocks = parse_replay_script(&text).map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(Replay {
                blocks,
                arguments: None,
                environment: Vec::new(),
                terminal: (120, 40),
                rewrites: Vec::new(),
                _extracted: None,
            })
        }
    }

    fn load_tarball(source: &Path) -> anyhow::Result<Replay> {
        let dir = tempfile::tempdir()?;
        let file = std::fs::File::open(source)
            .map_err(|e| anyhow::anyhow!("cannot open {}: {e}", source.display()))?;
        tar::Archive::new(flate2::read::GzDecoder::new(file)).unpack(dir.path())?;
        let root = std::fs::read_dir(dir.path())?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.is_dir() && p.file_name().is_some_and(|n| n.to_string_lossy().starts_with("bug-")))
            .ok_or_else(|| anyhow::anyhow!("{} holds no bug-<MS>/ directory", source.display()))?;
        let named = |prefix: &str| -> Option<PathBuf> {
            std::fs::read_dir(&root)
                .ok()?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .find(|p| p.file_name().is_some_and(|n| n.to_string_lossy().starts_with(prefix)))
        };
        let script = named("replay-script.")
            .ok_or_else(|| anyhow::anyhow!("{} holds no replay-script", source.display()))?;
        let blocks = parse_replay_script(&std::fs::read_to_string(&script)?)
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        let mut arguments: Option<Vec<String>> = None;
        let mut environment = Vec::new();
        let mut terminal = (120u16, 40u16);
        if let Some(context) = named("context.") {
            let text = std::fs::read_to_string(&context)?;
            let mut argv: Vec<(i64, String)> = Vec::new();
            for line in text.lines() {
                let Some(row) = parse_row(line) else { continue };
                match row.get("relation").and_then(|v| v.as_deref()) {
                    Some("argument") => {
                        if let (Some(Some(ordinal)), Some(Some(value))) = (row.get("ordinal"), row.get("value")) {
                            if let Ok(n) = ordinal.parse::<i64>() {
                                argv.push((n, value.clone()));
                            }
                        }
                    }
                    Some("environment") => {
                        if let Some(Some(name)) = row.get("name") {
                            let set = row.get("is_set").and_then(|v| v.as_deref()) == Some("1");
                            let value = if set { row.get("value").cloned().flatten() } else { None };
                            environment.push((name.clone(), value));
                        }
                    }
                    Some("session") => {
                        let n = |k: &str| row.get(k).and_then(|v| v.as_deref()).and_then(|v| v.parse::<u16>().ok());
                        if let (Some(c), Some(r)) = (n("terminal_columns"), n("terminal_rows")) {
                            terminal = (c, r);
                        }
                    }
                    _ => {}
                }
            }
            argv.sort_by_key(|(n, _)| *n);
            // argv[0] is the executable as invoked; the replay runs its own.
            arguments = Some(argv.into_iter().skip(1).map(|(_, v)| v).collect());
        }

        let mut rewrites = Vec::new();
        for sub in ["db", "ddl"] {
            let Ok(entries) = std::fs::read_dir(root.join(sub)) else { continue };
            for entry in entries.filter_map(|e| e.ok()) {
                let name = entry.file_name().to_string_lossy().into_owned();
                rewrites.push((name, entry.path()));
            }
        }
        Ok(Replay {
            blocks,
            arguments,
            environment,
            terminal,
            rewrites,
            _extracted: Some(dir),
        })
    }

    /// A path as the original session typed it, redirected to the
    /// extracted copy when the tarball carries a file of that name.
    fn rewrite(&self, text: &str) -> String {
        let mut out = text.to_string();
        for (name, path) in &self.rewrites {
            let target = path.display().to_string();
            // Every spelling that ends in the file name: bare, or under any
            // directory the original machine had.
            let mut result = String::new();
            let mut rest = out.as_str();
            while let Some(i) = rest.find(name.as_str()) {
                let end = i + name.len();
                let boundary_after = rest[end..].chars().next().map_or(true, |c| !is_path_char(c));
                if boundary_after {
                    // Walk back over the directory part.
                    let mut start = i;
                    let bytes = rest.as_bytes();
                    while start > 0 && is_path_char(bytes[start - 1] as char) {
                        start -= 1;
                    }
                    result.push_str(&rest[..start]);
                    result.push_str(&target);
                } else {
                    result.push_str(&rest[..end]);
                }
                rest = &rest[end..];
            }
            result.push_str(rest);
            out = result;
        }
        out
    }
}

fn is_path_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '~')
}

fn is_tarball(path: &Path) -> bool {
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    name.ends_with(".tgz") || name.ends_with(".tar.gz")
}

/// A JSONL row as written by the exit road: flat, string or null values.
/// Enough for context rows; not a JSON parser.
fn parse_row(line: &str) -> Option<std::collections::HashMap<String, Option<String>>> {
    let line = line.trim();
    let inner = line.strip_prefix('{')?.strip_suffix('}')?;
    let mut map = std::collections::HashMap::new();
    let mut rest = inner;
    loop {
        rest = rest.trim_start_matches([' ', ',']);
        if rest.is_empty() {
            break;
        }
        let (key, after) = json_string(rest)?;
        let after = after.trim_start().strip_prefix(':')?.trim_start();
        let (value, after) = if let Some(after) = after.strip_prefix("null") {
            (None, after)
        } else if after.starts_with('"') {
            let (v, a) = json_string(after)?;
            (Some(v), a)
        } else {
            let end = after.find(|c: char| c == ',' || c == '}').unwrap_or(after.len());
            (Some(after[..end].trim().to_string()), &after[end..])
        };
        map.insert(key, value);
        rest = after;
    }
    Some(map)
}

fn json_string(s: &str) -> Option<(String, &str)> {
    let mut chars = s.strip_prefix('"')?.char_indices();
    let mut out = String::new();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some((out, &s[i + 2..])),
            '\\' => match chars.next()?.1 {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'u' => {
                    let hex: String = (0..4).filter_map(|_| chars.next().map(|(_, c)| c)).collect();
                    if let Some(ch) = u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                        out.push(ch);
                    }
                }
                other => out.push(other),
            },
            c => out.push(c),
        }
    }
    None
}

/// What the driver writes to the child's terminal, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Chunk {
    /// Bytes typed or pasted at a prompt, ending `ends` readlines (0 or 1).
    Keys {
        block: String,
        bytes: Vec<u8>,
        ends: usize,
    },
    /// The interrupt character, sent while the submission the previous
    /// chunk ended is executing.
    Interrupt { block: String, dwell: Duration },
}

/// The chunks of a replay, and whether the last of them is the `.exit`
/// the driver appended because the script typed none.
#[derive(Debug)]
struct Plan {
    chunks: Vec<Chunk>,
    implicit_exit: bool,
}

impl Plan {
    fn of(replay: &Replay) -> anyhow::Result<Plan> {
        let mut chunks = Vec::new();
        let mut typed_exit = false;
        let mut previous: Option<&ReplayBlock> = None;
        for block in &replay.blocks {
            if previous
                .replace(block)
                .is_some_and(|dot| ran_by_one_off(dot, block))
            {
                continue;
            }
            let id = || block.id.clone();
            match block.kind.as_str() {
                "dot_command" => {
                    let input = replay.rewrite(&block.input);
                    if matches!(input.trim(), ".exit" | ".quit") {
                        typed_exit = true;
                    }
                    chunks.push(Chunk::Keys {
                        block: id(),
                        bytes: format!("{input}\r").into_bytes(),
                        ends: 1,
                    });
                }
                // A trace is authored notation, never a recorded path:
                // its keys are sent as written.
                "keys" => {
                    let segments = super::keys::parse_keys(&block.input)
                        .map_err(|e| anyhow::anyhow!("block {}: {e}", block.id))?;
                    let ends = segments.iter().filter(|s| s.ends_readline).count() as u64;
                    anyhow::ensure!(
                        block.argument == Some(ends),
                        "block {}: its header counts {} readlines, its keys end {ends}",
                        block.id,
                        block.argument.unwrap_or(0)
                    );
                    for segment in segments {
                        chunks.push(Chunk::Keys {
                            block: id(),
                            bytes: segment.bytes,
                            ends: usize::from(segment.ends_readline),
                        });
                    }
                }
                // A second interrupt follows the first: both wait from the
                // same executing signal, so its dwell is the longer.
                "interrupt" => {
                    anyhow::ensure!(
                        matches!(
                            chunks.last(),
                            Some(Chunk::Keys { ends: 1, .. }) | Some(Chunk::Interrupt { .. })
                        ),
                        "block {}: an interrupt must follow a submitted line or an interrupt",
                        block.id
                    );
                    chunks.push(Chunk::Interrupt {
                        block: id(),
                        dwell: Duration::from_millis(block.argument.unwrap_or(0)),
                    });
                }
                // A `sql` block has no prompt to be typed at, and pasted at
                // a DQL prompt it would replay another session.
                "sql" => anyhow::bail!(
                    "block {}: the session ran raw SQL, which the REPL no longer reads; \
                     it cannot be replayed",
                    block.id
                ),
                // dql, ddl: pasted whole, then entered, then submitted with
                // an empty line — the REPL's own multiline convention; with
                // multiline off the empty line is a no-op.
                _ => {
                    let input = replay.rewrite(&block.input);
                    chunks.push(Chunk::Keys {
                        block: id(),
                        bytes: format!("\x1b[200~{input}\x1b[201~\r").into_bytes(),
                        ends: 1,
                    });
                    chunks.push(Chunk::Keys {
                        block: id(),
                        bytes: b"\r".to_vec(),
                        ends: 1,
                    });
                }
            }
        }
        if !typed_exit {
            chunks.push(Chunk::Keys {
                block: "exit".to_string(),
                bytes: b".exit\r".to_vec(),
                ends: 1,
            });
        }
        Ok(Plan {
            chunks,
            implicit_exit: !typed_exit,
        })
    }
}

/// A one-off — a mode command (`.dql`, `.ddl`, …, any alias) with text
/// after it — records its own row and then, under the next id, the row of
/// the text it ran. Typing the dot command runs that text and records it
/// again, so its row is never typed: at the prompt it would run a second
/// time, in whatever mode the prompt is in. Which spellings are mode
/// commands, and which kind each runs as, is the registry's to say.
fn ran_by_one_off(dot: &ReplayBlock, block: &ReplayBlock) -> bool {
    let next = matches!(
        (dot.id.parse::<u64>(), block.id.parse::<u64>()),
        (Ok(a), Ok(b)) if b == a + 1
    );
    let command = dot.input.trim();
    let Some(word) = command.split_whitespace().next() else {
        return false;
    };
    let Some(mode) = crate::repl::commands::input_mode_of(word) else {
        return false;
    };
    let kind = mode.ledger_kind().as_str();
    let text = command[word.len()..].trim();
    dot.kind == "dot_command"
        && next
        && block.kind == kind
        && !text.is_empty()
        && block.input == text
}

/// How long the driver waits for the child's next sign of progress — a
/// prompt, the start of an execution, or its exit after the last
/// keystroke — before declaring the replay stuck. Generous: a replayed
/// query may be slow. `DQL_REPLAY_TIMEOUT_MS` sets it for a supervisor
/// with a budget of its own.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

fn progress_timeout() -> Duration {
    std::env::var("DQL_REPLAY_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(READY_TIMEOUT)
}

/// How long a reaped child's process group may outlive it before the
/// driver kills what remains.
const GROUP_GRACE: Duration = Duration::from_secs(1);

/// The ready pipe's two bytes: the REPL is about to read a line, and it is
/// about to execute a submission.
const READY: u8 = b'\n';
const EXECUTING: u8 = b'x';

/// The replay could not be completed as written. The class is the first
/// word a supervisor reads; the child has been killed and reaped by the
/// time one is reported.
#[derive(Debug)]
struct Failure {
    class: &'static str,
    message: String,
}

impl Failure {
    fn new(class: &'static str, message: impl Into<String>) -> Failure {
        Failure {
            class,
            message: message.into(),
        }
    }
}

/// Run the replay. `fallback_args` is the current invocation's argument
/// list (without `--replay-repl` and its value), used when the source
/// carries no context of its own.
pub fn run(source: &Path, fallback_args: &[String]) -> anyhow::Result<i32> {
    let replay = Replay::load(source)?;
    let plan = Plan::of(&replay)?;
    let exe = std::env::current_exe()?;
    let args: Vec<String> = replay
        .arguments
        .clone()
        .unwrap_or_else(|| fallback_args.to_vec())
        .into_iter()
        .map(|a| replay.rewrite(&a))
        .collect();

    // The ready pipe: the child inherits the write end and names it by
    // number; the read end stays here.
    let mut fds = [0i32; 2];
    // SAFETY: a two-int array for pipe(2).
    let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
    anyhow::ensure!(rc == 0, "pipe: {}", std::io::Error::last_os_error());
    // SAFETY: pipe(2) returned two fresh descriptors this function owns.
    let (ready_r, ready_w) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    // The child sees only the write end.
    // SAFETY: setting a flag on a descriptor this function owns.
    unsafe {
        libc::fcntl(ready_r.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
    }

    let mut command = Command::new(&exe);
    command.args(&args);
    for (name, value) in &replay.environment {
        // The machine's own PATH and HOME stay; the session directory and
        // the driver protocol are this run's, not the original's; a name
        // this build does not consult (a context from another build) is
        // left alone.
        let this_run = matches!(
            name.as_str(),
            "PATH"
                | "HOME"
                | "DQL_STATE_DIR"
                | "DQL_REPL_READY_FD"
                | "DQL_REPL_FRAME"
                | "DQL_REPLAY_TIMEOUT_MS"
        );
        if this_run || !is_consulted(name) {
            continue;
        }
        match value {
            Some(v) => {
                command.env(name, v);
            }
            None => {
                command.env_remove(name);
            }
        }
    }
    let term_ok = |t: &str| !t.is_empty() && !matches!(t, "dumb" | "cons25" | "emacs");
    let recorded_term = replay
        .environment
        .iter()
        .find(|(n, _)| n == "TERM")
        .and_then(|(_, v)| v.clone())
        .or_else(|| std::env::var("TERM").ok());
    match recorded_term.filter(|t| term_ok(t)) {
        Some(t) => command.env("TERM", t),
        None => command.env("TERM", "xterm-256color"),
    };
    command.env("DQL_REPL_READY_FD", ready_w.as_raw_fd().to_string());

    let (mut child, mut master) = spawn_on_pty(command, replay.terminal)
        .map_err(|e| anyhow::anyhow!("cannot spawn the replayed dql on a pty: {e}"))?;
    // The child holds its own write end; with ours closed, the pipe ends
    // when the child and every descendant that inherited it are gone.
    drop(ready_w);
    let group = child.id() as libc::pid_t;

    let mut stdout = std::io::stdout().lock();
    let driven = drive(&plan, &mut child, &mut master, &ready_r, &mut stdout);
    if driven.is_err() {
        kill_group(group);
        // Whatever happened, the child is reaped before the driver answers.
        let _ = child.wait();
    }
    drain(&mut master, &mut stdout, Duration::from_secs(5));
    let _ = stdout.flush();
    let outlived = !group_is_gone(group, GROUP_GRACE);
    if outlived {
        kill_group(group);
    }
    match driven {
        Err(failure) => Err(anyhow::anyhow!("replay {}: {}", failure.class, failure.message)),
        Ok(status) => {
            if outlived {
                eprintln!("replay: the child's process group outlived it and was killed");
            }
            Ok(status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(0)))
        }
    }
}

/// Type the plan into the child, one chunk per prompt, and wait for it to
/// exit. Returns the child's exit status, or the failure that stopped the
/// replay with the child still to be killed.
fn drive(
    plan: &Plan,
    child: &mut std::process::Child,
    master: &mut std::fs::File,
    ready: &OwnedFd,
    out: &mut impl Write,
) -> Result<std::process::ExitStatus, Failure> {
    let timeout = progress_timeout();
    let total = plan.chunks.len();
    let mut buf = [0u8; 4096];
    let mut next = 0usize;
    // Prompts the child has offered minus readlines the sent chunks end:
    // positive, the child waits at a prompt; zero, it is working.
    let mut credit: i64 = 0;
    let mut executing_at: Option<Instant> = None;
    let mut ready_open = true;
    let mut terminal_open = true;
    let mut last_progress = Instant::now();
    let io = |e: std::io::Error| Failure::new("io", e.to_string());
    loop {
        let mut polled = [
            libc::pollfd {
                fd: if terminal_open { master.as_raw_fd() } else { -1 },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if ready_open { ready.as_raw_fd() } else { -1 },
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // Short ticks while a chunk waits on the terminal's mode, which
        // changes without a byte on either descriptor.
        let tick = if next < total && credit >= 1 { 5 } else { 50 };
        // SAFETY: two valid pollfds for the duration of the call.
        let n = unsafe { libc::poll(polled.as_mut_ptr(), 2, tick) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(io(err));
        }
        if polled[0].revents & (libc::POLLIN | libc::POLLHUP) != 0 {
            match master.read(&mut buf) {
                Ok(0) | Err(_) => terminal_open = false,
                Ok(k) => {
                    out.write_all(&buf[..k]).map_err(io)?;
                    out.flush().map_err(io)?;
                }
            }
        }
        if polled[1].revents & (libc::POLLIN | libc::POLLHUP) != 0 {
            let mut bytes = [0u8; 64];
            // SAFETY: up to 64 bytes into a 64-byte buffer.
            let k = unsafe { libc::read(ready.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len()) };
            if k <= 0 {
                ready_open = false;
            }
            for &byte in &bytes[..k.max(0) as usize] {
                match byte {
                    READY => credit += 1,
                    EXECUTING => {
                        executing_at.get_or_insert_with(Instant::now);
                    }
                    other => {
                        return Err(Failure::new(
                            "protocol",
                            format!("the ready pipe carried byte {other:#04x}"),
                        ))
                    }
                }
                last_progress = Instant::now();
            }
        }
        if let Some(status) = child.try_wait().map_err(io)? {
            let unsent = &plan.chunks[next..];
            let only_implicit_exit = plan.implicit_exit && unsent.len() == 1;
            if unsent.is_empty() || only_implicit_exit {
                return Ok(status);
            }
            return Err(Failure::new(
                "ended-early",
                format!("the child exited ({status}) with {} of {total} chunks unsent", unsent.len()),
            ));
        }
        // A closed terminal with the child not yet reaped: the next tick
        // reaps it, or the deadline below ends the wait.
        if terminal_open {
            match plan.chunks.get(next) {
                Some(Chunk::Keys { bytes, ends, .. }) => {
                    // At a prompt, and the editor has taken the terminal raw:
                    // every byte is the editor's to read, none is classified
                    // by the cooked line discipline first.
                    if credit >= 1 && terminal_mode(master.as_raw_fd()).is_some_and(|m| !m.canonical) {
                        master.write_all(bytes).map_err(io)?;
                        master.flush().map_err(io)?;
                        credit -= *ends as i64;
                        executing_at = None;
                        next += 1;
                        last_progress = Instant::now();
                    }
                }
                Some(Chunk::Interrupt { block, dwell }) => {
                    if credit >= 1 {
                        return Err(Failure::new(
                            "interrupt",
                            format!("block {block}: the submission came back to a prompt before it could be interrupted"),
                        ));
                    }
                    let mode = terminal_mode(master.as_raw_fd());
                    if let (Some(since), Some(mode)) = (executing_at, mode) {
                        // The editor has handed the terminal back: the
                        // interrupt character is a signal, not a key.
                        if mode.canonical && mode.signals && since.elapsed() >= *dwell {
                            master.write_all(b"\x03").map_err(io)?;
                            master.flush().map_err(io)?;
                            eprintln!(
                                "replay: block {block}: interrupt sent {} ms after the executing signal (monotonic {:.6} s)",
                                since.elapsed().as_millis(),
                                monotonic_seconds()
                            );
                            next += 1;
                            last_progress = Instant::now();
                        }
                    }
                }
                None => {
                    if credit >= 1 {
                        return Err(Failure::new(
                            "no-exit",
                            "the child came back to a prompt after the final keystroke instead of exiting",
                        ));
                    }
                }
            }
        }

        if last_progress.elapsed() > timeout {
            let secs = timeout.as_secs_f64();
            return Err(if next < total {
                Failure::new(
                    "stuck",
                    format!(
                        "no progress within {secs}s with chunk {} of {total} unsent (block {})",
                        next + 1,
                        chunk_block(&plan.chunks[next])
                    ),
                )
            } else {
                Failure::new(
                    "no-exit",
                    format!("the child did not exit within {secs}s after the final keystroke"),
                )
            });
        }
    }
}

fn chunk_block(chunk: &Chunk) -> &str {
    match chunk {
        Chunk::Keys { block, .. } | Chunk::Interrupt { block, .. } => block,
    }
}

/// Spawn `command` as a session leader on a fresh pty whose slave is its
/// controlling terminal and its stdin, stdout and stderr. The process
/// group the child leads is its own: `killpg` on its pid reaches every
/// descendant that did not leave it.
fn spawn_on_pty(
    mut command: Command,
    (cols, rows): (u16, u16),
) -> std::io::Result<(std::process::Child, std::fs::File)> {
    let last = std::io::Error::last_os_error;
    // SAFETY: each call is checked; every descriptor is owned as soon as
    // it exists, so an early return closes it.
    unsafe {
        let fd = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
        if fd < 0 {
            return Err(last());
        }
        let master = OwnedFd::from_raw_fd(fd);
        libc::fcntl(master.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
        if libc::grantpt(master.as_raw_fd()) != 0 || libc::unlockpt(master.as_raw_fd()) != 0 {
            return Err(last());
        }
        let name = libc::ptsname(master.as_raw_fd());
        if name.is_null() {
            return Err(last());
        }
        let name = std::ffi::CStr::from_ptr(name).to_owned();
        let fd = libc::open(name.as_ptr(), libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC);
        if fd < 0 {
            return Err(last());
        }
        let slave = OwnedFd::from_raw_fd(fd);
        // The editor reads in raw mode and draws its own echo; between
        // prompts nothing is typed, so the line discipline echoes nothing.
        let mut termios: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(slave.as_raw_fd(), &mut termios) == 0 {
            termios.c_lflag &= !libc::ECHO;
            libc::tcsetattr(slave.as_raw_fd(), libc::TCSANOW, &termios);
        }
        set_window_size(master.as_raw_fd(), (cols, rows));
        command
            .stdin(std::process::Stdio::from(slave.try_clone()?))
            .stdout(std::process::Stdio::from(slave.try_clone()?))
            .stderr(std::process::Stdio::from(slave));
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
        let child = command.spawn()?;
        // `command` drops here with the parent's copies of the slave, so
        // the master reads end-of-file once the child's side closes.
        Ok((child, std::fs::File::from(master)))
    }
}

/// The child's terminal: canonical line editing on, and signal characters
/// live. Read through the master, which shares the slave's settings.
#[derive(Clone, Copy)]
struct TerminalMode {
    canonical: bool,
    signals: bool,
}

fn terminal_mode(master: RawFd) -> Option<TerminalMode> {
    // SAFETY: tcgetattr fills a zeroed termios; a failure is reported.
    let mut t: libc::termios = unsafe { std::mem::zeroed() };
    if unsafe { libc::tcgetattr(master, &mut t) } != 0 {
        return None;
    }
    Some(TerminalMode {
        canonical: t.c_lflag & libc::ICANON != 0,
        signals: t.c_lflag & libc::ISIG != 0,
    })
}

fn kill_group(group: libc::pid_t) {
    // SAFETY: a signal to the process group the child leads; ESRCH when
    // it is already gone is the outcome wanted.
    unsafe {
        libc::killpg(group, libc::SIGKILL);
    }
}

/// Whether the group has no members left, waiting up to `grace`.
fn group_is_gone(group: libc::pid_t, grace: Duration) -> bool {
    let until = Instant::now() + grace;
    loop {
        // SAFETY: signal 0 probes for existence and delivers nothing.
        if unsafe { libc::killpg(group, 0) } != 0 {
            return true;
        }
        if Instant::now() >= until {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Copy what the child said last, until its terminal closes. Bounded: a
/// descendant still holding the terminal cannot keep the driver here.
fn drain(master: &mut std::fs::File, out: &mut impl Write, budget: Duration) {
    let until = Instant::now() + budget;
    let mut buf = [0u8; 4096];
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let mut polled = [libc::pollfd {
            fd: master.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        }];
        let wait = left.min(Duration::from_millis(500)).as_millis() as i32;
        // SAFETY: one valid pollfd for the duration of the call.
        if unsafe { libc::poll(polled.as_mut_ptr(), 1, wait) } <= 0 {
            return;
        }
        match master.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(k) => {
                if out.write_all(&buf[..k]).is_err() {
                    return;
                }
            }
        }
    }
}

fn monotonic_seconds() -> f64 {
    // SAFETY: clock_gettime fills a zeroed timespec.
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts);
    }
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

fn set_window_size(fd: i32, (cols, rows): (u16, u16)) {
    let ws = libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCSWINSZ reads a winsize; a failure changes nothing.
    unsafe {
        libc::ioctl(fd, libc::TIOCSWINSZ, &ws);
    }
}

/// The argument list of the current invocation with `--replay-repl` and
/// its value removed: what the child runs when the source carries no
/// context.
pub fn arguments_without_replay(argv: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut skip = false;
    for a in argv.iter().skip(1) {
        if skip {
            skip = false;
            continue;
        }
        if a == "--replay-repl" {
            skip = true;
            continue;
        }
        if let Some(_) = a.strip_prefix("--replay-repl=") {
            continue;
        }
        out.push(a.clone());
    }
    out
}

/// The census of names the environment rows may carry — a context row
/// naming anything else is from a different build and is refused, so
/// the replay never sets a variable this build would not read.
pub fn is_consulted(name: &str) -> bool {
    WORKSPACE_CONSULTED.contains(&name) || DEPENDENCY_CONSULTED.iter().any(|(n, _)| *n == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_rows_parse_with_nulls_and_escapes() {
        let row = parse_row(
            r#"{"relation": "environment", "name": "TERM", "is_set": "1", "value": "xterm-256color", "x": null}"#,
        )
        .unwrap();
        assert_eq!(row["name"].as_deref(), Some("TERM"));
        assert_eq!(row["value"].as_deref(), Some("xterm-256color"));
        assert_eq!(row["x"], None);
    }

    #[test]
    fn paths_are_rewritten_to_the_extracted_copies() {
        let replay = Replay {
            blocks: vec![],
            arguments: None,
            environment: vec![],
            terminal: (80, 24),
            rewrites: vec![("main.db".into(), PathBuf::from("/tmp/x/db/main.db"))],
            _extracted: None,
        };
        assert_eq!(replay.rewrite("/home/u/data/main.db"), "/tmp/x/db/main.db");
        assert_eq!(replay.rewrite("main.db"), "/tmp/x/db/main.db");
        assert_eq!(
            replay.rewrite("mount!(\"~/data/main.db\", \"m\")(*)"),
            "mount!(\"/tmp/x/db/main.db\", \"m\")(*)"
        );
        assert_eq!(replay.rewrite("main.dbx"), "main.dbx", "not a boundary");
    }

    #[test]
    fn only_the_row_a_one_off_ran_goes_untyped() {
        let block = |id: &str, kind: &str, input: &str| ReplayBlock {
            id: id.into(),
            kind: kind.into(),
            argument: None,
            input: input.into(),
        };
        let replay = Replay {
            blocks: vec![
                block("1", "dot_command", ".ddl"),
                block("2", "ddl", "g(*) :- x(*)"),
                block("3", "dot_command", ".dql  y(*)"),
                block("4", "dql", "y(*)"),
                block("5", "dql", "y(*)"),
                block("6", "dot_command", ".dql x(*)"),
                block("8", "dql", "x(*)"),
                block("9", "dot_command", ".ddl f(*) :- x(*)"),
                block("10", "dql", "f(*) :- x(*)"),
            ],
            arguments: None,
            environment: vec![],
            terminal: (80, 24),
            rewrites: vec![],
            _extracted: None,
        };
        let typed: Vec<String> = Plan::of(&replay)
            .unwrap()
            .chunks
            .iter()
            .filter_map(|chunk| match chunk {
                Chunk::Keys { block, .. } => Some(block.clone()),
                Chunk::Interrupt { .. } => None,
            })
            .fold(Vec::new(), |mut seen, block| {
                if seen.last() != Some(&block) {
                    seen.push(block);
                }
                seen
            });
        // 4 is the run of 3; 2 follows a mode switch, 5 was typed again, 8
        // is not the next row, and 10 is not the kind `.ddl` runs as.
        assert_eq!(typed, ["1", "2", "3", "5", "6", "8", "9", "10", "exit"]);
    }

    /// Every spelling the registry gives a mode, aliases included: its
    /// one-off's run goes untyped, while the same text typed again and a
    /// row after the bare command are typed.
    /// A `sql` block is refused by name.
    #[test]
    fn a_recorded_sql_row_is_refused() {
        let replay = Replay {
            blocks: vec![ReplayBlock {
                id: "4".into(),
                kind: "sql".into(),
                argument: None,
                input: "select 1".into(),
            }],
            arguments: None,
            environment: vec![],
            terminal: (80, 24),
            rewrites: vec![],
            _extracted: None,
        };
        let refusal = Plan::of(&replay).err().expect("refused").to_string();
        assert!(
            refusal.contains("block 4") && refusal.contains("raw SQL"),
            "{refusal}"
        );
    }

    #[test]
    fn every_mode_spelling_one_offs_once() {
        let block = |id: &str, kind: &str, input: &str| ReplayBlock {
            id: id.into(),
            kind: kind.into(),
            argument: None,
            input: input.into(),
        };
        let mut spellings = Vec::new();
        for cmd in crate::repl::commands::DOT_COMMANDS {
            let Some(mode) = cmd.mode else {
                continue;
            };
            let kind = mode.ledger_kind().as_str();
            for spelling in std::iter::once(cmd.name).chain(cmd.aliases.iter().copied()) {
                spellings.push(spelling);
                let replay = Replay {
                    blocks: vec![
                        block("1", "dot_command", &format!("{spelling} x(*)")),
                        block("2", kind, "x(*)"),
                        block("3", kind, "x(*)"),
                        block("4", "dot_command", spelling),
                        block("5", kind, "x(*)"),
                    ],
                    arguments: None,
                    environment: vec![],
                    terminal: (80, 24),
                    rewrites: vec![],
                    _extracted: None,
                };
                let mut typed: Vec<String> = Vec::new();
                for chunk in Plan::of(&replay).unwrap().chunks {
                    if let Chunk::Keys { block, .. } = chunk {
                        if typed.last() != Some(&block) {
                            typed.push(block);
                        }
                    }
                }
                assert_eq!(typed, ["1", "3", "4", "5", "exit"], "{spelling}");
            }
        }
        assert!(
            spellings.contains(&".dql"),
            "an alias among them: {spellings:?}"
        );
    }

    #[test]
    fn an_interrupt_follows_a_submission_or_another_interrupt() {
        let block = |id: &str, kind: &str, argument: Option<u64>| ReplayBlock {
            id: id.into(),
            kind: kind.into(),
            argument,
            input: if kind == "dql" {
                "x(*)".into()
            } else {
                String::new()
            },
        };
        let plan = |blocks: Vec<ReplayBlock>| {
            Plan::of(&Replay {
                blocks,
                arguments: None,
                environment: vec![],
                terminal: (80, 24),
                rewrites: vec![],
                _extracted: None,
            })
        };
        let twice = plan(vec![
            block("1", "dql", None),
            block("2", "interrupt", Some(300)),
            block("3", "interrupt", Some(3000)),
        ])
        .unwrap();
        let dwells: Vec<u128> = twice
            .chunks
            .iter()
            .filter_map(|chunk| match chunk {
                Chunk::Interrupt { dwell, .. } => Some(dwell.as_millis()),
                Chunk::Keys { .. } => None,
            })
            .collect();
        assert_eq!(dwells, [300, 3000]);
        assert!(plan(vec![block("1", "interrupt", Some(300))]).is_err());
    }

    #[test]
    fn the_replay_flag_is_stripped_from_the_fallback_arguments() {
        let argv: Vec<String> = ["dql", "query", "--db", "x.db", "--replay-repl", "s.txt", "-f", "json"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(arguments_without_replay(&argv), ["query", "--db", "x.db", "-f", "json"]);
    }
}
