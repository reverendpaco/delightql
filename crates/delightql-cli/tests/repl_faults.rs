// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! L4: seeded fault injection into in-process REPL sequences, judged by the
//! recovery outcomes.
//!
//! The faults are the worker seams (a stalled request, workers that hang on
//! every request, workers that panic on every request) and the session's
//! quarantine latch. The latch has no public trigger, so a wrapper around
//! the REPL's REAL handle reports `Quarantined` when armed and otherwise
//! delegates everything — the recovery under test (the real reset, the
//! re-mount of the user's database, the `repl::*` reinstall, the boundary's
//! decision) is the production road. Swapping in a controller whose workers
//! hang or panic, and back, is the harness's own move; the REPL never does.
//!
//! The outcomes, checked as each fault lands:
//! - a timed-out optional probe kills and replaces the worker and trips the
//!   helper breaker once per armed period: the option row turns false with
//!   an `auto:<operation> timeout incident=…` source, and every optional
//!   probe after it answers `Disabled` without touching a worker;
//! - a timed-out (or panicking, or hung) preflight refuses the submission —
//!   its ledger row closes `refused` — records the refusal and its evidence,
//!   and leaves the breaker exactly as it was;
//! - a panic answers, never kills: it is recorded as a `panic` incident and
//!   never trips the breaker;
//! - a quarantined session is replaced before the next prompt (healthy, the
//!   user's database mounted again, `repl::*` answering), or, when the reset
//!   fails, the boundary closes the REPL instead of presenting a prompt.
//! Between faults, ordinary submissions must succeed or fail as answers,
//! never escape as panics, and every ledger row closes.
//!
//! The events are written to the target's temporary directory as they are
//! chosen. `DQL_L4_SEED`, `DQL_L4_EVENTS` and `DQL_L4_SEQUENCES` drive the
//! ignored long form. `DQL_L4_PLANT=stuck-latch` makes the wrapper's reset
//! report success and leave the session quarantined — the defect class the
//! boundary's checks exist for — to show the lane recognizes it.

#![cfg(feature = "repl")]

mod repl_lanes;

use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use delightql_cli::exec_ng::run_dql_query;
use delightql_cli::repl::commands::{
    handle_dot_command, process_query, prompt_recovery_boundary, CommandResult, ReplState,
};
use delightql_cli::repl::config::ReplParserOperation;
use delightql_cli::repl::parser_worker::ProbeOutcome;
use delightql_cli::repl::worker::WorkerResult;
use delightql_core::api::{
    DqlHandle, DqlSession, ServerRelay, SessionHealthReport, SessionHooks, SessionRecovery,
};
use repl_lanes::{controller, core_queries, fresh_state, occurrences, option_row, Rng};

/// The quarantine latch, as the harness arms it.
#[derive(Default)]
struct Latch {
    armed: bool,
    recovery_fails: bool,
}

/// The REPL's own handle, reporting `Quarantined` while the latch is armed.
struct Quarantinable {
    inner: Box<dyn DqlHandle>,
    latch: Arc<Mutex<Latch>>,
}

impl DqlHandle for Quarantinable {
    fn session(&mut self) -> Result<Box<dyn DqlSession + '_>, String> {
        self.inner.session()
    }
    fn session_with_hooks(
        &mut self,
        hooks: SessionHooks,
    ) -> Result<Box<dyn DqlSession + '_>, String> {
        self.inner.session_with_hooks(hooks)
    }
    fn observation_session(&mut self) -> Result<Box<dyn DqlSession + '_>, String> {
        self.inner.observation_session()
    }
    fn create_relay(&mut self) -> Result<Box<dyn ServerRelay + '_>, String> {
        self.inner.create_relay()
    }
    fn selftest(&self) -> Vec<delightql_core::diagnostics::DiagnosticFinding> {
        self.inner.selftest()
    }
    fn bind_static_bytes(&mut self, name: &str, bytes: &'static [u8]) -> Result<(), String> {
        self.inner.bind_static_bytes(name, bytes)
    }
    fn bind_owned_bytes(&mut self, name: &str, bytes: Vec<u8>) -> Result<(), String> {
        self.inner.bind_owned_bytes(name, bytes)
    }
    fn set_danger_overrides(&mut self, specs: &[String]) -> Result<(), String> {
        self.inner.set_danger_overrides(specs)
    }
    fn session_health(&self) -> SessionHealthReport {
        if self.latch.lock().unwrap().armed {
            return SessionHealthReport::Quarantined {
                operation: "an injected external effect".to_string(),
                message: "the harness armed the quarantine latch".to_string(),
            };
        }
        self.inner.session_health()
    }
    fn recover_session(&mut self) -> Result<SessionRecovery, String> {
        {
            let mut latch = self.latch.lock().unwrap();
            if latch.armed && latch.recovery_fails {
                return Err("the harness made the reset fail".to_string());
            }
            if std::env::var("DQL_L4_PLANT").as_deref() != Ok("stuck-latch") {
                latch.armed = false;
            }
        }
        self.inner.recover_session()
    }
}

/// Holds the slot while the real handle moves into the wrapper.
struct Vacant;

impl DqlHandle for Vacant {
    fn session(&mut self) -> Result<Box<dyn DqlSession + '_>, String> {
        Err("vacant".into())
    }
    fn session_with_hooks(&mut self, _: SessionHooks) -> Result<Box<dyn DqlSession + '_>, String> {
        Err("vacant".into())
    }
    fn create_relay(&mut self) -> Result<Box<dyn ServerRelay + '_>, String> {
        Err("vacant".into())
    }
    fn session_health(&self) -> SessionHealthReport {
        SessionHealthReport::Healthy
    }
    fn recover_session(&mut self) -> Result<SessionRecovery, String> {
        Err("vacant".into())
    }
}

fn wrap(state: &ReplState) -> Arc<Mutex<Latch>> {
    let latch = Arc::new(Mutex::new(Latch::default()));
    let mut slot = state.dql_handle.lock().unwrap();
    let inner = std::mem::replace(&mut *slot, Box::new(Vacant));
    *slot = Box::new(Quarantinable {
        inner,
        latch: Arc::clone(&latch),
    });
    latch
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Submit,
    StallPreflight,
    StallOptional(ReplParserOperation),
    Optional(ReplParserOperation),
    Rearm,
    PanickingWorkers,
    HangingWorkers,
    Quarantine,
    QuarantineFails,
}

const OPTIONAL: [ReplParserOperation; 1] = [ReplParserOperation::PromptWellFormed];

/// Every fault once, in a seeded order, before the random events: a seed
/// cannot leave a kind untested. A trip, a re-arm and a second trip stay in
/// that order, so two armed periods are always crossed.
fn agenda(rng: &mut Rng) -> Vec<Event> {
    let op = *rng.pick(&OPTIONAL);
    let mut singles = vec![
        Event::StallPreflight,
        Event::PanickingWorkers,
        Event::HangingWorkers,
        Event::Quarantine,
        Event::Optional(op),
        Event::Submit,
    ];
    for i in (1..singles.len()).rev() {
        singles.swap(i, rng.below(i + 1));
    }
    let at = rng.below(singles.len() + 1);
    let periods = [
        Event::StallOptional(op),
        Event::Rearm,
        Event::StallOptional(*rng.pick(&OPTIONAL)),
    ];
    singles.splice(at..at, periods);
    singles
}

fn choose(rng: &mut Rng, slow: &mut usize) -> Event {
    let op = *rng.pick(&OPTIONAL);
    loop {
        let event = match rng.below(20) {
            0..=7 => Event::Submit,
            8 => Event::StallPreflight,
            9..=10 => Event::StallOptional(op),
            11..=12 => Event::Optional(op),
            13..=14 => Event::Rearm,
            15 => Event::PanickingWorkers,
            16 => Event::HangingWorkers,
            _ => Event::Quarantine,
        };
        // A refused preflight waits out its whole budget; a few per
        // sequence say what many would.
        if matches!(event, Event::StallPreflight | Event::HangingWorkers) {
            if *slow >= 2 {
                continue;
            }
            *slow += 1;
        }
        return event;
    }
}

struct Run<'a> {
    seed: u64,
    n: usize,
    event: Event,
    record: &'a Path,
}

impl Run<'_> {
    fn fail(&self, why: String) -> ! {
        panic!(
            "L4 seed {}, event {} ({:?}): {why}\n  the events: {}",
            self.seed,
            self.n,
            self.event,
            self.record.display()
        )
    }
}

/// The generation after one kill and replacement: a worker spawns on the
/// first request, so a controller that had none spawns two.
fn replaced(generation: u64) -> u64 {
    generation.max(1) + 1
}

fn helpers(state: &ReplState) -> bool {
    state.config().editor_helpers_enabled()
}

/// Submit and return the ledger row it closed.
fn submit(run: &Run, state: &mut ReplState, text: &str) -> (String, Option<String>) {
    let db = state.repl_db.clone().unwrap();
    let before = db.history_rows().unwrap().len();
    let flag = AtomicBool::new(false);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        process_query(text, state, &flag)
    }));
    if result.is_err() {
        run.fail("a panic escaped dispatch".into());
    }
    let rows = db.history_rows().unwrap();
    if rows.len() != before + 1 {
        run.fail(format!(
            "the ledger grew by {} rows for one submission",
            rows.len() - before
        ));
    }
    let row = rows.last().unwrap();
    if row.input != text || row.completed_at.is_none() || row.outcome == "started" {
        run.fail(format!(
            "the ledger row {:?} for {text:?} did not close ({})",
            row.input, row.outcome
        ));
    }
    (row.outcome.clone(), row.error.clone())
}

/// The preflight refusal: the row closed `refused` for `why`, the
/// breaker exactly as it was.
fn expect_refusal(run: &Run, state: &mut ReplState, text: &str, why: &str) {
    let breaker = option_row(state.repl_db.as_deref().unwrap(), "editor_parser_helpers");
    let enabled = helpers(state);
    let (outcome, error) = submit(run, state, text);
    if outcome != "refused" || !error.as_deref().unwrap_or("").contains(why) {
        run.fail(format!(
            "the submission closed {outcome} ({error:?}), not refused for '{why}'"
        ));
    }
    if helpers(state) != enabled
        || option_row(state.repl_db.as_deref().unwrap(), "editor_parser_helpers") != breaker
    {
        run.fail("a preflight moved the helper breaker".into());
    }
}

/// The optional-probe timeout: the breaker trips if it was armed, and
/// the next optional probe answers Disabled.
fn expect_optional_timeout(
    run: &Run,
    state: &mut ReplState,
    op: ReplParserOperation,
    trips: &mut usize,
) {
    let db = state.repl_db.clone().unwrap();
    let armed = helpers(state);
    let generation = state.parser_worker.current_generation();
    let outcome = state.parser_worker.probe(op, "users(*)", None);
    if !armed {
        if !matches!(outcome, ProbeOutcome::Disabled) {
            run.fail(format!("a disarmed optional probe answered {outcome:?}"));
        }
        return;
    }
    if !matches!(outcome, ProbeOutcome::TimedOut) {
        run.fail(format!("a stalled optional probe answered {outcome:?}"));
    }
    if state.parser_worker.current_generation() != replaced(generation) {
        run.fail("the stalled worker was not replaced".into());
    }
    let (value, source) = option_row(&db, "editor_parser_helpers");
    let want = format!("auto:{} timeout incident=", op.as_str());
    if helpers(state) || value != "false" || !source.starts_with(&want) {
        run.fail(format!("the breaker did not trip: {value} from {source:?}"));
    }
    *trips += 1;
    for op in OPTIONAL {
        if !matches!(
            state.parser_worker.probe(op, "users(*)", None),
            ProbeOutcome::Disabled
        ) {
            run.fail(format!("{} reached a worker after the trip", op.as_str()));
        }
    }
    if option_row(&db, "editor_parser_helpers") != (value, source) {
        run.fail("the breaker tripped twice in one armed period".into());
    }
}

fn run_sequence(seed: u64, events: usize, record: &Path) {
    let (mut state, db, _world) = fresh_state();
    let latch = wrap(&state);
    let queries = core_queries();
    let mut rng = Rng(seed);
    let mut log = std::fs::File::create(record).unwrap();
    writeln!(log, "L4 seed {seed}").unwrap();
    let (mut slow, mut trips, mut panics) = (2usize, 0usize, 0i64);
    let ends_terminal = rng.chance(30);
    let mut agenda = agenda(&mut rng).into_iter();

    for n in 1..=events {
        let event = match agenda.next() {
            _ if n == events && ends_terminal => Event::QuarantineFails,
            Some(event) => event,
            None => choose(&mut rng, &mut slow),
        };
        let text = rng.pick(&queries).clone();
        writeln!(log, "{n} {event:?} {text:?}").unwrap();
        log.flush().unwrap();
        let run = Run {
            seed,
            n,
            event,
            record,
        };

        // An ordinary prompt first, unless this event is the quarantine.
        if !matches!(event, Event::Quarantine | Event::QuarantineFails)
            && !matches!(
                prompt_recovery_boundary(&mut state),
                CommandResult::Continue
            )
        {
            run.fail("the boundary closed a healthy REPL".into());
        }

        match event {
            Event::Submit => {
                let (outcome, error) = submit(&run, &mut state, &text);
                if !matches!(outcome.as_str(), "succeeded" | "failed") {
                    run.fail(format!(
                        "an ordinary submission closed {outcome} ({error:?})"
                    ));
                }
            }
            Event::StallPreflight => {
                let before = occurrences(&db, "road = 'preflight'");
                let evidence = occurrences(
                    &db,
                    "operation = 'submission_preflight' AND containment = 'worker_kill'",
                );
                let generation = state.parser_worker.current_generation();
                state.parser_worker.stall_next_request_for_tests();
                expect_refusal(&run, &mut state, &text, "budget");
                if occurrences(&db, "road = 'preflight'") != before + 1
                    || occurrences(
                        &db,
                        "operation = 'submission_preflight' AND containment = 'worker_kill'",
                    ) != evidence + 1
                {
                    run.fail(
                        "a timed-out preflight did not record its refusal and its evidence".into(),
                    );
                }
                if state.parser_worker.current_generation() != replaced(generation) {
                    run.fail("the stalled worker was not replaced".into());
                }
            }
            Event::StallOptional(op) => {
                if helpers(&state) {
                    state.parser_worker.stall_next_request_for_tests();
                }
                expect_optional_timeout(&run, &mut state, op, &mut trips);
            }
            Event::Optional(op) => {
                match (helpers(&state), state.parser_worker.probe(op, &text, None)) {
                    (true, ProbeOutcome::Answer(answer)) => {
                        let fits = matches!(
                            (op, &answer),
                            (
                                ReplParserOperation::PromptWellFormed,
                                WorkerResult::WellFormed { .. }
                            )
                        );
                        if !fits {
                            run.fail(format!("{} answered {answer:?}", op.as_str()));
                        }
                    }
                    (false, ProbeOutcome::Disabled) => {}
                    (enabled, outcome) => run.fail(format!(
                        "helpers {enabled}: {} answered {outcome:?}",
                        op.as_str()
                    )),
                }
            }
            Event::Rearm => {
                handle_dot_command(".repl helpers on", &mut state).unwrap();
                if !helpers(&state)
                    || option_row(&db, "editor_parser_helpers")
                        != ("true".into(), ".repl helpers".into())
                {
                    run.fail("`.repl helpers on` did not arm the breaker".into());
                }
            }
            Event::PanickingWorkers => {
                let panicking = controller(&state);
                panicking.panic_workers_for_tests();
                let normal = std::mem::replace(&mut state.parser_worker, Arc::new(panicking));
                let breaker = option_row(&db, "editor_parser_helpers");
                expect_refusal(&run, &mut state, &text, "panicked");
                panics += 1;
                if helpers(&state) {
                    match state.parser_worker.probe(
                        ReplParserOperation::PromptWellFormed,
                        &text,
                        None,
                    ) {
                        ProbeOutcome::Panicked { .. } => panics += 1,
                        outcome => {
                            run.fail(format!("a panicking worker's probe answered {outcome:?}"))
                        }
                    }
                }
                if option_row(&db, "editor_parser_helpers") != breaker {
                    run.fail("a panic tripped the breaker".into());
                }
                if state.parser_worker.current_generation() != 1 {
                    run.fail("a panic killed its worker".into());
                }
                state.parser_worker = normal;
            }
            Event::HangingWorkers => {
                let hanging = controller(&state);
                hanging.hang_workers_for_tests();
                let normal = std::mem::replace(&mut state.parser_worker, Arc::new(hanging));
                expect_refusal(&run, &mut state, &text, "budget");
                expect_optional_timeout(
                    &run,
                    &mut state,
                    ReplParserOperation::PromptWellFormed,
                    &mut trips,
                );
                state.parser_worker = normal;
            }
            Event::Quarantine => {
                latch.lock().unwrap().armed = true;
                if !matches!(
                    prompt_recovery_boundary(&mut state),
                    CommandResult::Continue
                ) {
                    run.fail("a recoverable quarantine closed the REPL".into());
                }
                let health = state.dql_handle.lock().unwrap().session_health();
                if health != SessionHealthReport::Healthy || !state.repl_namespace_available {
                    run.fail(format!(
                        "after recovery: {health:?}, repl::* available {}",
                        state.repl_namespace_available
                    ));
                }
                {
                    let mut handle = state.dql_handle.lock().unwrap();
                    let mut session = handle.session().unwrap();
                    let sessions = run_dql_query("repl::context.session(*)", &mut *session)
                        .unwrap_or_else(|e| run.fail(format!("repl::* after recovery: {e}")));
                    if sessions.rows.len() != 1 {
                        run.fail("repl::context.session lost its row".into());
                    }
                }
                // The user's database is mounted again: its tables answer.
                let (outcome, error) = submit(&run, &mut state, "users(*)");
                if outcome != "succeeded" {
                    run.fail(format!(
                        "after recovery the user's database does not answer: {outcome} {error:?}"
                    ));
                }
            }
            Event::QuarantineFails => {
                {
                    let mut armed = latch.lock().unwrap();
                    armed.armed = true;
                    armed.recovery_fails = true;
                }
                if !matches!(prompt_recovery_boundary(&mut state), CommandResult::Exit) {
                    run.fail("a failed reset presented a prompt".into());
                }
                if state.dql_handle.lock().unwrap().session_health() == SessionHealthReport::Healthy
                {
                    run.fail("a failed reset cleared the quarantine".into());
                }
                break;
            }
        }

        if occurrences(&db, "kind = 'panic'") != panics {
            run.fail(format!(
                "{} panic incidents for {panics} injected",
                occurrences(&db, "kind = 'panic'")
            ));
        }
        if db
            .history_rows()
            .unwrap()
            .iter()
            .any(|row| row.completed_at.is_none())
        {
            run.fail("a ledger row is still open".into());
        }
    }
    writeln!(log, "done: {trips} breaker trips, {panics} panics").unwrap();
    eprintln!(
        "L4 seed {seed}: {trips} breaker trips, {panics} panics, {} ledger rows",
        db.history_rows().unwrap().len()
    );
}

fn run_bounded(seed: u64, events: usize, deadline: Duration) {
    repl_lanes::bounded(
        "repl-l4",
        &format!("seed-{seed}.txt"),
        deadline,
        move |record| run_sequence(seed, events, record),
    );
}

#[test]
fn seeded_faults_meet_the_ruled_outcomes() {
    for seed in 1..=3 {
        run_bounded(seed, 24, Duration::from_secs(240));
    }
}

/// The long form: `DQL_L4_SEED` (default 1000), `DQL_L4_SEQUENCES` (8),
/// `DQL_L4_EVENTS` (60).
#[test]
#[ignore = "a seeded campaign; run with --ignored and the DQL_L4_* variables"]
fn a_long_seeded_fault_campaign_meets_the_ruled_outcomes() {
    let var = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let first = var("DQL_L4_SEED", 1000);
    for seed in first..first + var("DQL_L4_SEQUENCES", 8) {
        run_bounded(
            seed,
            var("DQL_L4_EVENTS", 60) as usize,
            Duration::from_secs(900),
        );
    }
}
