// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The pump — plays a `CompiledPlan` entry list (receipt algebra).
//!
//! `handle_query` compiles every goal. A `Route::Query` statement's
//! `CompiledQuery` runs its assertions → emits → primary sequence through
//! `execute_compiled`; a `Route::Program` statement's `CompiledPlan` is
//! played by the pump (`play_plan` in `relay/entry.rs`), that loop
//! generalized to iterate an ordered `PlanEntry` list. Also exercised by
//! `relay/pump_tests.rs` over hand-constructed plans.
//!
//! Protocol shape: the run's return value is
//! the ONE wire response — the FINAL `ShippedStatement`'s result set,
//! delivered on the existing Query → Header cycle. Every OTHER shipped
//! result set (`stdout!`) delivers live through the hook side channel
//! (`RelayHooks::on_ship`), the same machinery emit streams already ride.
//! No wire-protocol change.

use delightql_protocol::{QueryResponse, ServerTerm, Transport};

use super::{error_term, stopped, BufferedResult, EagerBuffer, ExecutionFailure, RelayParty};
use crate::diagnostic::{Authored, Runtime};
use crate::pipeline::{
    compiled_query::{CompiledPlan, PlanEntry},
    verdict,
};

/// An execution failure's wire term: the one projection of the typed
/// diagnostic, whether this process minted it or admitted it at ingress.
fn connection_error(failure: ExecutionFailure) -> ServerTerm {
    error_term(&failure)
}

/// What playing a plan answered, and how many of its runs had committed
/// when it answered. A failure in a later run leaves the earlier runs
/// committed; their consequences — created objects above all — are the
/// session's to account for.
pub(super) struct Played {
    pub(super) term: ServerTerm,
    pub(super) committed_runs: usize,
}

impl<'a, T: Transport> RelayParty<'a, T> {
    fn observe_assertion_verdict(
        &mut self,
        verdict: verdict::Verdict,
        run_id: &str,
    ) -> Result<(), String> {
        self.system
            .record_assertion_verdict(&verdict, run_id)
            .map_err(|error| error.to_string())?;
        if let Some(ref mut hook) = self.hooks.on_verdict {
            hook(&verdict);
        }
        Ok(())
    }

    /// Assertion observation is part of the directive contract. If the
    /// bootstrap ledger cannot accept a verdict, the run cannot report
    /// success and the session health becomes uncertain until reset. A
    /// failing assertion still keeps its primary assertion identity; its
    /// message reports the latched observation incident.
    fn quarantine_assertion_observation(&mut self, failure: String) {
        self.system
            .quarantine_session("assertion verdict observation", failure);
    }

    fn session_health_error(&self) -> ServerTerm {
        let error = self
            .system
            .require_healthy()
            .expect_err("session-health error requested while healthy");
        error_term(&error)
    }

    /// The plan's answer alone, for tests that play hand-built plans.
    #[cfg(test)]
    pub(crate) fn handle_plan(&mut self, plan: &CompiledPlan) -> ServerTerm {
        self.play(plan).term
    }

    /// Play a `CompiledPlan` start to finish (the pump).
    ///
    /// Behavior, each piece pinned by the named test in
    /// `relay/pump_tests.rs`:
    ///
    /// - Entries execute first to last on their own routed connection
    ///   (`plays_entries_in_order_and_returns_final_ship`,
    ///   `routes_entries_per_connection`).
    /// - The typed walk: a typed plan's steps partition the body;
    ///   at each step's first entry the pump samples the step's
    ///   requirement edges at the dependent through a count(*)
    ///   wrapper, and DECLINES the whole statement stream when any edge
    ///   is closed. exit! is an ordinary Absent edge, on later
    ///   runs' steps too; bracket edges always run, so an exit-taken run
    ///   still commits (graceful exit, not abort)
    ///   (`exit_absent_edges_skip_later_steps_not_the_cleanup`,
    ///   `typed_walk_declines_steps_with_closed_present_edges`,
    ///   `untyped_plans_have_no_exit_machinery`).
    /// - Transaction brackets: a typed plan's runs each open and commit
    ///   their own bracket on their routed connection, in authored order; an
    ///   untyped plan's `BeginTransaction` / `CommitTransaction` entries do
    ///   the same. A run that committed stays committed whatever a later run
    ///   does (`one_plan_commits_each_run_before_a_later_abort`).
    ///   UNIFORM on all engines: the FIRST
    ///   statement error inside a plan is plan-abort — the pump issues
    ///   ROLLBACK on the open bracket's connection, stops executing
    ///   entries, and surfaces the failing statement's TRUE error (PgParty
    ///   does not mask it as 25P02; post-first-failure
    ///   statements WOULD legitimately answer 25P02 on PG and "transaction
    ///   is aborted" on DuckDB — abort-on-first-error is what prevents
    ///   ever sending one)
    ///   (`bracket_commits_on_success`,
    ///   `bracket_rolls_back_on_mid_bracket_statement_error`; live on PG
    ///   by `pg_aborting_plan_surfaces_the_true_error_and_rolls_back` in
    ///   crates/delightql-cli/tests/effects_on_targets.rs).
    /// - DuckDB single-writable-attach: one DuckDB transaction may
    ///   write only ONE attached catalog. UNREACHABLE through the pump:
    ///   every DuckDB mount is its own direct-open
    ///   fatboy child (the fatboy relay's introspector: "No ATTACH semantics through the
    ///   fatboy"), and a plan spanning two connections already refuses at
    ///   compile (`effect/plan/cross_connection`). If ATTACH-mounts ever
    ///   arrive, a plan writing two attached catalogs must become a
    ///   compile refusal — capability-matrix territory, not a pump fix.
    /// - Assertions abort the run on failure exactly as `execute_compiled`
    ///   does — same verdict hooks, same error identity and message shape
    ///   (`assertion_abort_rolls_back_skips_the_tail_and_persists_its_verdict`,
    ///   `assertion_observation_failure_is_typed_health_and_cannot_report_pass`).
    /// - Shipped result sets: non-final
    ///   `ShippedStatement`s deliver live through `on_ship` in execution
    ///   order; the FINAL one is the run's return value. It streams through
    ///   `sql_session` (the primary-SQL path) when it is the plan's
    ///   last entry on the default connection; otherwise it is buffered
    ///   eagerly so the entries after it still execute before the response
    ///   returns (`non_final_shipped_deliver_via_on_ship_in_order`,
    ///   `final_ship_streams_only_when_last_entry`,
    ///   `final_ship_before_trailing_entries_is_buffered`).
    /// - A plan with no shipped entry — or whose final ship was skipped by
    ///   the exit flag — answers with the empty header
    ///   (`plan_with_no_shipped_entry_returns_empty_header`).
    /// - Every ending retires the statement's staging: the plan's cleanup
    ///   runs once the walk stops, however it stopped
    ///   (`every_ending_retires_the_staging`).
    ///
    /// The answer carries how many of the plan's runs committed before it
    /// answered — every run, when it succeeds; the runs before the failing
    /// one, when a run fails. An untyped plan has no runs.
    pub(super) fn play(&mut self, plan: &CompiledPlan) -> Played {
        // THE ONE TYPED PROGRAM: a typed plan is walked
        // directly — setup, control, effect and return are all steps, so
        // the trace covers control failures too; the cleanup is the
        // ending's, never the walk's. The flat
        // entry list is only ever a projection; the pump never
        // reconstructs ranges from it. Untyped plans (degenerate
        // CompiledQuery conversions, hand-built tests) take the plain
        // entry loop with no gating and no exit machinery.
        match &plan.typed {
            Some(typed) => {
                // THE ESTABLISHED TARGET: every run's connection speaks the
                // dialect the plan was written for, checked before any
                // bracket opens; the check never selects another.
                if let Some(dialect) = typed.compiled_for {
                    for run in &typed.runs {
                        if let Err(term) = self.compiled_for_connection(run.connection_id, dialect) {
                            return Played {
                                term,
                                committed_runs: 0,
                            };
                        }
                    }
                }
                let run_id = format!("effect:{}", self.next_effect_run_id);
                self.next_effect_run_id += 1;
                // Per-position outcomes over the program order, tracked
                // in memory and materialized once at the boundary —
                // best-effort, because bookkeeping never outranks the run.
                // The reconciliation is sound: execution is sequential and
                // abort-on-first-error, so at most ONE position is
                // mid-flight ("running") when the walk stops.
                let schedule = typed.schedule();
                let mut trace: Vec<Option<(&'static str, Option<String>)>> =
                    vec![None; schedule.len()];
                let mut committed_runs = 0;
                // THE PROGRAM ORDER ends in the cleanup: the walk plays
                // every position before it, and the ending retires it.
                let walked = schedule.len() - usize::from(typed.cleanup.is_some());
                let (walk_trace, ending_trace) = trace.split_at_mut(walked);
                let term = self.play_typed(
                    &schedule[..walked],
                    &typed.guards,
                    walk_trace,
                    &run_id,
                    &mut committed_runs,
                );
                let term = self.retire_staging(typed.cleanup.as_ref(), ending_trace, term);
                let is_error = matches!(term, ServerTerm::Error(_));
                let err_msg = match &term {
                    ServerTerm::Error(error) => {
                        Some(String::from_utf8_lossy(error.message()).to_string())
                    }
                    _ => None,
                };
                let outcomes: Vec<(&'static str, Option<String>)> = trace
                    .into_iter()
                    .map(|slot| match slot {
                        Some(("running", _)) if is_error => ("error", err_msg.clone()),
                        Some(("running", _)) => ("done", None),
                        Some(done_or_skipped) => done_or_skipped,
                        None => ("pending", None),
                    })
                    .collect();
                let _ = self.system.materialize_effect_run(&outcomes);
                Played {
                    term,
                    committed_runs,
                }
            }
            None => Played {
                term: self.play_entries(plan),
                committed_runs: 0,
            },
        }
    }

    /// Walk the typed program in its schedule: open each run's bracket,
    /// sample each step's requirement edges at the dependent and
    /// decline the whole action when any edge is closed, execute the action
    /// otherwise, and commit the run. exit! is an ordinary Absent edge on
    /// later steps, later runs' included, and the run it ends still
    /// commits (graceful exit). The walk never plays the cleanup:
    /// [`Self::retire_staging`] does, on every ending.
    /// The plan's return value is the
    /// LAST ship in program order — the Return step's when present, else the
    /// body-ending stdout ship (body_ending_in_stdout_ships_once) — and is
    /// always buffered eagerly (a COMMIT follows every ship by
    /// construction).
    fn play_typed(
        &mut self,
        schedule: &[crate::pipeline::compiled_query::Scheduled<'_>],
        guards: &[crate::pipeline::compiled_query::GuardDefinition],
        trace: &mut [Option<(&'static str, Option<String>)>],
        run_id: &str,
        committed_runs: &mut usize,
    ) -> ServerTerm {
        use crate::pipeline::compiled_query::{
            AbortProvenance, EffectAction, Scheduled, TerminalAction,
        };
        let mut open_bracket: Option<Option<i64>> = None;
        let mut final_response: Option<ServerTerm> = None;
        let last_ship = schedule.iter().rposition(
            |scheduled| matches!(scheduled, Scheduled::Step(step) if step.action.ship().is_some()),
        );

        for (idx, scheduled) in schedule.iter().enumerate() {
            // A stop starts no further step: the walk ends as a failed step
            // ends — its open bracket rolled back here, its staging retired
            // by the ending, which a stop does not gate.
            if self.stop_requested() {
                self.rollback_open_bracket(&mut open_bracket);
                return stopped();
            }
            let step = match scheduled {
                Scheduled::Begin { connection_id } => {
                    trace[idx] = Some(("running", None));
                    let begin = match self.bracket_dialect(*connection_id) {
                        Ok(dialect) => dialect.transaction_begin(),
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    };
                    match self.execute_sql_routed(begin, *connection_id) {
                        Ok(_) => open_bracket = Some(*connection_id),
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                    trace[idx] = Some(("done", None));
                    continue;
                }
                Scheduled::Commit { connection_id } => {
                    trace[idx] = Some(("running", None));
                    match self.execute_sql_routed("COMMIT", *connection_id) {
                        Ok(_) => {
                            open_bracket = None;
                            *committed_runs += 1;
                        }
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                    trace[idx] = Some(("done", None));
                    continue;
                }
                Scheduled::Step(step) => *step,
            };
            if !step.requirements.is_empty() {
                match self.step_open(step, guards) {
                    Ok(None) => {}
                    Ok(Some(closed_detail)) => {
                        trace[idx] = Some(("skipped", Some(closed_detail)));
                        continue;
                    }
                    Err(failure) => {
                        // Attribution: a guard-sampling failure IS the
                        // step's failure — never "pending".
                        trace[idx] = Some((
                            "error",
                            Some(format!("guard sampling failed: {}", failure.to_string())),
                        ));
                        self.rollback_open_bracket(&mut open_bracket);
                        return connection_error(failure);
                    }
                }
            }
            trace[idx] = Some(("running", None));
            match &step.action {
                EffectAction::Check {
                    statement, refusal, ..
                } => match self.execute_sql_routed(&statement.sql, statement.connection_id) {
                    Ok(result) => {
                        let passed = super::cell_says_yes(result.first_row());
                        if !passed {
                            let refused = match refusal {
                                Some(refusal) => refusal.clone(),
                                None => Runtime::Obligation {
                                    sql: statement.sql.clone(),
                                }
                                .into(),
                            };
                            trace[idx] = Some(("error", Some(refused.to_string())));
                            self.rollback_open_bracket(&mut open_bracket);
                            return error_term(&refused);
                        }
                    }
                    Err(failure) => {
                        trace[idx] = Some(("error", Some(failure.to_string())));
                        self.rollback_open_bracket(&mut open_bracket);
                        return connection_error(failure);
                    }
                },
                EffectAction::Terminal(terminal) => match terminal {
                    TerminalAction::Exit { statements } => {
                        for st in statements {
                            if let Err(failure) = self.execute_sql_routed(&st.sql, st.connection_id)
                            {
                                trace[idx] = Some(("error", Some(failure.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    }
                    TerminalAction::Abort {
                        statements,
                        probe,
                        provenance,
                    } => {
                        for st in statements {
                            if let Err(failure) = self.execute_sql_routed(&st.sql, st.connection_id)
                            {
                                trace[idx] = Some(("error", Some(failure.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                        let label = match provenance {
                            AbortProvenance::Authored { label } => label.as_str(),
                            AbortProvenance::Assertion { label } => label.as_str(),
                        };
                        match self.execute_sql_routed(&probe.sql, probe.connection_id) {
                            Ok(result) if result.rows().is_empty() => {
                                if matches!(provenance, AbortProvenance::Assertion { .. }) {
                                    let observed = self.observe_assertion_verdict(
                                        verdict::Verdict {
                                            outcome: verdict::VerdictOutcome::Pass,
                                            identity: verdict::VerdictIdentity {
                                                name: Some(label.to_string()),
                                                body_text: probe.sql.clone(),
                                            },
                                            detail: None,
                                        },
                                        run_id,
                                    );
                                    if let Err(failure) = observed {
                                        trace[idx] = Some(("error", Some(failure.clone())));
                                        self.rollback_open_bracket(&mut open_bracket);
                                        self.quarantine_assertion_observation(failure);
                                        return self.session_health_error();
                                    }
                                }
                            }
                            Ok(_nonempty) => {
                                let detail = format!("{label}\n  abort input was nonempty");
                                self.rollback_open_bracket(&mut open_bracket);
                                let mut observation_failure = None;
                                if matches!(provenance, AbortProvenance::Assertion { .. }) {
                                    if let Err(failure) = self.observe_assertion_verdict(
                                        verdict::Verdict {
                                            outcome: verdict::VerdictOutcome::Fail,
                                            identity: verdict::VerdictIdentity {
                                                name: Some(label.to_string()),
                                                body_text: probe.sql.clone(),
                                            },
                                            detail: Some(detail.clone()),
                                        },
                                        run_id,
                                    ) {
                                        self.quarantine_assertion_observation(failure.clone());
                                        observation_failure = Some(failure);
                                    }
                                }
                                // The ONE identity a reached abort has,
                                // authored or assertion-reached: the label
                                // is prose, the observation incident rides
                                // beside it.
                                let abort: crate::diagnostic::DelightQLError = Authored::Abort {
                                    label: label.to_string(),
                                    observation_failure,
                                }
                                .into();
                                trace[idx] = Some(("error", Some(abort.to_string())));
                                return error_term(&abort);
                            }
                            Err(failure) => {
                                trace[idx] = Some(("error", Some(failure.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    }
                },
                EffectAction::Session {
                    directive,
                    arguments,
                    report,
                } => {
                    let rows = match self.execute_sql_routed(&arguments.sql, arguments.connection_id) {
                        Ok(result) => match result.argument_rows(directive) {
                            Ok(rows) => rows,
                            Err(error) => {
                                trace[idx] = Some(("error", Some(error.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(&error);
                            }
                        },
                        Err(failure) => {
                            trace[idx] = Some(("error", Some(failure.to_string())));
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    };
                    // The runtime's act takes one row of arguments: a lift of
                    // any other count is one set-at-a-time demand it does not
                    // perform yet.
                    if rows.len() != 1 {
                        let error: crate::diagnostic::DelightQLError = crate::diagnostic::EffectPipe::LiftedNotYet {
                            message: format!(
                                "{directive}! received a {}-row lifted argument: a piped relation is ONE \
                                 set-at-a-time demand, and that execution is not built yet for this directive. \
                                 Pipe a single row, or issue separate statements",
                                rows.len()
                            ),
                        }
                        .into();
                        trace[idx] = Some(("error", Some(error.to_string())));
                        self.rollback_open_bracket(&mut open_bracket);
                        return error_term(&error);
                    }
                    for row in rows {
                        let reported = match self.system.perform_session_act(directive, &row) {
                            Ok(reported) => reported,
                            Err(error) => {
                                trace[idx] = Some(("error", Some(error.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(&error);
                            }
                        };
                        // Each row the act reports is written where the
                        // receipt's carried relation reads it.
                        let Some(fill) = report else {
                            continue;
                        };
                        for reported_row in &reported {
                            let Some(sql) = fill.filled(reported_row) else {
                                let error = crate::diagnostic::Internal::invariant(
                                    "relay::pump",
                                    format!("{directive}! reported a row of another width than its receipt declares"),
                                );
                                trace[idx] = Some(("error", Some(error.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(&error);
                            };
                            if let Err(failure) = self.execute_sql_routed(&sql, fill.statement.connection_id) {
                                trace[idx] = Some(("error", Some(failure.to_string())));
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    }
                }
                EffectAction::Cleanup(_) => {
                    let error = crate::diagnostic::Internal::invariant(
                        "relay::pump",
                        "a cleanup inside the walked program: the ending retires the staging",
                    );
                    trace[idx] = Some(("error", Some(error.to_string())));
                    self.rollback_open_bracket(&mut open_bracket);
                    return error_term(&error);
                }
                action => {
                    for st in action.statements() {
                        if let Err(failure) = self.execute_sql_routed(&st.sql, st.connection_id) {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                    if let Some(ship) = action.ship() {
                        let is_final = Some(idx) == last_ship;
                        match self
                            .execute_sql_routed(&ship.sql, ship.connection_id)
                            .and_then(|result| match is_final {
                                true => result.named(ship.naming.as_deref()),
                                false => Ok(result),
                            }) {
                            Ok(result) => {
                                if is_final {
                                    final_response = Some(self.eager_header(result));
                                } else if let Some(ref mut hook) = self.hooks.on_ship {
                                    hook(&result.names(), result.rows());
                                }
                            }
                            Err(failure) => {
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    }
                }
            }
            trace[idx] = Some(("done", None));
        }

        final_response.unwrap_or_else(|| self.empty_header_response())
    }

    fn play_entries(&mut self, plan: &CompiledPlan) -> ServerTerm {
        let final_ship_idx = plan
            .entries
            .iter()
            .rposition(|e| matches!(e, PlanEntry::ShippedStatement(_)));

        // The connection of the currently open bracket, if any.
        let mut open_bracket: Option<Option<i64>> = None;
        // Set when the final shipped entry is buffered eagerly because
        // entries after it still have to run.
        let mut final_response: Option<ServerTerm> = None;

        for (idx, entry) in plan.entries.iter().enumerate() {
            // As in the typed walk: a stop starts no further entry.
            if self.stop_requested() {
                self.rollback_open_bracket(&mut open_bracket);
                return stopped();
            }
            match entry {
                PlanEntry::BeginTransaction { connection_id, .. } => {
                    let begin = match self.bracket_dialect(*connection_id) {
                        Ok(dialect) => dialect.transaction_begin(),
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    };
                    match self.execute_sql_routed(begin, *connection_id) {
                        Ok(_) => open_bracket = Some(*connection_id),
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                }

                PlanEntry::CommitTransaction { connection_id, .. } => {
                    match self.execute_sql_routed("COMMIT", *connection_id) {
                        Ok(_) => {
                            open_bracket = None;
                        }
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                }

                PlanEntry::Statement(st) => {
                    if let Err(failure) = self.execute_sql_routed(&st.sql, st.connection_id) {
                        self.rollback_open_bracket(&mut open_bracket);
                        return connection_error(failure);
                    }
                }

                PlanEntry::ShippedStatement(st) => {
                    let is_final = Some(idx) == final_ship_idx;
                    if !is_final {
                        // stdout!-style set: deliver live through the hook
                        // side channel.
                        match self.execute_sql_routed(&st.sql, st.connection_id) {
                            Ok(result) => {
                                if let Some(ref mut hook) = self.hooks.on_ship {
                                    hook(&result.names(), result.rows());
                                }
                            }
                            Err(failure) => {
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    } else if idx + 1 == plan.entries.len() && st.connection_id.unwrap_or(2) == 2 {
                        // The run's return value, in the position today's
                        // primary SQL occupies: stream through the backend
                        // protocol, exactly like handle_query's primary path.
                        let sql_bytes = st.sql.as_bytes().to_vec();
                        match self.sql_session.query(sql_bytes) {
                            Ok(QueryResponse::Header {
                                handle: backend_handle,
                                mut dimensions,
                            }) => {
                                if let Err(refusal) =
                                    super::stamp_naming(&mut dimensions, st.naming.as_deref())
                                {
                                    let _ = self.sql_session.close(backend_handle);
                                    self.rollback_open_bracket(&mut open_bracket);
                                    return error_term(&refusal);
                                }
                                let frontend_handle = self.next_handle();
                                self.handles.insert(frontend_handle.clone(), backend_handle);
                                return ServerTerm::Header {
                                    handle: frontend_handle,
                                    dimensions,
                                };
                            }
                            Ok(QueryResponse::Error(received)) => {
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(&super::admitted(received));
                            }
                            Err(e) => {
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(
                                    &Runtime::Transport { message: e.message }.into(),
                                );
                            }
                        }
                    } else {
                        // Final ship with entries still to run after it (or
                        // routed off the streaming connection): buffer
                        // eagerly, answer once the plan finishes.
                        match self
                            .execute_sql_routed(&st.sql, st.connection_id)
                            .and_then(|result| result.named(st.naming.as_deref()))
                        {
                            Ok(result) => {
                                final_response = Some(self.eager_header(result));
                            }
                            Err(failure) => {
                                self.rollback_open_bracket(&mut open_bracket);
                                return connection_error(failure);
                            }
                        }
                    }
                }

                PlanEntry::Check { statement, refusal } => {
                    match self.execute_sql_routed(&statement.sql, statement.connection_id) {
                        Ok(result) => {
                            let passed = super::cell_says_yes(result.first_row());
                            if !passed {
                                let refused = match refusal {
                                    Some(refusal) => refusal.clone(),
                                    None => Runtime::Obligation {
                                        sql: statement.sql.clone(),
                                    }
                                    .into(),
                                };
                                self.rollback_open_bracket(&mut open_bracket);
                                return error_term(&refused);
                            }
                        }
                        Err(failure) => {
                            self.rollback_open_bracket(&mut open_bracket);
                            return connection_error(failure);
                        }
                    }
                }
            }
        }

        final_response.unwrap_or_else(|| self.empty_header_response())
    }

    /// Sample one step's requirement edges at the DEPENDENT.
    /// Every sample reads through a `count(*)` wrapper: on the fatboy relay
    /// an empty
    /// mid-bracket SELECT is synthesized as a one-row `affected_rows`
    /// relation, which a presence read would false-interpret — count
    /// always yields a genuine row. Any closed edge declines the whole
    /// step; a sampling error aborts like a statement error —
    /// the plan's compiler guarantees every referenced shell exists.
    /// `Ok(None)` = every edge open; `Ok(Some(detail))` = the first
    /// closed edge, described for the D5 run trace.
    fn step_open(
        &mut self,
        step: &crate::pipeline::compiled_query::EffectStep,
        guards: &[crate::pipeline::compiled_query::GuardDefinition],
    ) -> Result<Option<String>, ExecutionFailure> {
        use crate::pipeline::compiled_query::GuardPolarity;
        for req in &step.requirements {
            let guard = &guards[req.guard_id];
            let result = self.execute_sql_routed(&guard.sql, step.route)?;
            let present = super::cell_count(result.first_row())
                .map(|n| n > 0)
                .unwrap_or(false);
            let (polarity, open) = match req.polarity {
                GuardPolarity::Present => ("present", present),
                GuardPolarity::Absent => ("absent", !present),
            };
            if !open {
                return Ok(Some(format!(
                    "edge closed: guard {} required {} ({})",
                    req.guard_id, polarity, req.reason
                )));
            }
        }
        Ok(None)
    }

    /// EVERY ENDING RETIRES THE STATEMENT'S STAGING: the plan's cleanup runs
    /// once the walk stops, however it stopped — the ordinary ending, a
    /// graceful `exit!`, an abort, a failed statement. The walk has rolled
    /// back any bracket it left open, so the cleanup runs outside every
    /// bracket and each run that committed stays committed. Every statement
    /// of the cleanup runs; the first failure is the statement's answer only
    /// when the statement otherwise succeeded.
    fn retire_staging(
        &mut self,
        cleanup: Option<&crate::pipeline::compiled_query::EffectStep>,
        trace: &mut [Option<(&'static str, Option<String>)>],
        term: ServerTerm,
    ) -> ServerTerm {
        use crate::pipeline::compiled_query::EffectAction;
        let (Some(step), [slot]) = (cleanup, trace) else {
            return term;
        };
        let EffectAction::Cleanup(statements) = &step.action else {
            let error = crate::diagnostic::Internal::invariant(
                "relay::pump",
                "a plan whose cleanup is another action",
            );
            *slot = Some(("error", Some(error.to_string())));
            return error_term(&error);
        };
        let mut failed = None;
        for st in statements {
            if let Err(failure) = self.execute_sql_routed(&st.sql, st.connection_id) {
                failed.get_or_insert(failure);
            }
        }
        match failed {
            None => {
                *slot = Some(("done", None));
                term
            }
            Some(failure) => {
                *slot = Some(("error", Some(failure.to_string())));
                // A cleanup failure answers only a walk that otherwise
                // succeeded; a walk's own failure keeps its answer.
                if matches!(term, ServerTerm::Error(_)) {
                    term
                } else {
                    connection_error(failure)
                }
            }
        }
    }

    /// The dialect a bracket opens in: the connection the plan routes the
    /// bracket to, which is the primary when the entry names none (the
    /// routing of every unnamed entry), so the default is selected here
    /// as routing selects it and never substituted for a named connection.
    fn bracket_dialect(
        &self,
        connection_id: Option<i64>,
    ) -> Result<crate::pipeline::generator::SqlDialect, ExecutionFailure> {
        match connection_id {
            Some(id) => self.system.dialect_of_connection(id),
            None => self.system.primary_dialect(),
        }
    }

    /// Best-effort ROLLBACK of the open bracket on the abort path. The
    /// original error is what surfaces; a rollback failure has nothing
    /// better to become, so it is deliberately swallowed.
    fn rollback_open_bracket(&mut self, open_bracket: &mut Option<Option<i64>>) {
        if let Some(cid) = open_bracket.take() {
            let _ = self.execute_sql_routed("ROLLBACK", cid);
        }
    }

    /// Buffer one whole result and answer with its Header — the one road
    /// from an executed result to a wire response. The dimensions are the
    /// result's own: nothing here rebuilds a heading from names.
    pub(super) fn eager_header(&mut self, result: BufferedResult) -> ServerTerm {
        let dimensions = result.dimensions.clone();
        let handle = self.next_handle();
        self.eager_buffers
            .insert(handle.clone(), EagerBuffer::buffered(result));
        ServerTerm::Header { handle, dimensions }
    }
}
