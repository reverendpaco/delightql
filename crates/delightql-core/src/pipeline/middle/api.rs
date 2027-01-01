// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The middle's entrance on the product's statement roads: the
//! relay's statement road and its error-hook road, and the inspection road.
//! The road is decided on the unresolved statement before any compilation
//! starts; a statement the middle claims ends in its artifact or its
//! refusal, and is never handed back to the product.

use super::facade;

/// Where one statement goes.
pub(crate) enum Route {
    /// A query: the artifact the relay's statement road runs.
    Query(facade::CompiledQuery),
    /// A program: the plan the relay's pump plays, and the inline blocks
    /// written after the statement, admitted once it has run.
    Program(facade::CompiledPlan, facade::Trailing),
    /// The middle's refusal.
    Refused(delightql_types::DelightQLError),
}

/// The file a statement runs, when its whole body is `run!(path, …)`:
/// `run!` is the consultation of the file, then the demand of its `main!`,
/// so the entrance has the runtime consult the file before it hands the
/// statement here, and the statement demands the `main!` that consultation
/// made.
pub(crate) fn run_file(goal: &facade::Goal) -> Option<String> {
    facade::run_file(goal.query())
}

/// The relay's entrance: one submission's goal, as the relay read it from
/// `wire_text`. `overridden` says the session carries danger or option
/// overrides.
pub(crate) fn statement(
    system: &mut facade::DelightQLSystem,
    wire_text: &str,
    mut goal: facade::Goal,
    admission: facade::Admission,
    overridden: bool,
) -> Route {
    if let Err(error) = served_plan(system, goal.query(), Stand::Session) {
        return Route::Refused(error);
    }
    if !facade::settings(&goal.declared).covered || overridden {
        return Route::Refused(uncovered_settings());
    }
    // The blocks written after the statement are admitted once it has run
    // (THE TWO AXES: one linear order); the session's admission is spent on
    // them now, as on the blocks it leads.
    let trailing = std::mem::take(&mut goal.blocks.trailing);
    if !trailing.is_empty() {
        if let Err(error) = facade::admit(admission, "an inline (~~ddl ~~) block") {
            return Route::Refused(error);
        }
    }
    let leading = std::mem::take(&mut goal.blocks.leading);
    if !leading.is_empty() {
        let admitted = facade::admit(admission, "an inline (~~ddl ~~) block")
            .and_then(|()| facade::admit_leading_blocks(system, leading));
        if let Err(error) = admitted {
            return Route::Refused(error);
        }
    }
    let outcome =
        window(system, wire_text, Reading::Wire, admission, Want::Route, facade::Opening::Open).and_then(Windowed::route);
    match outcome {
        Ok(realized) => {
            match realized {
                Route::Query(mut compiled) => {
                    compiled.trailing = facade::Trailing::after(trailing);
                    Route::Query(compiled)
                }
                Route::Program(plan, _) => Route::Program(plan, facade::Trailing::after(trailing)),
                other => other,
            }
        }
        Err(error) => Route::Refused(error),
    }
}

/// The inspection road's entrance (`sys::execution.compile`): the text as
/// typed, rendered at `stage`. Nothing runs.
///
/// - `sql`: the statement's SQL, or a program's statements.
/// - `graph`: the frozen graph, one line per node: the middle's one
///   elaborated form, where every name is bound and every judgment decided.
///   The middle has no SQL tree before lowering, so no stage shows one;
///   `sql` shows the lowered result.
///
/// `cst` and `ast-unresolved` are the shared front end's, and never reach
/// this entrance.
pub(crate) fn inspect(system: &mut facade::DelightQLSystem, stage: &str, typed_text: &str) -> facade::Result<String> {
    let want = match stage {
        "sql" => Want::Route,
        "graph" => Want::Graph,
        other => {
            return Err(outside(&format!(
                "the `{other}` stage, which is no stage: the stages are `cst` and `ast-unresolved` \
                 (the front end's), `graph` (the frozen graph) and `sql`"
            )));
        }
    };
    match window(system, typed_text, Reading::Typed(Some(stage)), facade::Admission::Execute, want, facade::Opening::Open) {
        Ok(Windowed::Graph(lines)) => Ok(lines),
        Ok(Windowed::Route(Route::Query(compiled))) => Ok(compiled.primary_sql),
        Ok(Windowed::Route(Route::Program(plan, _))) => Ok(plan.render_sql()),
        Ok(Windowed::Route(Route::Refused(error))) | Err(error) => Err(error),
    }
}

/// How a window reads its text: the relay's protocol entrance, or the
/// prompt entrance typed text is read by, with the stage an inspection
/// renders when the window inspects (an inspection runs nothing, so a
/// relation the runtime would serve refuses).
#[derive(Clone, Copy)]
enum Reading<'s> {
    Wire,
    Typed(Option<&'s str>),
}

/// Where a window stops: at the relay's artifact, or at the frozen graph
/// an inspection shows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Want {
    Route,
    Graph,
}

/// What a window ends in.
enum Windowed {
    Route(Route),
    /// The frozen graph's text, one line per node.
    Graph(String),
}

impl Windowed {
    fn route(self) -> Result<Route, delightql_types::DelightQLError> {
        match self {
            Windowed::Route(route) => Ok(route),
            Windowed::Graph(_) => Err(super::core::refuse::contract("a relay window that stopped at its graph")),
        }
    }
}

/// One elaborated statement in its open compile window: the frozen graph,
/// the window's catalog read, and the compilation's name arena. The
/// realization entrance is an inherent method of this value, so nothing on
/// the judgment side names the realization.
pub(super) struct Window<'w, 's> {
    pub(super) graph: &'w super::core::graph::Graph,
    pub(super) input: &'w facade::Input<'s>,
    pub(super) names: &'w facade::Names,
}

/// One compile window: the front end, the runtime's rows for the relations
/// it serves, elaboration and its analyses, then realization.
fn window(
    system: &mut facade::DelightQLSystem,
    text: &str,
    reading: Reading<'_>,
    admission: facade::Admission,
    want: Want,
    opening: facade::Opening,
) -> Result<Windowed, delightql_types::DelightQLError> {
    let names = facade::open_names(admission);
    // The catalog publishes the limits this compilation is armed with
    // before the window opens: a statement reading them reads its own.
    facade::publish_limits(system, &names);
    compile(system, text, reading, admission, want, names, opening)
}

/// One statement elaborated and its target settled: the frozen graph in
/// the window it was elaborated in, bound to the connection its SQL runs
/// on, and the connections it demands (for a caller that judges them: an
/// imprint's body against its destination).
///
/// An open window answers a target question asked before the reads are
/// known provisionally when the session's live connections disagree. Such
/// a window's graph is discarded once the reads have settled the target,
/// and the statement is elaborated again, bound from the start; the bound
/// elaboration must demand the same connections, or the premise that
/// which tables a statement reads does not depend on its target has
/// failed, which is a defect, never a refusal of the statement.
struct Settled<'s> {
    graph: super::core::graph::Graph,
    input: facade::Input<'s>,
    demanded: Vec<i64>,
}

fn settled<'s>(
    system: &'s facade::DelightQLSystem,
    opening: facade::Opening,
    query: &facade::Query,
    stand: Stand<'_>,
    imprint: Option<std::rc::Rc<ImprintWorld>>,
    gates: super::elaborate::Gates,
) -> facade::Result<Settled<'s>> {
    let (input, graph) = discovered(system, opening, query, stand, imprint.clone(), gates)?;
    let demanded = super::realize::demanded_connections(&graph);
    let default = statement_default(&graph);
    let connection = input.settle(&demanded, default)?;
    if !input.provisional() {
        return Ok(Settled { graph, input, demanded });
    }
    let bound = facade::Input::open(system, facade::Opening::Bound(connection))?;
    let graph = elaborated(&bound, query, stand, imprint, gates)?;
    let again = super::realize::demanded_connections(&graph);
    if again != demanded {
        return Err(super::core::refuse::contract(&format!(
            "the statement demanded connections {demanded:?} while its target was open and {again:?} once \
             bound to connection {connection}: which relations a statement reads must not depend on its target"
        )));
    }
    bound.settle(&again, default)?;
    Ok(Settled {
        graph,
        input: bound,
        demanded: again,
    })
}

/// The discovery elaboration of a statement whose target is not bound: a
/// table function's heading is no target's established metadata until the
/// target is settled, so an attempt assumes one routed connection as the
/// heading authority — the connection the statement runs on without a
/// read first, then every other — and a refusal of a window that answered
/// a heading from its authority is not the statement's own: the next
/// authority is tried. A window that asked no heading refuses as the
/// statement; so does the first attempt when every authority's heading
/// refuses, the settled target being one of them. Admission is never the
/// attempt's: `settled` elaborates again, bound to the target the reads
/// settled, which asks that target alone.
fn discovered<'s>(
    system: &'s facade::DelightQLSystem,
    opening: facade::Opening,
    query: &facade::Query,
    stand: Stand<'_>,
    imprint: Option<std::rc::Rc<ImprintWorld>>,
    gates: super::elaborate::Gates,
) -> facade::Result<(facade::Input<'s>, super::core::graph::Graph)> {
    let authorities: Vec<i64> = match opening {
        facade::Opening::Open => {
            let mut authorities = vec![system.default_target_connection()?];
            for connection in system.routed_connections() {
                if !authorities.contains(&connection) {
                    authorities.push(connection);
                }
            }
            authorities
        }
        // A bound window's headings are its own connection's.
        facade::Opening::Bound(_) => Vec::new(),
    };
    let mut first_refusal = None;
    for authority in authorities {
        let input = facade::Input::open(system, opening)?;
        input.assume_heading_authority(authority);
        match elaborated(&input, query, stand, imprint.clone(), gates) {
            Ok(graph) => return Ok((input, graph)),
            Err(refusal) if input.assumed_heading() => {
                first_refusal.get_or_insert(refusal);
            }
            Err(refusal) => return Err(refusal),
        }
    }
    if let Some(refusal) = first_refusal {
        return Err(refusal);
    }
    let input = facade::Input::open(system, opening)?;
    let graph = elaborated(&input, query, stand, imprint, gates)?;
    Ok((input, graph))
}

/// What a statement demanding no connection runs on: a program of pure
/// session control on the session's own connection, anything else — a
/// query, a declaration, a program over data that ships, checks or stops,
/// or one holding a session act beside a data computation — on the
/// connection backing `main`. The host's output action and the catalog's
/// session act are distinct from the engine evaluating the data, so
/// `Q |> stdout!(*)` and `Q, alias!(…)(*)` evaluate `Q` where `Q` alone
/// would run (materialization-law: Connection attribution).
fn statement_default(graph: &super::core::graph::Graph) -> facade::Default {
    match graph.statement() {
        super::core::graph::Statement::Program(program) if program.pure_session_control() => facade::Default::Session,
        super::core::graph::Statement::Program(_)
        | super::core::graph::Statement::Query(_)
        | super::core::graph::Statement::Declaration(_) => facade::Default::Query,
    }
}

/// Where a compiled statement's text stands: the prompt's session, or a
/// namespace's own text (a consulted file's goal).
#[derive(Clone, Copy)]
enum Stand<'n> {
    Session,
    In(&'n str),
}

impl Stand<'_> {
    fn standpoint(self, world: &super::select::World<'_>) -> facade::Result<super::select::Standpoint> {
        match self {
            Stand::Session => world.session(),
            Stand::In(namespace) => world.within(namespace),
        }
    }
}

/// Which relations a statement's text reads from the runtime: a head no
/// query-local block claims, which the one selection, made where the text
/// stands, answers with an entity the engine serves. A head whose judgment
/// answers anything else, or refuses, is not served; elaboration judges it
/// where it stands. A served head is supplied in place before elaboration,
/// so elaboration never meets it.
fn served_plan(
    system: &facade::DelightQLSystem,
    query: &facade::Query,
    stand: Stand<'_>,
) -> facade::Result<facade::ServedPlan> {
    use super::select::{Referent, Referred};
    let bins = facade::bin_registry(system);
    let world = super::select::World::open(facade::session_rows(system)?)?;
    let at = stand.standpoint(&world)?;
    let judge = |name: &facade::SqlIdentifier, qualifier: Option<&facade::Qualifier>| {
        Ok(match world.judge(&at, name, qualifier) {
            Ok(Referred::Linked(Referent::Served(s)) | Referred::Routed(Referent::Served(s)) | Referred::Grounded(Referent::Served(s))) => {
                Some((s.namespace().to_string(), s.name().clone()))
            }
            Ok(_) | Err(_) => None,
        })
    };
    facade::served_plan(query, &bins, &judge)
}

/// One statement elaborated where its text stands, in the catalog state the
/// window reads, with an imprint's forward declarations when its bodies are
/// compiled.
fn elaborated(
    input: &facade::Input<'_>,
    query: &facade::Query,
    stand: Stand<'_>,
    imprint: Option<std::rc::Rc<ImprintWorld>>,
    gates: super::elaborate::Gates,
) -> facade::Result<super::core::graph::Graph> {
    let mut world = super::select::World::open(input.catalog_rows()?)?;
    if let Some(imprint) = imprint {
        world = world.imprinting(imprint);
    }
    let at = stand.standpoint(&world)?;
    super::elaborate::statement(input, query, world, at, super::core::switches::Switches::default(), gates)
}

/// The rows a computed relation feeds into a served call: the middle
/// compiles it as a statement of its own, in a separate arena, standing
/// where the statement it feeds stands, and runs it. Only a query feeds.
/// It is the statement's own text, under the statement's gates; `spent`
/// records that it spent the `min_multiplicity` gate, which the statement
/// judges as a whole.
fn feed(
    system: &mut facade::DelightQLSystem,
    query: facade::Query,
    admission: facade::Admission,
    stand: Stand<'_>,
    gates: super::elaborate::Gates,
    spent: &std::cell::Cell<bool>,
) -> facade::Result<facade::Fed> {
    let names = facade::open_names(admission);
    let mut computed = |system: &mut facade::DelightQLSystem, query: facade::Query| {
        feed(system, query, admission, stand, gates, spent)
    };
    let plan = served_plan(system, &query, stand)?;
    let query = facade::supply_served(system, plan, query, &names, &mut computed)?;
    let settled = settled(
        &*system,
        facade::Opening::Open,
        &query,
        stand,
        None,
        super::elaborate::Gates { fed: true, ..gates },
    )?;
    if super::elaborate::spends_gate(&settled.graph) {
        spent.set(true);
    }
    let window = Window {
        graph: &settled.graph,
        input: &settled.input,
        names: &names,
    };
    match window.realize()? {
        Route::Query(compiled) => facade::feed_rows(system, &compiled),
        _ => Err(outside("a relation feeding a served call that is not a query")),
    }
}

/// The window's compilation, over the name arena the window opened.
fn compile(
    system: &mut facade::DelightQLSystem,
    text: &str,
    reading: Reading,
    admission: facade::Admission,
    want: Want,
    names: facade::Names,
    opening: facade::Opening,
) -> Result<Windowed, delightql_types::DelightQLError> {
    let submitted = match reading {
        Reading::Wire => facade::read_wire_submission(&names, text),
        Reading::Typed(_) => facade::read_submission(&names, text),
    };
    // The blocks written after the statement are the entrance's to admit
    // once the statement has run; nothing of them is compiled here.
    let (query, settings) = match submitted? {
        facade::Submitted::Goal { query, settings } => (query, settings),
        facade::Submitted::Definitions => return Err(outside("a definitions-only submission")),
    };
    if !settings.covered {
        return Err(uncovered_settings());
    }
    let gates = super::elaborate::Gates {
        min_multiplicity: settings.min_multiplicity,
        ..Default::default()
    };
    let spent = std::cell::Cell::new(false);
    let mut computed = |system: &mut facade::DelightQLSystem, query: facade::Query| {
        feed(system, query, admission, Stand::Session, gates, &spent)
    };
    let plan = served_plan(system, &query, Stand::Session);
    if let (Reading::Typed(Some(stage)), Ok(plan)) = (reading, &plan) {
        if let Some(served) = plan.first() {
            return Err(super::core::refuse::compile_purity(stage, served));
        }
    }
    let query = plan.and_then(|plan| facade::supply_served(system, plan, query, &names, &mut computed))?;
    let settled = settled(
        &*system,
        opening,
        &query,
        Stand::Session,
        None,
        super::elaborate::Gates {
            spent_apart: spent.get(),
            ..gates
        },
    )?;
    if want == Want::Graph {
        return Ok(Windowed::Graph(super::core::dump::lines(&settled.graph).join("\n")));
    }
    if let super::core::graph::Statement::Program(program) = settled.graph.statement() {
        let first = program.acts().first().map(|act| super::core::graph::Arena::rel(&settled.graph, act.receipt()).kind());
        let demand = match first {
            Some(super::core::node::RelKind::Receipt { act, .. }) => format!("'{}'", act.operation()),
            _ => "this statement".to_string(),
        };
        facade::admit(admission, &demand)?;
    }
    let window = Window {
        graph: &settled.graph,
        input: &settled.input,
        names: &names,
    };
    window.realize().map(Windowed::Route)
}

fn outside(what: &str) -> delightql_types::DelightQLError {
    super::core::refuse::outside(what)
}

/// A statement declaring a danger setting the middle does not cover, or
/// compiled under the session's danger or option overrides.
fn uncovered_settings() -> delightql_types::DelightQLError {
    outside("a statement with danger settings or under session overrides")
}

/// THE BODY LAWS of one definition family, judged where it is declared: the
/// consultation that registers it, or the prompt block that admits it. The
/// middle's one statement of them, which a statement's own query-local
/// families meet at the statement.
pub(crate) fn judge_declared_family(group: &facade::DefinitionGroup, effect: bool) -> facade::Result<()> {
    super::elaborate::judge_declared_family(group, effect)
}

/// The columns a consulted relational family publishes, where its every
/// head lists them: the family's heading the middle decides from the
/// heads (`None` for an open head).
pub(crate) fn declared_columns(group: &facade::DefinitionGroup) -> facade::Result<Option<Vec<facade::SqlIdentifier>>> {
    super::elaborate::declared_columns(&group.name(), group.clauses().iter().map(|c| &c.head))
}

/// THE BODY LAWS a load's admission judges once the whole load stands,
/// standing in the namespace it was admitted into: each relational
/// family's heads against its bodies, and every value and truth family's
/// self-reference, so a prohibited recursion refuses where it is declared
/// and no call is needed to expose it. Consultation, reconsultation and
/// every inline block (a definitions-only submission is one) meet it inside
/// the load's own atomic program, so a refusal publishes nothing.
pub(crate) fn judge_declared_bodies(
    system: &facade::DelightQLSystem,
    namespace: &str,
    families: &[(String, facade::DefKind)],
) -> facade::Result<()> {
    if families.is_empty() {
        return Ok(());
    }
    // A declaration is judged by its lexical and structural laws alone: the
    // window stays open, and a target question whose answer the session's
    // live connections disagree on takes the author's position here and
    // is judged at each use, under the use's target.
    let input = facade::Input::open(system, facade::Opening::Open)?;
    let world = super::select::World::open(input.catalog_rows()?)?;
    let at = world.within(namespace)?;
    let families: Vec<(facade::SqlIdentifier, facade::DefKind)> =
        families.iter().map(|(name, kind)| (facade::SqlIdentifier::new(name), *kind)).collect();
    super::elaborate::declared_bodies(&input, world, at, &families)
}

/// A consulted file's `?-` goal proved where its file's definitions are:
/// compiled as a statement whose primary definition context is the
/// consulted namespace, run on the connection it reads, and answered YES
/// when it has a row. A goal only reads: one that compiles to a program
/// refuses. Its leading blocks are admitted before it is compiled and its
/// trailing blocks after it has run.
pub(crate) fn prove_goal(system: &mut facade::DelightQLSystem, namespace: &str, mut goal: facade::Goal) -> facade::Result<bool> {
    if !goal.declared.dangers.is_empty() {
        return Err(outside("a consulted goal with danger settings"));
    }
    let leading = std::mem::take(&mut goal.blocks.leading);
    let trailing = std::mem::take(&mut goal.blocks.trailing);
    if !leading.is_empty() {
        facade::admit_leading_blocks(system, leading)?;
    }
    let spelling = goal.spelling.clone();
    let query = goal.into_query();
    let names = facade::open_names(facade::Admission::Execute);
    let spent = std::cell::Cell::new(false);
    let mut computed = |system: &mut facade::DelightQLSystem, query: facade::Query| {
        feed(system, query, facade::Admission::Execute, Stand::In(namespace), Default::default(), &spent)
    };
    let plan = served_plan(system, &query, Stand::In(namespace))?;
    let query = facade::supply_served(system, plan, query, &names, &mut computed)?;
    let rows = {
        let settled = settled(&*system, facade::Opening::Open, &query, Stand::In(namespace), None, Default::default())?;
        if matches!(settled.graph.statement(), super::core::graph::Statement::Program(_)) {
            return Err(facade::witness_writes(&spelling));
        }
        let window = Window {
            graph: &settled.graph,
            input: &settled.input,
            names: &names,
        };
        match window.realize()? {
            Route::Query(compiled) => compiled,
            _ => return Err(super::core::refuse::contract("a consulted goal realized as no query")),
        }
    };
    let found = facade::feed_rows(system, &rows)?;
    facade::Trailing::after(trailing).admit(system)?;
    Ok(!found.rows.is_empty())
}

/// What one recorded mention selects, judged at the body standpoint of the
/// definition that recorded it, for a lifecycle operation that holds the
/// catalog: the middle's one judgment, over the rows that operation holds.
pub(crate) enum Reached {
    /// An authored family, and the namespace declaring it.
    Authored { namespace: String },
    /// An engine-served identity.
    Served,
    Missing,
    /// The ambiguity refusal, naming every candidate.
    Ambiguous(delightql_types::DelightQLError),
}

/// The road of the namespace law a recorded mention was judged by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Road {
    /// A bare name the body's own tiers answer: a lexical link.
    Link,
    /// A bare name the tiers miss: a free data name of the body, read in
    /// the data world its namespace's grounding bound.
    Hole,
    /// A qualified name, read in the one namespace its route reaches.
    Route,
}

/// `name`, bare or under the qualifier the catalog records, judged at the
/// body standpoint of the activated entity `body`.
pub(crate) fn recorded_mention(
    facts: &facade::HeldCatalog<'_>,
    body: i64,
    name: &str,
    qualifier: Option<&str>,
) -> facade::Result<(Road, Reached)> {
    use super::select::{Referent, Referred};
    let world = super::select::World::open(facade::CatalogRows(facts))?;
    let at = world.body_of_entity(body)?;
    let qualifier = qualifier.map(facade::Qualifier::from_spelled);
    let reached = |referent: Referent| match referent {
        Referent::Family(family) => Reached::Authored {
            namespace: family.namespace().to_string(),
        },
        Referent::Served(_) | Referent::Declared(_) => Reached::Served,
    };
    let road = if qualifier.is_some() { Road::Route } else { Road::Link };
    Ok(match world.judge(&at, &facade::SqlIdentifier::new(name), qualifier.as_ref())? {
        Referred::Linked(r) => (Road::Link, reached(r)),
        Referred::Routed(r) => (Road::Route, reached(r)),
        Referred::Grounded(r) => (Road::Hole, reached(r)),
        Referred::Unanswered { free: Some(_) } => (Road::Hole, Reached::Missing),
        Referred::Unanswered { free: None } | Referred::Provider => (road, Reached::Missing),
        Referred::Ambiguous(refusal) => (road, Reached::Ambiguous(refusal)),
    })
}

/// The namespace (its catalog row) a written qualifier routes to from the
/// body standpoint of the activated entity `body`.
pub(crate) fn route_in_body(
    facts: &facade::HeldCatalog<'_>,
    body: i64,
    qualifier: &facade::Qualifier,
) -> facade::Result<Option<i64>> {
    let world = super::select::World::open(facade::CatalogRows(facts))?;
    let at = world.body_of_entity(body)?;
    Ok(at.route(&world, qualifier).map(|namespace| namespace.id))
}

/// Every definition whose recorded mention selects the identity `identity`
/// (named `name`) at its own body's standpoint, as `namespace.entity`.
pub(crate) fn dependents(facts: &facade::HeldCatalog<'_>, identity: i64, name: &str) -> facade::Result<Vec<String>> {
    super::select::dependents(facade::CatalogRows(facts), identity, name)
}

/// Every definition outside `namespace` whose qualified mention routes into
/// it from its own body's standpoint, as `namespace.entity`.
pub(crate) fn routed_into(facts: &facade::HeldCatalog<'_>, namespace: &str) -> facade::Result<Vec<String>> {
    super::select::routed_into(facade::CatalogRows(facts), namespace)
}

pub(crate) use super::select::imprint::{Declaration as ImprintDeclaration, Imprint as ImprintWorld};

/// A read the middle compiled: the compiled query, the heading it
/// publishes (a position with no name is `None`) and the connections its
/// physical reads are served by — the realizer's own census, carried so a
/// consumer placing the read's SQL somewhere can judge where it reads.
pub(crate) struct CompiledRead {
    pub(crate) compiled: facade::CompiledQuery,
    pub(crate) heading: Vec<Option<String>>,
    pub(crate) reads: Vec<i64>,
}

/// One read the middle compiles from `text` at the prompt's site. Only
/// a query is a read: a statement holding an act refuses.
fn compile_read(
    system: &facade::DelightQLSystem,
    text: &str,
    imprint: Option<std::rc::Rc<ImprintWorld>>,
) -> facade::Result<CompiledRead> {
    let names = facade::open_names(facade::Admission::Execute);
    // A view's SQL is kept by the database it is stored in, so every
    // object it reads is spelled relative to that database.
    if let Some((database, primary)) = imprint.as_deref().and_then(ImprintWorld::stored_in) {
        facade::store_in(&names, &database, primary);
    }
    let (query, settings) = match facade::read_submission(&names, text)? {
        facade::Submitted::Goal { query, settings } => (query, settings),
        facade::Submitted::Definitions => return Err(outside("a definitions-only submission where a read is compiled")),
    };
    if !settings.covered {
        return Err(uncovered_settings());
    }
    if served_plan(system, &query, Stand::Session)?.first().is_some() {
        return Err(outside("a compiled read whose own text reads a relation the runtime serves or demands an act"));
    }
    // An imprinted body is written for the destination it is placed on;
    // what it reads is the census its act judges against that placement.
    let opening = match &imprint {
        Some(world) => facade::Opening::Bound(world.connection()),
        None => facade::Opening::Open,
    };
    let settled = settled(
        system,
        opening,
        &query,
        Stand::Session,
        imprint,
        super::elaborate::Gates {
            min_multiplicity: settings.min_multiplicity,
            ..Default::default()
        },
    )?;
    let super::core::graph::Statement::Query(body) = settled.graph.statement() else {
        return Err(outside("a read that holds an act"));
    };
    let heading = super::core::graph::Arena::rel(&settled.graph, *body)
        .heading()
        .displayed()
        .map(|(_, p)| p.answering_name().map(|n| n.as_str().to_string()))
        .collect();
    let reads = settled.demanded.clone();
    let window = Window {
        graph: &settled.graph,
        input: &settled.input,
        names: &names,
    };
    match window.realize()? {
        Route::Query(compiled) => Ok(CompiledRead {
            compiled,
            heading,
            reads,
        }),
        _ => Err(super::core::refuse::contract("a read realized as no query")),
    }
}

/// A read compiled by the middle and run on its connection: the
/// heading it publishes and its rows as stored (a library manifest's
/// companions).
pub(crate) fn query_rows(
    system: &facade::DelightQLSystem,
    text: &str,
) -> facade::Result<(Vec<Option<String>>, Vec<Vec<facade::StoredValue>>)> {
    let read = compile_read(system, text, None)?;
    let rows = facade::run_query(system, &read.compiled)?;
    Ok((read.heading, rows))
}

/// An imprinted entity's rule, compiled whole from the imprint's derived
/// root, its bodies reading the imprint's forward declarations.
pub(crate) struct ImprintedBody {
    /// The SQL that fills or defines the object.
    pub(crate) sql: String,
    /// The heading the rule publishes.
    pub(crate) heading: Vec<Option<String>>,
    /// The connections the rule's physical reads are served by: the act
    /// places `sql` on the target's connection, so every one of these must
    /// be that connection, or the SQL would read a same-named object
    /// there — none of these (a rule over literals) is compatible with any
    /// target.
    pub(crate) reads: Vec<i64>,
}

/// An imprinted entity's rule, compiled whole by the middle. A body
/// that needs statements run before it is not covered.
pub(crate) fn imprint_body(
    system: &facade::DelightQLSystem,
    text: &str,
    world: std::rc::Rc<ImprintWorld>,
) -> facade::Result<ImprintedBody> {
    let read = compile_read(system, text, Some(world))?;
    if !read.compiled.prepare_sqls.is_empty() || !read.compiled.obligations.is_empty() {
        return Err(outside("an imprinted rule whose read needs statements run before it"));
    }
    Ok(ImprintedBody {
        sql: read.compiled.primary_sql,
        heading: read.heading,
        reads: read.reads,
    })
}

/// A manifest's declared table, compiled by the middle: its CREATE text,
/// written for `connection`, the one that creates it. Its cells stand in
/// `manifest`, the namespace their companion rules are declared in, and
/// each cell's names are selected there; its columns are the declared
/// row's.
pub(crate) fn declared_table(
    system: &facade::DelightQLSystem,
    manifest: &str,
    table: &facade::DeclaredTable,
    connection: i64,
) -> facade::Result<String> {
    let names = facade::open_names(facade::Admission::Execute);
    let input = facade::Input::open(system, facade::Opening::Bound(connection))?;
    let world = super::select::World::open(input.catalog_rows()?)?;
    let at = world.within(manifest)?;
    let graph = super::elaborate::declaration(&input, table, world, at)?;
    let window = Window {
        graph: &graph,
        input: &input,
        names: &names,
    };
    window.declared_table()
}

/// The program the run of a consulted namespace's `main!` is, compiled by
/// the middle and run by nothing (`sys::execution.explain_run`).
pub(crate) fn explain_main(system: &mut facade::DelightQLSystem, namespace: &str) -> facade::Result<facade::CompiledPlan> {
    let text = format!("run_namespace!(\"{}\")(*)", namespace.replace('"', "\"\""));
    match window(system, &text, Reading::Typed(None), facade::Admission::Execute, Want::Route, facade::Opening::Open)? {
        Windowed::Route(Route::Program(plan, _)) => Ok(plan),
        Windowed::Route(Route::Refused(error)) => Err(error),
        Windowed::Route(Route::Query(_)) | Windowed::Graph(_) => {
            Err(super::core::refuse::contract("a run that compiled to no program"))
        }
    }
}
