// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The engine side of one adapter: spawning it, the handshaken relay
//! session over its stdin/stdout, and the manager a connection holds. A
//! fatboy is a separate process speaking the relay protocol with a foreign
//! engine behind it (dql-fatboy-postgres, dql-fatboy-duckdb — the LSP
//! model); the pipe is the lifecycle, and the transport reaps the child on
//! drop, so it cannot outlive the handle that spawned it.

use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, OnceLock};

use delightql_protocol::stdio::StdioTransport;
use delightql_protocol::{
    Cell, Client, Dimension, FetchResponse, Naming, Orientation, Projection, QueryResponse,
    Session, Transport, VersionResult,
};
use delightql_types::diagnostic::{DelightQLError, DuckDb, Postgres, Runtime};
use delightql_types::{ConnectionAnswer, StatedColumn};

use crate::locate::{fatboy_name, fatboy_store_dir, AdapterSearch, FATBOY_DIR_ENV};

// ---------------------------------------------------------------------------
// FatboyRelay — one handshaken relay session, shared via Mutex
// ---------------------------------------------------------------------------

pub struct FatboyRelay {
    // Boxed so the transport is chosen at runtime;
    // the relay's query path is identical either way.
    session: Mutex<Session<Box<dyn Transport + Send>>>,
    rows: delightql_protocol::AgreedOrientation,
}

impl FatboyRelay {
    /// Handshake over an already-built transport. Shared by the
    /// constructors that wrap a spawned child.
    fn from_transport(transport: Box<dyn Transport + Send>) -> Result<Self, DelightQLError> {
        let client = Client::new(transport);
        let session = match client
            .version(
                1_000_000,
                delightql_protocol::PROTOCOL_VERSION.to_vec(),
                300_000,
                vec![Orientation::Rows],
            )
            .map_err(|e| {
                DelightQLError::from(Runtime::Transport {
                    message: format!("fatboy handshake: {}", e.message),
                })
            })? {
            VersionResult::Accepted(s) => s,
            // The adapter's own refusal, admitted as the typed fact it is.
            VersionResult::Rejected(error) => return Err(received(&error)),
        };
        let rows = session
            .agreed_orientation(Orientation::Rows)
            .ok_or_else(|| {
                DelightQLError::from(Runtime::Protocol {
                    message: "fatboy does not support Rows orientation".to_string(),
                })
            })?;
        Ok(Self {
            session: Mutex::new(session),
            rows,
        })
    }

    /// Take a freshly spawned fatboy child and talk to it over its
    /// stdin/stdout (the default transport). The transport owns the
    /// child and reaps it on drop.
    pub fn from_child(child: Child) -> Result<Self, DelightQLError> {
        let transport = StdioTransport::from_child(child)
            .map_err(|e| DelightQLError::from(Runtime::Transport { message: e.message }))?;
        Self::from_transport(Box::new(transport))
    }

    /// Run one SQL statement on this relay's one session and answer its
    /// whole result as the adapter sent it.
    pub fn query(&self, sql: &str) -> Result<RelayAnswer, DelightQLError> {
        let mut session = self
            .session
            .lock()
            .map_err(|e| Runtime::poisoned("fatboy session", e))?;

        let (handle, dimensions) = match session
            .query(sql.as_bytes().to_vec())
            .map_err(|e| transport("fatboy query", e))?
        {
            QueryResponse::Header { handle, dimensions } => (handle, dimensions),
            QueryResponse::Error(error) => return Err(received(&error)),
        };

        let mut rows: Vec<Vec<Cell>> = Vec::new();
        loop {
            match session
                .fetch(&handle, Projection::All, 10_000, self.rows)
                .map_err(|e| transport("fatboy fetch", e))?
            {
                FetchResponse::Data { cells } => rows.extend(cells),
                FetchResponse::End => break,
                FetchResponse::Error(error) => return Err(received(&error)),
            }
        }
        let _ = session.close(handle);
        Ok(RelayAnswer { dimensions, rows })
    }
}

/// One statement's whole result exactly as the adapter answered it: the
/// Header's dimensions and every fetched cell, neither decoded nor
/// re-encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayAnswer {
    pub dimensions: Vec<Dimension>,
    pub rows: Vec<Vec<Cell>>,
}

impl RelayAnswer {
    /// The answer as the connection trait carries a party's result.
    pub fn into_connection_answer(self) -> ConnectionAnswer {
        let columns = self
            .dimensions
            .into_iter()
            .map(|d| StatedColumn {
                position: d.position,
                name: d.name,
                descriptor: d.descriptor,
                minted: d.naming == Naming::Minted,
            })
            .collect();
        ConnectionAnswer::Cells {
            columns,
            rows: self.rows,
        }
    }

    /// The column names of a catalog read, as text.
    pub fn catalog_names(&self) -> Vec<String> {
        self.dimensions
            .iter()
            .map(|d| String::from_utf8_lossy(&d.name).into_owned())
            .collect()
    }

    /// The rows of a catalog read — schema, table and column names, type
    /// words, counts — whose cells are text by construction: each present
    /// cell decoded as UTF-8, a byte that is not UTF-8 replaced, absence
    /// kept. A statement's result is never read this way; it travels as
    /// [`RelayAnswer::into_connection_answer`].
    pub fn catalog_text(&self) -> Vec<Vec<Option<String>>> {
        self.rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| {
                        cell.as_ref()
                            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                    })
                    .collect()
            })
            .collect()
    }
}

/// The adapter's refusal, carried on as the typed fact it already is: the
/// identity and class are decoded once against the declared tree, the
/// message is the adapter's own. An identity this build does not declare
/// is a protocol violation — never a re-badged replacement.
fn received(error: &delightql_protocol::ReceivedError) -> DelightQLError {
    received_bytes(error.identity(), error.message())
}

fn received_bytes(identity: &[u8], message: &[u8]) -> DelightQLError {
    match delightql_types::diagnostic::received(identity, message) {
        Some(occurrence) => occurrence.into(),
        None => Runtime::Protocol {
            message: format!(
                "the adapter answered with an identity this build does not declare: \
                 {} — {}",
                String::from_utf8_lossy(identity),
                String::from_utf8_lossy(message)
            ),
        }
        .into(),
    }
}

/// A protocol transport failure between dql and its adapter process.
fn transport(operation: &str, error: delightql_protocol::TransportError) -> DelightQLError {
    Runtime::Transport {
        message: format!("{operation}: {}", error.message),
    }
    .into()
}

/// The adapter process could not be reached: the profile's own connect
/// identity.
fn adapter_unreachable(profile: &str, message: String) -> DelightQLError {
    match profile {
        "postgres" => Postgres::Connect { message }.into(),
        "duckdb" => DuckDb::Connect { message }.into(),
        _ => Runtime::Transport { message }.into(),
    }
}

// ---------------------------------------------------------------------------
// FatboyManager — what a fatboy-backed connection holds
// ---------------------------------------------------------------------------

pub struct FatboyManager {
    pub profile: String,
    /// Display name of the database (path, dbname, or the resource URL's
    /// path component) — for connection_info, never for spawning.
    pub db: String,
    /// How to (re)spawn children for this connection.
    spawn: SpawnSpec,
    /// The handshaken relay session, spawned LAZILY on first `relay()`.
    /// Constructing a FatboyManager does NOT spawn a child: the CLI's
    /// `--db` entry (query.rs make_connection) builds one purely to carry
    /// route metadata (profile/db) and hands it to the REPL, where the
    /// only live fatboy operations refuse before touching the backend;
    /// the child that actually runs queries is spawned once by the mount!
    /// factory. Deferring the spawn is what collapses a one-shot fatboy
    /// `--db` query from two backend children to one.
    /// Pinned by tests/fatboy_spawn_count.rs.
    relay: OnceLock<FatboyRelay>,
    /// Serializes the lazy spawn so a concurrent first-use cannot mint two
    /// children (get_or_try_init is unstable; this is its stand-in).
    init: Mutex<()>,
    /// Where this connection's adapter is looked for: the handle's own
    /// pin, or the ambient chain.
    search: AdapterSearch,
}

/// The spawn contract for a fatboy child.
#[derive(Clone)]
enum SpawnSpec {
    /// `--database <name-or-path>` (duckdb files; env-completed postgres).
    Database(String),
    /// `--conninfo <libpq-string-or-url>` (worldly postgres:// resources —
    /// libpq accepts its own URL format verbatim).
    Conninfo(String),
}

impl FatboyManager {
    /// Connect by spawning a PRIVATE, parent-scoped fatboy child and
    /// talking the relay protocol over its stdin/stdout (the LSP model).
    /// No socket file, no PDEATHSIG, no lease watchdog: the pipe is the
    /// lifecycle, and the transport reaps the child on drop, so it cannot
    /// outlive us. Portable across Linux/macOS/Windows with no per-OS code.
    pub fn connect(profile: &str, db: &str) -> Result<Self, DelightQLError> {
        Self::connect_in(AdapterSearch::Ambient, profile, db)
    }

    /// `connect`, finding the adapter as `search` says.
    pub fn connect_in(
        search: AdapterSearch,
        profile: &str,
        db: &str,
    ) -> Result<Self, DelightQLError> {
        Self::connect_spec(
            search,
            profile,
            db.to_string(),
            SpawnSpec::Database(db.to_string()),
        )
    }

    /// Connect to a worldly `postgres://` resource: the URL is handed to
    /// libpq verbatim as the conninfo (worldly syntax, worldly semantics).
    pub fn connect_postgres_url(url: &str, display_db: &str) -> Result<Self, DelightQLError> {
        Self::connect_postgres_url_in(AdapterSearch::Ambient, url, display_db)
    }

    /// `connect_postgres_url`, finding the adapter as `search` says.
    pub fn connect_postgres_url_in(
        search: AdapterSearch,
        url: &str,
        display_db: &str,
    ) -> Result<Self, DelightQLError> {
        Self::connect_spec(
            search,
            "postgres",
            display_db.to_string(),
            SpawnSpec::Conninfo(url.to_string()),
        )
    }

    fn connect_spec(
        search: AdapterSearch,
        profile: &str,
        db: String,
        spawn: SpawnSpec,
    ) -> Result<Self, DelightQLError> {
        // Lazy: record the route and how to spawn, but do NOT spawn the
        // child here. The first `relay()` call materializes it. (See the
        // `relay` field's note — this is the one-spawn collapse.)
        Ok(Self {
            profile: profile.to_string(),
            db,
            spawn,
            relay: OnceLock::new(),
            init: Mutex::new(()),
            search,
        })
    }

    /// How this connection finds its adapter.
    pub fn search(&self) -> &AdapterSearch {
        &self.search
    }

    /// A manager whose one session is already open over `transport`, for
    /// tests that stand a scripted party where the adapter child stands.
    #[cfg(test)]
    pub(crate) fn over_transport(profile: &str, transport: Box<dyn Transport + Send>) -> Self {
        let manager = Self {
            profile: profile.to_string(),
            db: String::new(),
            spawn: SpawnSpec::Database(String::new()),
            relay: OnceLock::new(),
            init: Mutex::new(()),
            search: AdapterSearch::Ambient,
        };
        let relay = FatboyRelay::from_transport(transport).expect("the scripted party handshakes");
        let _ = manager.relay.set(relay);
        manager
    }

    /// The handshaken relay session, spawning the fatboy child on the FIRST
    /// call (lazy — see the `relay` field). Later calls reuse it. Fallible:
    /// the spawn/handshake can fail; the failure surfaces here, not at
    /// construction.
    pub fn relay(&self) -> Result<&FatboyRelay, DelightQLError> {
        if let Some(r) = self.relay.get() {
            return Ok(r);
        }
        let _guard = self
            .init
            .lock()
            .map_err(|e| Runtime::poisoned("fatboy init", e))?;
        // Re-check under the lock (another thread may have won the race).
        if let Some(r) = self.relay.get() {
            return Ok(r);
        }
        let child = spawn_fatboy_stdio(&self.search, &self.profile, &self.spawn)?;
        let relay = FatboyRelay::from_child(child)?;
        let _ = self.relay.set(relay);
        Ok(self.relay.get().expect("relay just set under init lock"))
    }
}

/// Spawn a fatboy child: relay protocol over its stdin/stdout, diagnostics
/// inherited onto the host process's stderr. The returned `Child` is handed to a
/// `StdioTransport`, which reaps it on drop.
fn spawn_fatboy_stdio(
    search: &AdapterSearch,
    profile: &str,
    spawn: &SpawnSpec,
) -> Result<Child, DelightQLError> {
    let bin = search.binary(profile);
    let (flag, value) = match spawn {
        SpawnSpec::Database(db) => ("--database", db.as_str()),
        SpawnSpec::Conninfo(ci) => ("--conninfo", ci.as_str()),
    };
    Command::new(&bin)
        .arg(flag)
        .arg(value)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // stderr inherits — fatboy errors surface on the host's stderr.
        .spawn()
        .map_err(|e| adapter_unreachable(profile, fatboy_spawn_message(search, profile, &bin, &e)))
}

/// The refusal a user reads when the adapter isn't there. Speaks the
/// user's register, not the workshop's: name the adapter, list every place
/// the search looked, end with the ways forward (a package that carries
/// the adapter, a directory pinned to one, a source build). Nothing here
/// fetches or installs: a package puts the adapter in place.
fn fatboy_spawn_message(
    search: &AdapterSearch,
    profile: &str,
    bin: &std::path::Path,
    e: &std::io::Error,
) -> String {
    if e.kind() != std::io::ErrorKind::NotFound {
        // Present but unstartable (permissions, wrong arch, …): saying
        // "not installed" would be a lie. Name the file and the cause.
        return format!(
            "cannot start the {} adapter '{}': {}",
            profile,
            bin.display(),
            e
        );
    }
    let name = fatboy_name(profile);
    if let AdapterSearch::Directory(dir) = search {
        // The handle's own pin: nothing else was searched, so nothing
        // else is listed.
        return format!(
            "the {profile} adapter ({name}) is not in {}, the adapter directory this \
             handle was opened with; nothing else was searched.",
            dir.display()
        );
    }
    if let Ok(dir) = std::env::var(FATBOY_DIR_ENV) {
        // The pin is hard: we looked only where it pointed, so listing
        // the other locations would misdescribe the search.
        return format!(
            "the {profile} adapter ({name}) is not in {FATBOY_DIR_ENV}.\n\
             {FATBOY_DIR_ENV} pins the adapter directory to: {dir}\n\
             dql looked only there; unset it to search normally."
        );
    }
    let sibling_dir = std::env::current_exe()
        .ok()
        .and_then(|me| me.parent().map(|d| d.display().to_string()))
        .unwrap_or_else(|| "<unknown>".to_string());
    let store_dir = fatboy_store_dir()
        .map(|d| d.display().to_string())
        .unwrap_or_else(|| "<no home directory>".to_string());
    format!(
        "the {profile} adapter ({name}) is not installed.\n\
         dql looked for it in:\n\
         - next to dql: {sibling_dir}\n\
         - the adapter store: {store_dir}\n\
         - PATH\n\
         An adapter comes with the dql package (pip or npm) or its own package \
         (delightql-{profile}); or set {FATBOY_DIR_ENV} to a directory holding one; \
         from source: cargo build -p delightql-{profile}"
    )
}

#[cfg(test)]
mod received_tests {
    use super::*;
    use delightql_protocol::WireError;
    use delightql_types::diagnostic::{DiagnosticClass, PostgresNative};

    /// The adapter's typed occurrence crosses the CLI road as the same
    /// typed fact: identity, class and message survive the wire unchanged.
    #[test]
    fn a_received_provider_error_keeps_its_identity_and_class() {
        let native = PostgresNative::new("23505", "duplicate key value").expect("a SQLSTATE");
        let sent: DelightQLError = Postgres::Native(native).into();
        let wire = WireError::of(&sent);
        let carried = received_bytes(wire.identity(), wire.message());
        assert_eq!(carried.error_uri(), sent.error_uri());
        assert_eq!(carried.class(), DiagnosticClass::Constraint);
        assert_eq!(carried.to_string(), "duplicate key value");
        let fixed: DelightQLError = Postgres::Connect {
            message: "gone".to_string(),
        }
        .into();
        let wire = WireError::of(&fixed);
        let carried = received_bytes(wire.identity(), wire.message());
        assert_eq!(
            carried.error_uri(),
            "delightql-error://target/postgres/connect"
        );
        assert_eq!(carried.class(), fixed.class());
    }

    /// An identity this build does not declare is a protocol violation, not
    /// a replacement identity chosen here.
    #[test]
    fn an_undeclared_received_identity_is_a_protocol_violation() {
        let carried = received_bytes(b"delightql-error://target/postgres/nonsense", b"peer text");
        assert_eq!(
            carried.error_uri(),
            "delightql-error://runtime/relay/protocol"
        );
        assert!(carried.to_string().contains("target/postgres/nonsense"));
    }
}

#[cfg(test)]
mod handshake_tests {
    use super::*;
    use delightql_protocol::{ClientTerm, ServerTerm, Transport, TransportError, WireError};
    use delightql_types::diagnostic::DiagnosticClass;

    /// A transport that answers the handshake with one prepared term.
    struct Answering(Option<ServerTerm>);

    impl Transport for Answering {
        fn exchange(&mut self, _term: ClientTerm) -> Result<ServerTerm, TransportError> {
            self.0.take().ok_or_else(|| TransportError {
                message: "closed".to_string(),
            })
        }
    }

    /// The msgpack a foreign party would put on the wire for an Error term:
    /// `{"Error": [kind, identity-bytes, message-bytes]}`.
    fn foreign_error_term(identity: &str, message: &str) -> ServerTerm {
        fn bytes(out: &mut Vec<u8>, data: &[u8]) {
            if data.len() < 16 {
                out.push(0x90 | data.len() as u8);
            } else {
                out.push(0xdc);
                out.extend_from_slice(&(data.len() as u16).to_be_bytes());
            }
            for b in data {
                if *b < 0x80 {
                    out.push(*b);
                } else {
                    out.push(0xcc);
                    out.push(*b);
                }
            }
        }
        let mut payload = vec![0x81, 0xa5];
        payload.extend_from_slice(b"Error");
        payload.push(0x93);
        payload.push(0xa6);
        payload.extend_from_slice(b"Syntax");
        bytes(&mut payload, identity.as_bytes());
        bytes(&mut payload, message.as_bytes());
        delightql_protocol::manifest::decode_server(&payload)
            .expect("a foreign party's term decodes")
    }

    #[test]
    fn a_declared_version_rejection_survives_as_that_occurrence() {
        let refusal: DelightQLError = Postgres::Connect {
            message: "no adapter".to_string(),
        }
        .into();
        let transport = Answering(Some(ServerTerm::Error(WireError::of(&refusal))));
        let error = FatboyRelay::from_transport(Box::new(transport))
            .err()
            .expect("rejected");
        assert_eq!(
            error.error_uri(),
            "delightql-error://target/postgres/connect"
        );
        assert_eq!(error.class(), DiagnosticClass::Connection);
        assert_eq!(error.to_string(), "no adapter");
    }

    #[test]
    fn a_foreign_version_rejection_is_the_local_protocol_refusal() {
        let transport = Answering(Some(foreign_error_term(
            "delightql-error://target/postgres/constraint/42P01",
            "a code wearing the wrong class",
        )));
        let error = FatboyRelay::from_transport(Box::new(transport))
            .err()
            .expect("rejected");
        assert_eq!(
            error.error_uri(),
            "delightql-error://runtime/relay/protocol"
        );
        assert!(error
            .to_string()
            .contains("target/postgres/constraint/42P01"));
    }
}
