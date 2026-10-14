// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! CLI implementation of ConnectionFactory
//!
//! Bridges the ConnectionFactory trait with the CLI's ConnectionManager,
//! which knows how to create connections for all supported backends
//! (SQLite, delightql-siso://, and the fatboy adapters).

use delightql_core::api::{CreatedConnection, Handler};
use delightql_sqlite_relay::siso::SisoParty;
use delightql_sqlite_relay::SqlParty;
use delightql_types::diagnostic::{DelightQLError, Mount};

use crate::connection::ConnectionManager;

/// CLI connection factory.
///
/// Implements the API-level factory (returns CreatedConnection) for open().
pub struct CliConnectionFactory;

impl delightql_core::api::ConnectionFactory for CliConnectionFactory {
    fn create(&self, uri: &str) -> std::result::Result<CreatedConnection, DelightQLError> {
        // A `#schema` fragment is a client-side locator; strip it so the
        // engine only ever sees the base resource. This API-level
        // door does not carry a schema (CreatedConnection has no such field);
        // schema threading rides the types-level `create` used by mount!.
        let (base, _schema) = delightql_fatboy_relay::split_schema_fragment(uri);
        let uri = base.as_str();
        let conn_mgr = ConnectionManager::new_file(uri)?;
        let handler = make_handler(&conn_mgr)?;
        let connection = conn_mgr.get_database_connection();
        let (introspector, db_type) = make_introspector_and_type(&conn_mgr)?;

        // Create a handler_factory closure that wraps the SAME underlying connection.
        // After mount! does ATTACH, new handlers from this factory see attached databases.
        let handler_factory: Box<dyn Fn() -> Box<dyn Handler + Send> + Send + Sync> =
            match &conn_mgr {
                ConnectionManager::SQLite(sqlite_conn) => {
                    let arc = sqlite_conn.get_connection_arc();
                    Box::new(move || {
                        Box::new(SqlParty::new(arc.clone())) as Box<dyn Handler + Send>
                    })
                }
                ConnectionManager::Pipe(_) => {
                    let db_conn = conn_mgr.get_database_connection();
                    Box::new(move || {
                        Box::new(SisoParty::new(db_conn.clone())) as Box<dyn Handler + Send>
                    })
                }
                ConnectionManager::Fatboy(mgr) => return Err(adapter_is_mounted(&mgr.profile)),
            };

        Ok(CreatedConnection {
            handler,
            handler_factory,
            connection,
            introspector,
            db_type,
        })
    }
}

/// Also implement types-level ConnectionFactory (used by system.rs import!/mount!).
impl delightql_types::ConnectionFactory for CliConnectionFactory {
    fn create(
        &self,
        uri: &str,
    ) -> std::result::Result<delightql_types::ConnectionComponents, DelightQLError> {
        // Strip the client-side `#schema` fragment before the base
        // reaches the engine (libpq / the DuckDB adapter never see it).
        let (base, schema) = delightql_fatboy_relay::split_schema_fragment(uri);
        let conn_mgr = ConnectionManager::new_file(&base)?;

        let connection = conn_mgr.get_database_connection();
        let mut components = conn_mgr.create_system_components(schema)?;
        components.connection = connection;

        Ok(components)
    }

    /// `mount_tree!`'s enumeration half: open ONE connection and
    /// return one components per persistent schema, all sharing that
    /// connection. Delegates to the fatboy path; SQLite/siso refuse.
    fn create_tree(
        &self,
        uri: &str,
    ) -> std::result::Result<Vec<(String, delightql_types::ConnectionComponents)>, DelightQLError>
    {
        // A fragment is meaningless here — mount_tree! mounts EVERY schema.
        let (base, schema) = delightql_fatboy_relay::split_schema_fragment(uri);
        let locator = |message: &str| -> DelightQLError {
            Mount::Locator {
                message: message.to_string(),
            }
            .into()
        };
        if schema.is_some() {
            return Err(locator(
                "mount_tree! mounts every schema; drop the #schema fragment \
                 (use mount! to bind a single schema)",
            ));
        }
        let conn_mgr = ConnectionManager::new_file(&base)?;
        match &conn_mgr {
            ConnectionManager::Fatboy(mgr) => {
                delightql_fatboy_relay::create_fatboy_tree_components(mgr)
            }
            ConnectionManager::SQLite(_) => Err(locator(
                "SQLite has no schemas; use mount! (mount_tree! is for \
                 Postgres and DuckDB targets)",
            )),
            ConnectionManager::Pipe(_) => Err(locator(
                "mount_tree! is not supported over a siso pipe; mount the \
                 Postgres/DuckDB resource directly",
            )),
        }
    }
}

/// An adapter is mounted (`mount!`), never opened as a session's primary:
/// a handler of its own would be a second adapter child, a second engine
/// session beside the one its connection's statements, brackets and TEMP
/// objects use.
fn adapter_is_mounted(profile: &str) -> DelightQLError {
    Mount::Locator {
        message: format!(
            "a {profile} resource is mounted, never opened as the session's primary \
             connection: mount! it (as \"main\" to make it the default namespace)"
        ),
    }
    .into()
}

/// Create a `Box<dyn Handler>` from a ConnectionManager.
///
/// For SQLite: uses SqlParty (streaming cursors).
/// For Pipe: uses SisoParty (eager, buffered).
pub fn make_handler(
    conn_mgr: &ConnectionManager,
) -> Result<Box<dyn Handler + Send>, DelightQLError> {
    match conn_mgr {
        ConnectionManager::Pipe(_) => {
            let db_conn = conn_mgr.get_database_connection();
            Ok(Box::new(SisoParty::new(db_conn)))
        }
        ConnectionManager::Fatboy(mgr) => Err(adapter_is_mounted(&mgr.profile)),
        ConnectionManager::SQLite(sqlite_conn) => {
            let arc = sqlite_conn.get_connection_arc();
            Ok(Box::new(SqlParty::new(arc)))
        }
    }
}

/// Create an introspector and db_type string from a ConnectionManager.
fn make_introspector_and_type(
    conn_mgr: &ConnectionManager,
) -> Result<
    (
        Box<dyn delightql_types::introspect::DatabaseIntrospector>,
        String,
    ),
    DelightQLError,
> {
    match conn_mgr {
        ConnectionManager::SQLite(sqlite_conn) => {
            let raw_conn_arc = sqlite_conn.get_connection_arc();
            let introspector = Box::new(delightql_backends::sqlite::SqliteIntrospector::new(
                raw_conn_arc,
            ));
            Ok((introspector, "sqlite".to_string()))
        }
        ConnectionManager::Pipe(mgr) => {
            let introspector = crate::pipe_exec::create_pipe_introspector(mgr)?;
            Ok((introspector, mgr.profile_name().to_string()))
        }
        ConnectionManager::Fatboy(mgr) => {
            let introspector = Box::new(delightql_fatboy_relay::FatboyIntrospector::new(mgr.clone()));
            Ok((introspector, mgr.profile.clone()))
        }
    }
}
