// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The C library's connection factories: the in-process SQLite the session
//! boots on, and the user's mounts, routed by resource through the relay
//! host the CLI shares. The library has no pipe coprocess, so a
//! `delightql-siso://` locator refuses here.

use std::sync::{Arc, Mutex};

use delightql_backends::sqlite::connection::SqliteConnectionManager;
use delightql_backends::sqlite::{DynamicSqliteSchema, SqliteConnection, SqliteIntrospector};
use delightql_core::api::{CreatedConnection, Handler};
use delightql_fatboy_relay::{
    classify, create_fatboy_system_components, create_fatboy_tree_components,
    split_schema_fragment, AdapterSearch, FatboyManager, Route,
};
use delightql_sqlite_relay::SqlParty;
use delightql_types::diagnostic::{DelightQLError, Mount};

/// One handle's factory: every mount it builds finds its adapter as
/// `search` says, so two handles in one process may use two installations.
pub struct CabiConnectionFactory {
    search: AdapterSearch,
}

impl CabiConnectionFactory {
    pub fn new(search: AdapterSearch) -> Self {
        Self { search }
    }
}

/// A locator this handle cannot open, as the typed mount refusal.
fn locator(message: &str) -> DelightQLError {
    Mount::Locator {
        message: message.to_string(),
    }
    .into()
}

/// The components of an in-process SQLite file.
fn sqlite_components(
    path: &str,
) -> Result<delightql_types::ConnectionComponents, DelightQLError> {
    let sqlite_conn = SqliteConnectionManager::new_file(path)?;
    let arc = sqlite_conn.get_connection_arc();
    let schema = Box::new(DynamicSqliteSchema::new(arc.clone()));
    let introspector = Box::new(SqliteIntrospector::new(arc.clone()));
    let adapter = SqliteConnection::new(arc.clone());
    let connection: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
        Arc::new(Mutex::new(adapter));
    let identity = arc
        .lock()
        .ok()
        .and_then(|c| c.path().map(|p| p.to_string()))
        .filter(|p| !p.is_empty())
        .and_then(|p| std::fs::canonicalize(&p).ok())
        .map(|abs| format!("realpath:{}", abs.display()));
    Ok(delightql_types::ConnectionComponents {
        connection,
        schema,
        introspector,
        db_type: "sqlite".to_string(),
        mechanism: "in-process".to_string(),
        identity,
        // SQLite has no schema concept; leave unset.
        mounted_schema: None,
    })
}

/// The API-level factory: `open` asks it for the session's own `:memory:`
/// SQLite and for nothing else; the user's mounts go through the
/// types-level factory below.
impl delightql_core::api::ConnectionFactory for CabiConnectionFactory {
    fn create(&self, uri: &str) -> Result<CreatedConnection, DelightQLError> {
        let sqlite_conn = SqliteConnectionManager::new_file(uri)?;

        let arc = sqlite_conn.get_connection_arc();
        let handler: Box<dyn Handler + Send> = Box::new(SqlParty::new(arc.clone()));

        let introspector = Box::new(SqliteIntrospector::new(arc.clone()));

        let adapter = SqliteConnection::new(arc.clone());
        let connection: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(adapter));

        let handler_factory: Box<dyn Fn() -> Box<dyn Handler + Send> + Send + Sync> = {
            let arc = arc.clone();
            Box::new(move || Box::new(SqlParty::new(arc.clone())) as Box<dyn Handler + Send>)
        };

        Ok(CreatedConnection {
            handler,
            handler_factory,
            connection,
            introspector,
            db_type: "sqlite".to_string(),
        })
    }
}

/// The types-level factory, serving `mount!`, `mount_tree!` and `import!`:
/// the resource decides the mechanism (a SQLite file in process, a DuckDB
/// file or a `postgres://` resource through its adapter), and a `#schema`
/// fragment is split off before the resource reaches any engine.
impl delightql_types::ConnectionFactory for CabiConnectionFactory {
    fn create(
        &self,
        uri: &str,
    ) -> Result<delightql_types::ConnectionComponents, DelightQLError> {
        let (base, schema) = split_schema_fragment(uri);
        match classify(&base, None)? {
            Route::Sqlite(path) => {
                if schema.is_some() {
                    return Err(locator(
                        "SQLite has no schemas; a #schema fragment is only meaningful \
                         on a Postgres or DuckDB target (use mount! without a fragment)",
                    ));
                }
                sqlite_components(&path)
            }
            Route::DuckdbFatboy(path) => {
                let mgr = FatboyManager::connect_in(self.search.clone(), "duckdb", &path)?;
                create_fatboy_system_components(&Arc::new(mgr), schema)
            }
            Route::PostgresFatboy { url, display_db } => {
                let mgr =
                    FatboyManager::connect_postgres_url_in(self.search.clone(), &url, &display_db)?;
                create_fatboy_system_components(&Arc::new(mgr), schema)
            }
            Route::Siso { .. } => Err(locator(
                "delightql-siso:// names a pipe coprocess, a mechanism of the dql command; \
                 the library has none. Mount the Postgres or DuckDB resource directly.",
            )),
        }
    }

    /// `mount_tree!`: one connection, one components per persistent schema,
    /// all sharing it; only a schema-bearing target has a tree.
    fn create_tree(
        &self,
        uri: &str,
    ) -> Result<Vec<(String, delightql_types::ConnectionComponents)>, DelightQLError> {
        let (base, schema) = split_schema_fragment(uri);
        if schema.is_some() {
            return Err(locator(
                "mount_tree! mounts every schema; drop the #schema fragment \
                 (use mount! to bind a single schema)",
            ));
        }
        match classify(&base, None)? {
            Route::DuckdbFatboy(path) => {
                let mgr = FatboyManager::connect_in(self.search.clone(), "duckdb", &path)?;
                create_fatboy_tree_components(&Arc::new(mgr))
            }
            Route::PostgresFatboy { url, display_db } => {
                let mgr =
                    FatboyManager::connect_postgres_url_in(self.search.clone(), &url, &display_db)?;
                create_fatboy_tree_components(&Arc::new(mgr))
            }
            Route::Sqlite(_) => Err(locator(
                "SQLite has no schemas; use mount! (mount_tree! is for \
                 Postgres and DuckDB targets)",
            )),
            Route::Siso { .. } => Err(locator(
                "delightql-siso:// names a pipe coprocess, a mechanism of the dql command; \
                 the library has none. Mount the Postgres or DuckDB resource directly.",
            )),
        }
    }
}
