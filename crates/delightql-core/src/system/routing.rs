// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Which connection, dialect and physical schema a statement uses, and the
//! catalog reads the compiler host serves for that decision.

use super::{DelightQLSystem, PhysicalRead, BOOTSTRAP_CONNECTION_ID, PRIMARY_CONNECTION_ID};
use crate::ddl::lifecycle::refuse_if_blueprint;
use crate::diagnostic::{Internal, Runtime};
use crate::error::{DelightQLError, Result};
use delightql_types::DatabaseConnection;
use log::debug;
use rusqlite::OptionalExtension;
use std::sync::{Arc, Mutex};

impl DelightQLSystem {
    /// The spelling the catalog holds for the namespace an author wrote.
    /// Case never distinguishes two names, and the catalog compares
    /// namespace names so; everything past this point compares the stored
    /// spelling with itself. The longest prefix the catalog holds takes its
    /// stored spelling and the segments below it stay as written, so a
    /// namespace created under `lib::A` by the spelling `LIB::a::new` is
    /// `lib::A::new`.
    pub(crate) fn namespace_as_stored(&self, written: &str) -> Result<String> {
        let segments: Vec<&str> = written.split("::").collect();
        for held in (1..=segments.len()).rev() {
            let stored: Option<String> = self
                .bootstrap_connection
                .query_row(
                    "SELECT fq_name FROM namespace WHERE fq_name = ?1",
                    [segments[..held].join("::")],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|error| {
                    DelightQLError::from(Runtime::General {
                        message: format!("Failed to read namespace '{written}': {error}"),
                        details: "Namespace catalog read failed".to_string(),
                    })
                })?;
            if let Some(stored) = stored {
                let below = &segments[held..];
                return Ok(std::iter::once(stored.as_str()).chain(below.iter().copied()).collect::<Vec<_>>().join("::"));
            }
        }
        Ok(written.to_string())
    }

    /// Whether this host routes statements to `connection_id`: the runtime
    /// database, or a session the routing map holds (the primary, and every
    /// registered external session). A catalog row alone is not a route —
    /// an attached SQLite schema has a row and is read on the primary.
    pub(crate) fn routes_to(&self, connection_id: i64) -> bool {
        connection_id == BOOTSTRAP_CONNECTION_ID || self.connection_map.contains_key(&connection_id)
    }

    /// The SQL dialect of a SELECTED connection: one this host routes to,
    /// whose catalog row names a transport this host speaks. A connection
    /// this host does not route to, a row the catalog lacks, a transport
    /// it does not name, and a catalog that cannot be read are errors, not
    /// SQLite and not the primary's dialect — a dialect substituted for a
    /// selected connection spells SQL for an engine the statement never
    /// reaches. Selecting the default is [`Self::primary_dialect`], a
    /// separate act.
    pub fn dialect_of_connection(
        &self,
        connection_id: i64,
    ) -> Result<crate::pipeline::generator::SqlDialect> {
        use crate::pipeline::generator::SqlDialect;
        if !self.routes_to(connection_id) {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "connection {connection_id} is not a session this host routes to, so it has no dialect"
                ),
                details: "Unroutable connection selected for its dialect".to_string(),
            }));
        }
        let conn = &self.bootstrap_connection;
        let (connection_type, resource_uri): (i32, String) = conn
            .query_row(
                "SELECT connection_type, resource_uri FROM connection WHERE id = ?1",
                [connection_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| Runtime::catalog("the dialect of a connection", e.to_string()))?
            .ok_or_else(|| {
                DelightQLError::from(Runtime::General {
                    message: format!("the catalog holds no row for connection {connection_id}, so it has no dialect"),
                    details: "Connection row missing".to_string(),
                })
            })?;
        use crate::enums::ConnectionType;
        let unknown = |what: String| {
            DelightQLError::from(Runtime::General {
                message: format!("connection {connection_id} has no dialect this host speaks: {what}"),
                details: "Connection transport without a dialect".to_string(),
            })
        };
        match ConnectionType::from_i32(connection_type) {
            Some(ConnectionType::SqliteFile | ConnectionType::SqliteMemory | ConnectionType::Bootstrap) => {
                Ok(SqlDialect::SQLite)
            }
            Some(ConnectionType::PostgresIpc) => Ok(SqlDialect::PostgreSQL),
            Some(ConnectionType::DuckDb) => Ok(SqlDialect::DuckDB),
            Some(ConnectionType::Pipe) => resource_uri
                .strip_prefix("delightql-siso://")
                .and_then(|rest| rest.split('/').next())
                .and_then(SqlDialect::from_family_name)
                .ok_or_else(|| unknown(format!("the pipe profile of '{resource_uri}' names no dialect"))),
            None => Err(unknown(format!("connection type {connection_type} is not one the catalog declares"))),
        }
    }

    /// The primary's dialect: what a statement that selects no connection
    /// is spelled for. This is the one place the default is chosen; a
    /// lookup of a selected id never falls back to it.
    pub fn primary_dialect(&self) -> Result<crate::pipeline::generator::SqlDialect> {
        self.dialect_of_connection(PRIMARY_CONNECTION_ID)
    }

    /// The connection a query that demands no physical read runs on: the
    /// one backing `main`, the default write target — its mount's
    /// connection, or the primary while nothing is mounted on `main`.
    pub(crate) fn default_target_connection(&self) -> Result<i64> {
        let path = delightql_types::namespace::NamespacePath::from_fq_string(crate::creation_target::DEFAULT_WRITE_TARGET);
        Ok(self
            .resolve_namespace_path(&path)?
            .map_or(PRIMARY_CONNECTION_ID, |(_, connection)| connection))
    }

    /// Every connection this host routes to, each once, in connection
    /// order: the connections a compile window opened before its reads are
    /// known may find its target among.
    pub(crate) fn routed_connections(&self) -> Vec<i64> {
        let mut ids: Vec<i64> = self.connection_map.keys().copied().collect();
        ids.push(BOOTSTRAP_CONNECTION_ID);
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// The dialects of every connection this host routes to, each once, in
    /// connection order: what a compile window opened before its reads are
    /// known may find its target speaks. A routed connection whose dialect
    /// cannot be established fails the enumeration.
    pub(crate) fn admissible_dialects(&self) -> Result<Vec<crate::pipeline::generator::SqlDialect>> {
        let mut dialects = Vec::new();
        for id in self.routed_connections() {
            let dialect = self.dialect_of_connection(id)?;
            if !dialects.contains(&dialect) {
                dialects.push(dialect);
            }
        }
        Ok(dialects)
    }

    /// Whether the catalog records a connection's transport as siso
    /// (connection_type 6). A catalog that cannot be read, or a connection
    /// it does not record, is an error, never "not siso".
    pub(crate) fn connection_is_siso(&self, id: i64) -> Result<bool> {
        let conn = &self.bootstrap_connection;
        let connection_type = conn
            .query_row("SELECT connection_type FROM connection WHERE id = ?1", [id], |r| r.get::<_, i64>(0))
            .map_err(|e| {
                Internal::invariant("connection transport", &format!("the catalog records no transport for connection {id}: {e}"))
            })?;
        Ok(connection_type == 6)
    }

    /// Get the appropriate connection for executing a query based on connection_id
    ///
    /// Routes query execution to the correct physical connection: the
    /// primary and every registered external session.
    ///
    /// # Arguments
    /// * `connection_id` - The connection ID from cartridge metadata
    ///
    /// # Returns
    /// * `Ok(Arc<Mutex<dyn DatabaseConnection>>)` - Arc reference to the appropriate connection
    /// * `Err(...)` - If connection_id is invalid/unknown
    pub fn get_connection(&self, connection_id: i64) -> Result<Arc<Mutex<dyn DatabaseConnection>>> {
        self.connection_map
            .get(&connection_id)
            .cloned()
            .ok_or_else(|| {
                DelightQLError::from(Runtime::General {
                    message: "Unknown connection ID".to_string(),
                    details: format!(
                        "Connection ID {} is not recognized: this host routes the primary session and the external sessions it has registered",
                        connection_id
                    ),
                })
            })
    }

    /// Resolve a namespace path to its backend schema name and connection ID
    ///
    /// This is an engine implementation detail that queries the internal _bootstrap
    /// metadata to map namespace paths to backend schema names and connection routing info.
    /// This method encapsulates all bootstrap access, keeping it internal to the engine.
    ///
    /// # Arguments
    /// * `path` - The namespace path to resolve
    ///
    /// # Returns
    /// * `Ok(Some((schema_name, connection_id)))` - Namespace resolved to backend schema and connection
    /// * `Ok(None)` - Namespace not found or has no activated entities
    /// * `Err(...)` - Database error during resolution
    pub fn resolve_namespace_path(
        &self,
        path: &delightql_types::namespace::NamespacePath,
    ) -> Result<Option<(Option<String>, i64)>> {
        let conn = &self.bootstrap_connection;

        let fq_name = if path.is_empty() {
            "main".to_string()
        } else {
            let path_parts: Vec<String> = path
                .iter()
                .map(|segment| segment.name.to_string())
                .collect();
            path_parts.join("::")
        };

        // NOTE: _bootstrap is a separate connection, NOT attached, so no schema prefix needed
        debug!("resolve_namespace_path: Looking up fq_name={}", fq_name);
        let namespace_id = match conn.query_row(
            "SELECT id FROM namespace WHERE fq_name = ?1",
            [&fq_name],
            |row| row.get::<_, i64>(0),
        ) {
            Ok(id) => {
                debug!("resolve_namespace_path: Found namespace_id={}", id);
                // Blueprint inertness: refuse to resolve any entity through
                // an archived blueprint namespace (or a descendant of one). This
                // is the sole namespace-qualified resolution chokepoint — bare
                // names never reach here, so the
                // scan stays off the hot path. The catalog functor
                // (`{blueprint}::(*)`) resolves through `sys::meta`, not this
                // path, so it stays visible (pinned by companion_linear--61).
                refuse_if_blueprint(&conn, &fq_name)?;
                id
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // THE ONLY OTHER ROUTE — an `alias!` shorthand, itself an
                // exact route. A real namespace always beats a same-named
                // alias (registration refuses the collision); the target
                // re-enters the blueprint guard under its canonical name.
                // Nothing searches the children of `home` or of an enlisted
                // namespace for a plain spelling.
                match conn.query_row(
                    "SELECT n.id, n.fq_name FROM namespace_alias a \
                     JOIN namespace n ON n.id = a.target_namespace_id \
                     WHERE a.alias = ?1",
                    [&fq_name],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
                ) {
                    Ok((id, target_fq)) => {
                        refuse_if_blueprint(&conn, &target_fq)?;
                        id
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => {
                        debug!("resolve_namespace_path: Namespace '{}' not found", fq_name);
                        return Ok(None);
                    }
                    Err(e) => {
                        return Err(Runtime::catalog(
                            "Failed to resolve namespace alias",
                            e.to_string(),
                        ));
                    }
                }
            }
            Err(e) => {
                if e.to_string().contains("no such table") {
                    // Bootstrap table doesn't exist - system not initialized
                    return Ok(None);
                }
                return Err(Runtime::catalog(
                    "Failed to query bootstrap.namespace",
                    e.to_string(),
                ));
            }
        };

        // Step 2: mounted namespaces resolve routing and qualification from
        // their authoritative binding, including valid empty mounts.
        let mounted = conn.query_row(
            "SELECT CASE
                        WHEN m.qualification = 'aliased' THEN m.attach_alias
                        WHEN m.qualification = 'engine_schema' THEN m.engine_schema
                        ELSE NULL
                    END,
                    c.connection_id
             FROM mount m
             JOIN cartridge c ON c.id = m.cartridge_id
             WHERE m.namespace_id = ?1",
            [namespace_id],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?)),
        );
        match mounted {
            Ok(binding) => return Ok(Some(binding)),
            Err(rusqlite::Error::QueryReturnedNoRows) => {}
            Err(e) => {
                return Err(Runtime::catalog(
                    "Failed to resolve namespace mount binding",
                    e.to_string(),
                ));
            }
        }

        // Non-mount namespaces retain the cartridge source namespace model.
        let result = conn.query_row(
            "SELECT DISTINCT c.source_ns, c.connection_id
             FROM activated_entity ae
             JOIN cartridge c ON ae.cartridge_id = c.id
             WHERE ae.namespace_id = ?1
               -- Pure-DQL cartridges have no external connection.  They are
               -- consult definitions, not a backend route; leaving their
               -- NULL connection_id in this routing query turns an otherwise
               -- ordinary namespace miss into a row-decoding failure.
               AND c.connection_id IS NOT NULL
               AND NOT EXISTS (
                    SELECT 1 FROM mount m WHERE m.cartridge_id = c.id
               )
             LIMIT 1",
            [namespace_id],
            |row| {
                let source_ns = row.get::<_, Option<String>>(0)?;
                let connection_id = row.get::<_, i64>(1)?;
                Ok((source_ns, connection_id))
            },
        );

        match result {
            Ok((source_ns, connection_id)) => Ok(Some((source_ns, connection_id))),
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Namespace exists but has no activated entities
                Ok(None)
            }
            Err(e) => Err(Runtime::catalog(
                "Failed to resolve backend schema and connection from bootstrap",
                e.to_string(),
            )),
        }
    }

    /// The schemas of `connection` DQL addresses by a namespace: each engine
    /// schema exactly one mount binding names (its attachment alias, or the
    /// engine schema an external binding qualifies by), with that
    /// namespace's path. A schema two namespaces name has no single address.
    pub(crate) fn schema_addresses(&self, connection: i64) -> Result<std::collections::BTreeMap<String, String>> {
        let conn = &self.bootstrap_connection;
        let bindings: Vec<(String, String)> = conn
            .prepare(
                "SELECT COALESCE(m.attach_alias, m.engine_schema), n.fq_name FROM mount m
                 JOIN namespace n ON n.id = m.namespace_id
                 JOIN cartridge c ON c.id = m.cartridge_id
                 WHERE c.connection_id = ?1 AND COALESCE(m.attach_alias, m.engine_schema) IS NOT NULL",
            )
            .and_then(|mut statement| {
                statement
                    .query_map([connection], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect()
            })
            .map_err(|e| Runtime::catalog("the schema addresses", e.to_string()))?;
        let mut named: std::collections::BTreeMap<String, Vec<String>> = std::collections::BTreeMap::new();
        for (schema, namespace) in bindings {
            named.entry(schema).or_default().push(namespace);
        }
        Ok(named
            .into_iter()
            .filter_map(|(schema, mut namespaces)| (namespaces.len() == 1).then(|| (schema, namespaces.remove(0))))
            .collect())
    }

    /// The objects DQL's catalog records on `connection`, each by the schema
    /// it is placed in, the engine's word for its kind (`table`, `view`) and
    /// its name: every database-object entity a namespace activates whose
    /// physical read reaches that connection. A session object is placed in
    /// the session pool (TEMP); a read placed in no schema (`None`) reaches
    /// whichever relation the engine's search for the unqualified name finds.
    pub(crate) fn recorded_objects(
        &self,
        connection: i64,
    ) -> Result<std::collections::BTreeSet<(Option<String>, &'static str, String)>> {
        let (entities, overlays) = {
            let conn = &self.bootstrap_connection;
            let entities: Vec<(i64, String, String, i32)> = conn
                .prepare(
                    "SELECT e.id, e.name, n.fq_name, e.type FROM entity e
                     JOIN activated_entity ae ON ae.entity_id = e.id
                     JOIN namespace n ON n.id = ae.namespace_id",
                )
                .and_then(|mut statement| {
                    statement
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?
                        .collect()
                })
                .map_err(|e| Runtime::catalog("the recorded objects", e.to_string()))?;
            let overlays: std::collections::BTreeSet<i64> = conn
                .prepare("SELECT entity_id FROM session_overlay")
                .and_then(|mut statement| statement.query_map([], |row| row.get(0))?.collect())
                .map_err(|e| Runtime::catalog("the recorded session objects", e.to_string()))?;
            (entities, overlays)
        };
        let mut recorded = std::collections::BTreeSet::new();
        for (id, name, namespace, kind) in entities {
            use crate::enums::EntityType;
            let kind = match EntityType::from_i32(kind) {
                Ok(EntityType::DbPermanentTable | EntityType::DbTemporaryTable) => "table",
                Ok(EntityType::DbPermanentView | EntityType::DbTemporaryView) => "view",
                _ => continue,
            };
            let read = self.physical_read_of(Some(id), &namespace, &name)?;
            if read.connection_id != connection {
                continue;
            }
            let schema = match read.backend_schema {
                Some(schema) => Some(schema),
                None if overlays.contains(&id) => Some("temp".to_string()),
                None => None,
            };
            recorded.insert((schema, kind, name));
        }
        Ok(recorded)
    }

    /// [`Self::physical_read`] for an identity given by its catalog row (when
    /// the catalog rows it), its namespace and its name.
    pub(crate) fn physical_read_of(
        &self,
        entity_id: Option<i64>,
        namespace_fq: &str,
        entity_name: &str,
    ) -> Result<PhysicalRead> {
        if let Some(entity_id) = entity_id {
            let recorded: Option<i64> = {
                let conn = &self.bootstrap_connection;
                conn.query_row(
                    "SELECT c.connection_id FROM session_overlay so
                     JOIN entity e ON e.id = so.entity_id
                     JOIN cartridge c ON c.id = e.cartridge_id
                     WHERE so.entity_id = ?1",
                    [entity_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| Runtime::catalog("session placement", e.to_string()))?
            };
            if let Some(connection_id) = recorded {
                return Ok(PhysicalRead {
                    connection_id,
                    backend_schema: None,
                });
            }
        }
        let Some((backend_schema, connection_id)) = self.resolve_namespace_path(
            &delightql_types::namespace::NamespacePath::from_fq_string(namespace_fq),
        )?
        else {
            return Err(Internal::invariant(
                "system::physical_read",
                format!("served entity '{entity_name}' names no namespace '{namespace_fq}'"),
            ));
        };
        if connection_id == 1 {
            return Ok(PhysicalRead {
                connection_id,
                backend_schema,
            });
        }
        let conn = &self.bootstrap_connection;
        let facts: &dyn crate::definition_catalog::DefinitionCatalog = &*conn;
        if facts
            .session_holders(connection_id, entity_name)?
            .is_empty()
        {
            return Ok(PhysicalRead {
                connection_id,
                backend_schema,
            });
        }
        // Only a data namespace has a durable placement to spell; any other
        // namespace keeps its read qualification.
        let durable = match crate::creation_target::DataTarget::read(
            facts,
            crate::definition_catalog::NamespaceKey::Fq(namespace_fq),
            "a durable read",
        ) {
            Ok(data) => Some(data.durable().clone()),
            Err(_) => None,
        };
        let Some(durable) = durable else {
            return Ok(PhysicalRead {
                connection_id,
                backend_schema,
            });
        };
        match durable.address_past_session(self.dialect_of_connection(connection_id)?) {
            Some(schema) => Ok(PhysicalRead {
                connection_id,
                backend_schema: Some(schema),
            }),
            // A creation refuses this pair before execution, so the durable
            // object entered the catalog after the session one, by a later
            // mount or refresh; every spelling of it would answer with the
            // session object.
            None => Err(DelightQLError::from(Runtime::Unsupported {
                message: format!(
                    "{namespace_fq}.{entity_name} cannot be read exactly: a session object on its \
                     connection holds the same name, and this engine resolves every \
                     spelling of the durable object's schema into the session pool first"
                ),
            })),
        }
    }

    /// The registered `output_column` attributes of one entity, in position
    /// order.
    pub fn output_columns_for_entity(
        &self,
        entity_id: i64,
    ) -> Result<Vec<delightql_types::schema::ColumnInfo>> {
        let conn = &self.bootstrap_connection;
        let mut stmt = conn
            .prepare(
                "SELECT ea.attribute_name, ea.position, ea.is_nullable, ea.data_type,
                        EXISTS (SELECT 1 FROM interior_entity ie
                                 WHERE ie.parent_entity_id = ea.entity_id
                                   AND ie.column_name = ea.attribute_name) AS interior
                 FROM entity_attribute ea
                 WHERE ea.entity_id = ?1 AND ea.attribute_type = 'output_column'
                 ORDER BY ea.position",
            )
            .map_err(|e| Runtime::catalog("entity column query", e.to_string()))?;
        let cols = stmt
            .query_map([entity_id], |row| {
                let name: String = row.get(0)?;
                let position: i32 = row.get(1)?;
                let is_nullable: Option<i32> = row.get(2)?;
                let data_type: Option<String> = row.get(3)?;
                let interior: i32 = row.get(4)?;
                Ok(delightql_types::schema::ColumnInfo {
                    name: name.into(),
                    nullable: is_nullable.unwrap_or(1) != 0,
                    position: (position + 1) as usize, // 0-based to 1-based
                    declared_type: data_type.filter(|t| !t.is_empty()),
                    interior: interior != 0,
                })
            })
            .map_err(|e| Runtime::catalog("entity column query", e.to_string()))?
            .filter_map(|r| r.ok())
            .collect();
        Ok(cols)
    }
}
