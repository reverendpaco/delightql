// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The relay-backed `DatabaseConnection`, `DatabaseSchema` and
//! `DatabaseIntrospector`, and the mount components built from them.
//! Catalog discovery is ordinary relay queries (`information_schema`
//! SQL): both engines speak it, only the schema name differs.

use std::sync::Mutex;

use delightql_types::db_traits::{ConnectionAnswer, DatabaseConnection, DbValue, StoredValue};
use delightql_types::diagnostic::{DelightQLError, Mount};
use delightql_types::introspect::{DatabaseIntrospector, DiscoveredAttribute, DiscoveredEntity};
use delightql_types::schema::{ColumnInfo, DatabaseSchema};

use crate::relay::{FatboyManager, RelayAnswer};

fn default_schema(profile: &str) -> &'static str {
    match profile {
        "duckdb" => "main",
        _ => "public",
    }
}

/// The schema a mount introspects: the RECORDED per-mount schema when one
/// was bound, else the engine default for the profile (a bare mount).
/// Keeping the fallback here means the recorded `source_ns` and the
/// introspected schema always name the same thing.
fn effective_schema<'a>(mounted_schema: &'a Option<String>, profile: &str) -> &'a str {
    match mounted_schema.as_deref() {
        Some(s) => s,
        None => default_schema(profile),
    }
}

/// The per-engine enumeration of PERSISTENT schemas. PG keeps public +
/// user + information_schema + pg_catalog and excludes the transient
/// `pg_temp_%` / `pg_toast*` prefixes; DuckDB dedups and excludes
/// `temp`/`system`. Shared by the existence refusal and the `mount_tree!`
/// enumeration.
fn schema_enumeration_sql(profile: &str) -> &'static str {
    match profile {
        "duckdb" => {
            "SELECT DISTINCT schema_name FROM information_schema.schemata \
             WHERE schema_name NOT IN ('temp', 'system') \
             ORDER BY schema_name"
        }
        _ => {
            "SELECT schema_name FROM information_schema.schemata \
             WHERE schema_name NOT LIKE 'pg_temp_%' \
               AND schema_name NOT LIKE 'pg_toast%' \
             ORDER BY schema_name"
        }
    }
}

/// Enumerate the target's persistent schemas over the fatboy relay.
fn enumerate_persistent_schemas(
    mgr: &std::sync::Arc<FatboyManager>,
) -> Result<Vec<String>, DelightQLError> {
    let sql = schema_enumeration_sql(&mgr.profile);
    let rows = mgr.relay()?.query(sql)?.catalog_text();
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect())
}

fn introspect_sql(schema: &str) -> String {
    let schema_lit = schema.replace('\'', "''");
    format!(
        "SELECT t.table_name, t.table_type, \
         c.ordinal_position - 1 AS cid, c.column_name, c.data_type, \
         CASE WHEN c.is_nullable = 'YES' THEN 0 ELSE 1 END AS notnull \
         FROM information_schema.tables t \
         JOIN information_schema.columns c \
           ON t.table_catalog = c.table_catalog \
          AND t.table_schema = c.table_schema \
          AND t.table_name = c.table_name \
         WHERE t.table_schema = '{}' \
         ORDER BY t.table_name, c.ordinal_position",
        schema_lit
    )
}

// ---------------------------------------------------------------------------
// DatabaseConnection / DatabaseIntrospector / DatabaseSchema over the relay
// ---------------------------------------------------------------------------

pub struct FatboyConnection {
    relay: std::sync::Arc<FatboyManager>,
}

impl FatboyConnection {
    pub fn new(relay: std::sync::Arc<FatboyManager>) -> Self {
        Self { relay }
    }

    fn run(&self, sql: &str) -> delightql_types::Result<RelayAnswer> {
        self.relay.relay().and_then(|r| r.query(sql))
    }

    /// A read for a caller that interprets values: the adapter states a
    /// column's kind in its descriptor, not in the cell, so a present cell
    /// is read as catalog text and absence stays `Null`.
    fn catalog_values(
        &self,
        sql: &str,
    ) -> delightql_types::Result<(Vec<String>, Vec<Vec<DbValue>>)> {
        let answer = self.run(sql)?;
        let rows = answer
            .catalog_text()
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|cell| cell.map_or(DbValue::Null, DbValue::Text))
                    .collect()
            })
            .collect();
        Ok((answer.catalog_names(), rows))
    }
}

impl DatabaseConnection for FatboyConnection {
    fn execute(&self, sql: &str, _params: &[DbValue]) -> delightql_types::Result<usize> {
        Ok(self.run(sql)?.rows.len())
    }

    fn last_insert_rowid(&self) -> delightql_types::Result<i64> {
        Ok(0)
    }

    fn query_row_values(
        &self,
        sql: &str,
        _params: &[DbValue],
    ) -> delightql_types::Result<Option<Vec<DbValue>>> {
        let (_cols, rows) = self.catalog_values(sql)?;
        Ok(rows.into_iter().next())
    }

    fn query_all_rows(
        &self,
        sql: &str,
        _params: &[DbValue],
    ) -> delightql_types::Result<(Vec<String>, Vec<Vec<DbValue>>)> {
        self.catalog_values(sql)
    }

    /// The adapter's own answer, on the relay session every other
    /// operation of this connection uses.
    fn query_answer(&self, sql: &str) -> delightql_types::Result<ConnectionAnswer> {
        Ok(self.run(sql)?.into_connection_answer())
    }

    /// A cell states no storage class, so every present value is
    /// unclassified and keeps its bytes; the catalog reading's decode would
    /// replace bytes that are not UTF-8 before any admission saw them.
    fn query_stored_rows(
        &self,
        sql: &str,
    ) -> delightql_types::Result<(Vec<String>, Vec<Vec<StoredValue>>)> {
        let answer = self.run(sql)?;
        let columns = answer.catalog_names();
        let rows = answer
            .rows
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|cell| cell.map_or(StoredValue::Null, StoredValue::Unclassified))
                    .collect()
            })
            .collect();
        Ok((columns, rows))
    }
}

pub struct FatboyIntrospector {
    relay: std::sync::Arc<FatboyManager>,
    /// The mount's bound schema; `None` = the
    /// profile default. Feeds `introspect_sql` so a mount discovers the
    /// entities of the schema it actually bound, not always the default.
    mounted_schema: Option<String>,
}

impl FatboyIntrospector {
    pub fn new(relay: std::sync::Arc<FatboyManager>) -> Self {
        Self::with_schema(relay, None)
    }

    pub fn with_schema(
        relay: std::sync::Arc<FatboyManager>,
        mounted_schema: Option<String>,
    ) -> Self {
        Self {
            relay,
            mounted_schema,
        }
    }
}

impl DatabaseIntrospector for FatboyIntrospector {
    fn introspect_entities(&self) -> delightql_types::Result<Vec<DiscoveredEntity>> {
        let schema = effective_schema(&self.mounted_schema, &self.relay.profile);
        let rows = self
            .relay
            .relay()
            .and_then(|r| r.query(&introspect_sql(schema)))?
            .catalog_text();

        // Rows ordered by (table_name, ordinal): fold into entities.
        let mut entities: Vec<DiscoveredEntity> = Vec::new();
        for row in rows {
            let get = |i: usize| -> String { row.get(i).cloned().flatten().unwrap_or_default() };
            let (table, ttype) = (get(0), get(1));
            let entity_type_id = if ttype.eq_ignore_ascii_case("VIEW") {
                11
            } else {
                10
            };
            if entities
                .last()
                .map(|e: &DiscoveredEntity| e.name.as_str() != table)
                .unwrap_or(true)
            {
                entities.push(DiscoveredEntity {
                    name: table.clone().into(),
                    entity_type_id,
                    attributes: Vec::new(),
                });
            }
            let position: i32 = get(2).parse().unwrap_or(0);
            let notnull = get(5) == "1";
            entities
                .last_mut()
                .unwrap()
                .attributes
                .push(DiscoveredAttribute {
                    name: get(3).into(),
                    data_type: get(4),
                    position,
                    is_nullable: !notnull,
                });
        }
        Ok(entities)
    }

    fn introspect_entities_in_schema(
        &self,
        _schema: &str,
    ) -> delightql_types::Result<Vec<DiscoveredEntity>> {
        // No ATTACH semantics through the fatboy; same as the pipe.
        Ok(vec![])
    }
}

pub struct FatboySchema {
    relay: std::sync::Arc<FatboyManager>,
    /// The mount's bound schema; `None` = the
    /// profile default. Scopes the column lookup to the schema the mount
    /// actually bound.
    mounted_schema: Option<String>,
}

impl FatboySchema {
    pub fn new(relay: std::sync::Arc<FatboyManager>) -> Self {
        Self::with_schema(relay, None)
    }

    pub fn with_schema(
        relay: std::sync::Arc<FatboyManager>,
        mounted_schema: Option<String>,
    ) -> Self {
        Self {
            relay,
            mounted_schema,
        }
    }
}

impl DatabaseSchema for FatboySchema {
    fn get_table_columns(
        &self,
        _schema: Option<&str>,
        table_name: &str,
    ) -> delightql_types::Result<Option<Vec<ColumnInfo>>> {
        let escaped = table_name.replace('\'', "''");
        // Schema scoping, per profile: on Postgres the lookup
        // prefers the SESSION'S OWN temp schema when the name is temp-held,
        // else the mounted schema — PG's own resolution order (temp shadows
        // public for unqualified names). Without it a plan-created temp table
        // (`|> temp_table!(staged(*))(*)`) is invisible to the NEXT statement's
        // column lookup — the read-back registers it, then live resolution
        // scoped to 'public' answers None ("Table not found"). DuckDB never
        // had the hole: its temp objects live in schema `main` (catalog
        // `temp`), the same schema name this query scopes to.
        // Pinned live by
        // `pg_temp_readback_round_trip_and_table_bang_lands_in_public`
        // (crates/delightql-cli/tests/effects_on_targets.rs).
        let mounted = effective_schema(&self.mounted_schema, &self.relay.profile);
        let mounted_lit = mounted.replace('\'', "''");
        let schema_scope = if self.relay.profile == "postgres" {
            format!(
                "COALESCE((SELECT tn.nspname FROM pg_class t \
                  JOIN pg_namespace tn ON tn.oid = t.relnamespace \
                  WHERE t.relname = '{}' \
                    AND t.relnamespace = pg_my_temp_schema()), '{}')",
                escaped, mounted_lit
            )
        } else {
            format!("'{}'", mounted_lit)
        };
        let sql = format!(
            "SELECT c.column_name AS name, \
             CASE WHEN c.is_nullable = 'YES' THEN 0 ELSE 1 END AS notnull, \
             c.ordinal_position - 1 AS cid, \
             c.data_type AS data_type \
             FROM information_schema.columns c \
             WHERE c.table_schema = {} AND c.table_name = '{}' \
             ORDER BY c.ordinal_position",
            schema_scope, escaped
        );
        let rows = self.relay.relay()?.query(&sql)?.catalog_text();
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(
            rows.iter()
                .enumerate()
                .map(|(i, row)| {
                    let get = |j: usize| row.get(j).cloned().flatten().unwrap_or_default();
                    ColumnInfo {
                        name: get(0).into(),
                        nullable: get(1) == "0",
                        position: get(2).parse().unwrap_or(i),
                        declared_type: Some(get(3)).filter(|t| !t.is_empty()),
                        interior: false,
                    }
                })
                .collect(),
        ))
    }

    fn table_exists(
        &self,
        schema: Option<&str>,
        table_name: &str,
    ) -> delightql_types::Result<bool> {
        Ok(self
            .get_table_columns(schema, table_name)?
            .map(|c| !c.is_empty())
            .unwrap_or(false))
    }
}

// ---------------------------------------------------------------------------
// ConnectionComponents assembly (mount path)
// ---------------------------------------------------------------------------

pub fn create_fatboy_system_components(
    mgr: &std::sync::Arc<FatboyManager>,
    mounted_schema: Option<String>,
) -> Result<delightql_types::ConnectionComponents, DelightQLError> {
    // Refuse (loudly) when the resolved schema does not exist on the
    // target rather than bind an empty namespace. The resolved schema is the
    // spelled `#schema` or the engine default (public/main) for a
    // bare mount; both must be a persistent schema of the target. Checked
    // against the SAME enumeration `mount_tree!` mounts (build once, share).
    let resolved = effective_schema(&mounted_schema, &mgr.profile).to_string();
    let schemas = enumerate_persistent_schemas(mgr)?;
    if !schemas.iter().any(|s| s == &resolved) {
        return Err(Mount::Locator {
            message: format!(
                "schema '{}' does not exist on {} database '{}' (available: {})",
                resolved,
                mgr.profile,
                mgr.db,
                schemas.join(", ")
            ),
        }
        .into());
    }
    Ok(delightql_types::ConnectionComponents {
        schema: Box::new(FatboySchema::with_schema(
            mgr.clone(),
            mounted_schema.clone(),
        )),
        connection: std::sync::Arc::new(Mutex::new(FatboyConnection::new(mgr.clone()))),
        introspector: Box::new(FatboyIntrospector::with_schema(
            mgr.clone(),
            mounted_schema.clone(),
        )),
        db_type: mgr.profile.clone(),
        mechanism: "fatboy".to_string(),
        identity: fatboy_resource_identity(mgr),
        // A bare mount records `None` (the engine default, resolved
        // downstream). A spelled `#schema` travels here → the cartridge's
        // `source_ns` → read qualification and durable placement.
        mounted_schema,
    })
}

/// One components per PERSISTENT schema, ALL sharing this ONE
/// FatboyManager (one child / one relay). Each components carries
/// `mounted_schema = Some(schema)` and the SAME resource identity; the
/// registering system binds the first schema as an opened session and
/// every later one as another schema of that session (`LiveSession::SharedWith`),
/// so every sub-namespace lands on ONE connection_id — the load-bearing
/// property that makes a cross-schema `run!` a single-connection,
/// one-bracket plan. The identity is recorded, not what folds them.
pub fn create_fatboy_tree_components(
    mgr: &std::sync::Arc<FatboyManager>,
) -> Result<Vec<(String, delightql_types::ConnectionComponents)>, DelightQLError> {
    let schemas = enumerate_persistent_schemas(mgr)?;
    let identity = fatboy_resource_identity(mgr);
    let mut out = Vec::with_capacity(schemas.len());
    for schema in schemas {
        out.push((
            schema.clone(),
            delightql_types::ConnectionComponents {
                schema: Box::new(FatboySchema::with_schema(mgr.clone(), Some(schema.clone()))),
                connection: std::sync::Arc::new(Mutex::new(FatboyConnection::new(mgr.clone()))),
                introspector: Box::new(FatboyIntrospector::with_schema(
                    mgr.clone(),
                    Some(schema.clone()),
                )),
                db_type: mgr.profile.clone(),
                mechanism: "fatboy".to_string(),
                identity: identity.clone(),
                mounted_schema: Some(schema),
            },
        ));
    }
    Ok(out)
}

/// Resource-asserted identity, obtained at connect: what the session
/// reaches, as the engine itself names it. Postgres names its cluster's
/// system identifier AND the database the session is connected to — one
/// cluster serves many databases, and a session reads and writes exactly
/// one of them, so the cluster alone names a server, not a resource. A
/// DuckDB file's identity is filesystem identity (canonical path). Failure
/// to obtain one degrades gracefully to None — identity is recorded for the
/// catalog and a same-namespace re-mount, never required for a mount.
fn fatboy_resource_identity(mgr: &std::sync::Arc<FatboyManager>) -> Option<String> {
    match mgr.profile.as_str() {
        "postgres" => mgr
            .relay()
            .ok()
            .and_then(|r| {
                r.query(
                    "SELECT system_identifier::text, current_database() FROM pg_control_system()",
                )
                .ok()
            })
            .and_then(|answer| answer.catalog_text().into_iter().next())
            .and_then(|row| {
                let mut cells = row.into_iter();
                let cluster = cells.next().flatten()?;
                let database = cells.next().flatten()?;
                Some(format!("pg-system-id:{cluster}/db:{database}"))
            }),
        "duckdb" => std::fs::canonicalize(&mgr.db)
            .ok()
            .map(|abs| format!("realpath:{}", abs.display())),
        _ => None,
    }
}

/// A scripted party stands where the adapter child stands, so what the
/// connection answers can be compared with cells no engine produced: the
/// party's own Header and Data terms are the expectation.
#[cfg(test)]
mod answer_tests {
    use std::sync::{Arc, Mutex};

    use delightql_protocol::{
        Cell, ClientTerm, Dimension, DirectTransport, Handler, Naming, Orientation, ServerTerm,
    };
    use delightql_types::db_traits::{ConnectionAnswer, DatabaseConnection, DbValue, StoredValue};
    use delightql_types::StatedColumn;

    use super::FatboyConnection;
    use crate::relay::FatboyManager;

    fn dimension(position: u64, name: &str, descriptor: &[u8]) -> Dimension {
        Dimension {
            position,
            name: name.as_bytes().to_vec(),
            descriptor: descriptor.to_vec(),
            naming: Naming::Authored,
        }
    }

    /// Cells whose bytes a lossy UTF-8 reading would change or merge:
    /// absent, empty, the bytes spelling NULL, UTF-8, an embedded NUL,
    /// `00 01 FF`, `00 01 FE` and `00 01 EF BF BD` (one value once
    /// decoded), `FF` and `C3` (likewise).
    fn witness_cells() -> Vec<Cell> {
        vec![
            None,
            Some(vec![]),
            Some(b"NULL".to_vec()),
            Some("h\u{e9}llo".as_bytes().to_vec()),
            Some(vec![0x61, 0x00, 0x62]),
            Some(vec![0x00, 0x01, 0xff]),
            Some(vec![0x00, 0x01, 0xfe]),
            Some(vec![0x00, 0x01, 0xef, 0xbf, 0xbd]),
            Some(vec![0xff]),
            Some(vec![0xc3]),
        ]
    }

    /// The statement result the party answers: one column per witness,
    /// with descriptors a party might state (none, an engine type word, a
    /// non-UTF-8 byte) and positions that are not the column's index.
    fn statement_dimensions() -> Vec<Dimension> {
        (0..witness_cells().len())
            .map(|i| {
                let descriptor: &[u8] = match i % 3 {
                    0 => b"",
                    1 => b"bytea",
                    _ => &[0xfe, b'x'],
                };
                dimension(i as u64 + 1, &format!("c{i}"), descriptor)
            })
            .collect()
    }

    /// Answers every Query with a Header and one Data batch, recording each
    /// statement's text in the order it arrived.
    struct ScriptedParty {
        log: Arc<Mutex<Vec<String>>>,
        pending: Option<Vec<Vec<Cell>>>,
        versions: Arc<Mutex<usize>>,
    }

    impl Handler for ScriptedParty {
        fn handle(&mut self, term: ClientTerm) -> ServerTerm {
            match term {
                ClientTerm::Version {
                    max_message_size,
                    protocol_version,
                    lease_ms,
                    ..
                } => {
                    *self.versions.lock().unwrap() += 1;
                    ServerTerm::Version {
                        max_message_size,
                        protocol_version,
                        lease_ms,
                        orientations: vec![Orientation::Rows],
                    }
                }
                ClientTerm::Query { text } => {
                    let sql = String::from_utf8(text).expect("dql sends UTF-8 SQL");
                    self.log.lock().unwrap().push(sql.clone());
                    let (dimensions, rows) = if sql.contains("information_schema.schemata") {
                        (
                            vec![dimension(1, "schema_name", b"VARCHAR")],
                            vec![vec![Some(b"main".to_vec())], vec![None]],
                        )
                    } else if sql.starts_with("SELECT") {
                        (statement_dimensions(), vec![witness_cells()])
                    } else {
                        (vec![dimension(1, "Count", b"BIGINT")], vec![])
                    };
                    self.pending = Some(rows);
                    ServerTerm::Header {
                        handle: b"h".to_vec(),
                        dimensions,
                    }
                }
                ClientTerm::Fetch { .. } => match self.pending.take() {
                    Some(cells) => ServerTerm::Data { cells },
                    None => ServerTerm::End,
                },
                ClientTerm::Close { .. } => ServerTerm::Ok { count_hint: 0 },
                other => panic!("the scripted party was sent {other:?}"),
            }
        }
    }

    /// A connection over one scripted party, with its statement log and
    /// handshake count.
    fn connection() -> (FatboyConnection, Arc<Mutex<Vec<String>>>, Arc<Mutex<usize>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let versions = Arc::new(Mutex::new(0));
        let party = ScriptedParty {
            log: log.clone(),
            pending: None,
            versions: versions.clone(),
        };
        let manager =
            FatboyManager::over_transport("duckdb", Box::new(DirectTransport::new(party)));
        (FatboyConnection::new(Arc::new(manager)), log, versions)
    }

    #[test]
    fn a_statement_result_is_the_partys_dimensions_and_cells() {
        let (connection, _, _) = connection();
        let answer = connection.query_answer("SELECT 1").expect("an answer");
        let ConnectionAnswer::Cells { columns, rows } = answer else {
            panic!("a party's result is its cells, never re-read values");
        };
        let stated: Vec<StatedColumn> = statement_dimensions()
            .into_iter()
            .map(|d| StatedColumn {
                position: d.position,
                name: d.name,
                descriptor: d.descriptor,
                minted: false,
            })
            .collect();
        assert_eq!(columns, stated);
        assert_eq!(rows, vec![witness_cells()]);
    }

    /// The stored reading carries every present cell as its bytes, with no
    /// class read from the descriptor or the bytes; absence stays `Null`.
    /// The four cells a decode would merge stay four values.
    #[test]
    fn a_stored_read_keeps_each_cell_unclassified_and_exact() {
        let (connection, _, _) = connection();
        let (names, rows) = connection
            .query_stored_rows("SELECT 1")
            .expect("a stored read");
        assert_eq!(names.len(), witness_cells().len());
        let expected: Vec<StoredValue> = witness_cells()
            .into_iter()
            .map(|cell| cell.map_or(StoredValue::Null, StoredValue::Unclassified))
            .collect();
        assert_eq!(rows, vec![expected]);
    }

    #[test]
    fn a_catalog_read_decodes_text_and_keeps_absence() {
        let (connection, _, _) = connection();
        let (names, rows) = connection
            .query_all_rows(
                "SELECT DISTINCT schema_name FROM information_schema.schemata",
                &[],
            )
            .expect("a catalog read");
        assert_eq!(names, ["schema_name"]);
        assert!(matches!(&rows[0][0], DbValue::Text(s) if s == "main"));
        assert!(matches!(rows[1][0], DbValue::Null));
    }

    /// Statements, brackets, TEMP objects, the result read and catalog
    /// reads all reach the one party the connection handshook with once:
    /// no operation opens a session of its own.
    #[test]
    fn every_operation_rides_the_connections_one_session() {
        let (connection, log, versions) = connection();
        connection.execute("BEGIN", &[]).unwrap();
        connection
            .execute("CREATE TEMPORARY TABLE t AS SELECT 1", &[])
            .unwrap();
        connection.query_answer("SELECT * FROM t").unwrap();
        connection
            .query_all_rows(
                "SELECT DISTINCT schema_name FROM information_schema.schemata",
                &[],
            )
            .unwrap();
        connection.execute("COMMIT", &[]).unwrap();
        assert_eq!(*versions.lock().unwrap(), 1);
        assert_eq!(
            *log.lock().unwrap(),
            [
                "BEGIN",
                "CREATE TEMPORARY TABLE t AS SELECT 1",
                "SELECT * FROM t",
                "SELECT DISTINCT schema_name FROM information_schema.schemata",
                "COMMIT",
            ]
        );
    }
}
