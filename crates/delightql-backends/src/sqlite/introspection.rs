// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
// SQLite Database Introspection Implementation
//
// Implements DatabaseIntrospector trait for user-facing SQLite databases.
// This is for transpilation TARGETS, not runtime infrastructure.

use super::introspect::introspect_sqlite_database;
use delightql_types::diagnostic::Runtime;
use delightql_types::introspect::{DatabaseIntrospector, DiscoveredEntity, StoredRowIdentity};
use delightql_types::Result;
use rusqlite::Connection;
use std::sync::{Arc, Mutex};

/// SQLite introspector for user databases (transpilation targets)
///
/// This implementation queries SQLite's system catalogs to discover tables and views.
/// - Uses `sqlite_master` to find entities
/// - Uses `PRAGMA table_xinfo` to discover columns
///
/// NOTE: This is for user-facing databases, not the runtime _bootstrap database.
pub struct SqliteIntrospector {
    connection: Arc<Mutex<Connection>>,
}

impl SqliteIntrospector {
    /// Create a new SQLite introspector
    pub fn new(connection: Arc<Mutex<Connection>>) -> Self {
        Self { connection }
    }
}

impl DatabaseIntrospector for SqliteIntrospector {
    fn introspect_entities(&self) -> Result<Vec<DiscoveredEntity>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;

        // Call the local introspect_sqlite_database() function
        // Schema is None because we're introspecting the main user database
        introspect_sqlite_database(&*conn, None)
            .map_err(|e| super::engine_error("Failed to introspect SQLite database", e))
    }

    fn introspect_entities_in_schema(&self, schema: &str) -> Result<Vec<DiscoveredEntity>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;

        // Call the local introspect_sqlite_database() function with schema parameter
        introspect_sqlite_database(&*conn, Some(schema)).map_err(|e| {
            super::engine_error(
                &format!("Failed to introspect SQLite schema '{}'", schema),
                e,
            )
        })
    }

    fn introspect_relation(&self, relation_name: &str) -> Result<Option<DiscoveredEntity>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let columns = super::introspect::introspect_table_columns(&conn, None, relation_name)
            .map_err(|e| {
                super::engine_error(
                    &format!("Failed to introspect SQLite relation '{}'", relation_name),
                    e,
                )
            })?;
        if columns.is_empty() {
            return Ok(None);
        }
        Ok(Some(DiscoveredEntity {
            name: relation_name.into(),
            entity_type_id: 10,
            attributes: columns,
        }))
    }

    /// An ordinary table guarantees its columns' declared types by affinity,
    /// a STRICT table by its type rules. A virtual table's module decides
    /// what it holds (an R*Tree keeps `-0.0` in a REAL coordinate), and a
    /// view computes its rows: neither guarantees them.
    fn storage_guarantees_declared_types(
        &self,
        schema: Option<&str>,
        relation_name: &str,
    ) -> Result<Option<bool>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let mut kinds: Vec<String> = Vec::new();
        conn.pragma(schema, "table_list", relation_name, |row| {
            kinds.push(row.get::<_, String>(2)?);
            Ok(())
        })
        .map_err(|e| {
            super::engine_error(
                &format!("Failed to read the storage of SQLite relation '{}'", relation_name),
                e,
            )
        })?;
        Ok(match kinds.as_slice() {
            [kind] => match kind.as_str() {
                "table" | "shadow" => Some(true),
                "virtual" | "view" => Some(false),
                _ => None,
            },
            _ => None,
        })
    }

    /// A stored table keeps its rowid unless it is declared `WITHOUT ROWID`,
    /// where its rows are told apart by their primary key alone (`pk` in
    /// `table_xinfo` is a column's place in that key, from 1).
    /// A column is the rowid itself when it is the table's one primary key
    /// column, declared exactly `INTEGER`, and SQLite keeps no index for that
    /// key: every other primary key (`INTEGER PRIMARY KEY DESC` among them)
    /// has its own `pk` index. The names the table's columns occupy are
    /// `table_xinfo`'s, which lists the generated and hidden columns
    /// `table_info` omits. A view and a virtual table answer nothing.
    fn stored_row_identity(
        &self,
        schema: Option<&str>,
        relation_name: &str,
    ) -> Result<Option<StoredRowIdentity>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let failed = |e: rusqlite::Error| {
            super::engine_error(
                &format!("Failed to read the row identity of SQLite relation '{}'", relation_name),
                e,
            )
        };
        let Some((owner, without_rowid)) = stored_table(&conn, schema, relation_name).map_err(failed)? else {
            return Ok(None);
        };
        let mut keys: Vec<(i64, String, String)> = Vec::new();
        let mut occupied: Vec<delightql_types::SqlIdentifier> = Vec::new();
        conn.pragma(Some(owner.as_str()), "table_xinfo", relation_name, |row| {
            let name = row.get::<_, String>(1)?;
            let place = row.get::<_, i64>(5)?;
            if place > 0 {
                keys.push((place, name.clone(), row.get::<_, String>(2)?));
            }
            occupied.push(name.as_str().into());
            Ok(())
        })
        .map_err(failed)?;
        keys.sort_by_key(|(place, _, _)| *place);
        if without_rowid {
            return Ok(Some(StoredRowIdentity::Unlocated {
                key: keys.iter().map(|(_, name, _)| name.as_str().into()).collect(),
            }));
        }
        let mut key_indexed = false;
        conn.pragma(Some(owner.as_str()), "index_list", relation_name, |row| {
            key_indexed |= row.get::<_, String>(3)? == "pk";
            Ok(())
        })
        .map_err(failed)?;
        let alias = match keys.as_slice() {
            [(_, name, declared)] if declared.eq_ignore_ascii_case("INTEGER") && !key_indexed => {
                Some(name.as_str().into())
            }
            _ => None,
        };
        Ok(Some(StoredRowIdentity::Located { alias, occupied }))
    }

    /// A stored table's generated columns: `table_xinfo`'s `hidden` is 2 for
    /// a virtual generated column and 3 for a stored one. A view and a
    /// virtual table answer nothing.
    fn computed_columns(
        &self,
        schema: Option<&str>,
        relation_name: &str,
    ) -> Result<Option<Vec<delightql_types::SqlIdentifier>>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let failed = |e: rusqlite::Error| {
            super::engine_error(
                &format!("Failed to read the generated columns of SQLite relation '{}'", relation_name),
                e,
            )
        };
        let Some((owner, _)) = stored_table(&conn, schema, relation_name).map_err(failed)? else {
            return Ok(None);
        };
        let mut computed = Vec::new();
        conn.pragma(Some(owner.as_str()), "table_xinfo", relation_name, |row| {
            if matches!(row.get::<_, i64>(6)?, 2 | 3) {
                computed.push(row.get::<_, String>(1)?.as_str().into());
            }
            Ok(())
        })
        .map_err(failed)?;
        Ok(Some(computed))
    }

    /// SQLite's objects: each schema `pragma_database_list` lists, and TEMP,
    /// which every connection holds, listed or not, in the order SQLite
    /// searches them for an unqualified name (TEMP, then main, then the
    /// attached schemas in attachment order); in each, the rows of its own
    /// `sqlite_master`, kind as the engine names it.
    fn target_objects(&self) -> Result<Option<Vec<delightql_types::introspect::TargetObject>>> {
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let mut objects = Vec::new();
        for schema in schemas(&conn)? {
            let mut statement = conn
                .prepare(&format!(
                    "SELECT type, name FROM \"{}\".sqlite_master ORDER BY rowid",
                    schema.replace('"', "\"\"")
                ))
                .map_err(|e| super::engine_error(&format!("Failed to list the objects of schema '{schema}'"), e))?;
            let rows = statement
                .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
                .and_then(|rows| rows.collect::<std::result::Result<Vec<_>, _>>())
                .map_err(|e| super::engine_error(&format!("Failed to list the objects of schema '{schema}'"), e))?;
            objects.extend(rows.into_iter().map(|(kind, name)| delightql_types::introspect::TargetObject {
                schema: schema.clone(),
                kind,
                name,
            }));
        }
        Ok(Some(objects))
    }

    /// The columns of each table and view in the object's own schema, as
    /// `pragma_table_xinfo` answers: generated columns, virtual and stored,
    /// are columns of the relation (its reads publish them); a virtual
    /// table's hidden columns (`hidden` 1) are its call's arguments, not its
    /// heading, and are left out, as the product's reads leave them out.
    /// `position` counts the published columns from 1; an empty declared
    /// type is none. `pragma_table_info` omits generated columns and
    /// renumbers the rest.
    fn target_columns(&self) -> Result<Option<Vec<delightql_types::introspect::TargetColumn>>> {
        let Some(objects) = self.target_objects()? else {
            return Ok(None);
        };
        let conn = self.connection.lock().map_err(|e| {
            Runtime::poisoned(
                "Failed to acquire lock on SQLite connection",
                format!("Connection was poisoned: {}", e),
            )
        })?;
        let mut columns = Vec::new();
        for object in objects.iter().filter(|o| o.kind == "table" || o.kind == "view") {
            let mut statement = conn
                .prepare("SELECT name, type FROM pragma_table_xinfo(?1, ?2) WHERE hidden <> 1 ORDER BY cid")
                .map_err(|e| super::engine_error(&format!("Failed to list the columns of '{}'", object.name), e))?;
            let rows = statement
                .query_map([&object.name, &object.schema], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
                })
                .and_then(|rows| rows.collect::<std::result::Result<Vec<_>, _>>())
                .map_err(|e| super::engine_error(&format!("Failed to list the columns of '{}'", object.name), e))?;
            columns.extend(rows.into_iter().zip(1..).map(|((column, declared), position)| {
                delightql_types::introspect::TargetColumn {
                    schema: object.schema.clone(),
                    name: object.name.clone(),
                    column,
                    position,
                    declared_type: declared.filter(|d| !d.is_empty()),
                }
            }));
        }
        Ok(Some(columns))
    }
}

/// The schemas a connection exposes, in the order SQLite searches them for
/// an unqualified name: TEMP (held by every connection, listed or not), then
/// those `pragma_database_list` lists, main first and the attached ones in
/// attachment order.
fn schemas(conn: &Connection) -> Result<Vec<String>> {
    let mut statement = conn
        .prepare("SELECT name FROM pragma_database_list ORDER BY seq")
        .map_err(|e| super::engine_error("Failed to list the connection's schemas", e))?;
    let mut schemas = statement
        .query_map([], |row| row.get::<_, String>(0))
        .and_then(|rows| rows.collect::<std::result::Result<Vec<_>, _>>())
        .map_err(|e| super::engine_error("Failed to list the connection's schemas", e))?;
    schemas.retain(|s| !s.eq_ignore_ascii_case("temp"));
    schemas.insert(0, "temp".to_string());
    Ok(schemas)
}

/// The stored table an unqualified name reads (the temp schema's, then
/// main's, then an attached one's): its schema, and whether it is declared
/// `WITHOUT ROWID`. A view and a virtual table are none.
fn stored_table(
    conn: &Connection,
    schema: Option<&str>,
    relation_name: &str,
) -> rusqlite::Result<Option<(String, bool)>> {
    let mut listed: Vec<(String, String, bool)> = Vec::new();
    conn.pragma(schema, "table_list", relation_name, |row| {
        listed.push((row.get::<_, String>(0)?, row.get::<_, String>(2)?, row.get::<_, i64>(4)? != 0));
        Ok(())
    })?;
    let rank = |s: &str| match s {
        "temp" => 0,
        "main" => 1,
        _ => 2,
    };
    Ok(listed
        .into_iter()
        .min_by_key(|(s, _, _)| rank(s))
        .filter(|(_, kind, _)| matches!(kind.as_str(), "table" | "shadow"))
        .map(|(owner, _, without_rowid)| (owner, without_rowid)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_introspection_reaches_sqlite_master_without_enumerating_it() {
        let connection = Arc::new(Mutex::new(Connection::open_in_memory().unwrap()));
        connection
            .lock()
            .unwrap()
            .execute("CREATE TABLE users(id INTEGER)", [])
            .unwrap();
        let introspector = SqliteIntrospector::new(connection);

        assert!(introspector
            .introspect_entities()
            .unwrap()
            .iter()
            .all(|entity| entity.name.as_str() != "sqlite_master"));

        let system_relation = introspector
            .introspect_relation("sqlite_master")
            .unwrap()
            .expect("sqlite_master is directly addressable");
        let names: Vec<_> = system_relation
            .attributes
            .iter()
            .map(|attribute| attribute.name.as_str())
            .collect();
        assert_eq!(names, ["type", "name", "tbl_name", "rootpage", "sql"]);

        assert!(introspector
            .introspect_relation("does_not_exist")
            .unwrap()
            .is_none());
    }

    /// A table's generated columns, virtual and stored, are columns of its
    /// heading at their own positions; a virtual table's hidden argument
    /// columns are not.
    #[test]
    fn target_columns_keep_generated_columns_and_leave_hidden_arguments() {
        let connection = Arc::new(Mutex::new(Connection::open_in_memory().unwrap()));
        connection
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TABLE gen(a INTEGER, v INTEGER GENERATED ALWAYS AS (a+1) VIRTUAL, b TEXT,
                                  s INTEGER GENERATED ALWAYS AS (a+2) STORED);
                 CREATE VIEW vg AS SELECT b, s FROM gen;
                 CREATE VIRTUAL TABLE docs USING fts5(body);",
            )
            .unwrap();
        let columns = SqliteIntrospector::new(connection).target_columns().unwrap().expect("SQLite realizes it");
        let of = |name: &str| -> Vec<(String, i64, Option<String>)> {
            columns
                .iter()
                .filter(|c| c.schema == "main" && c.name == name)
                .map(|c| (c.column.clone(), c.position, c.declared_type.clone()))
                .collect()
        };
        let typed = |column: &str, position: i64, declared: &str| (column.to_string(), position, Some(declared.to_string()));
        assert_eq!(
            of("gen"),
            [typed("a", 1, "INTEGER"), typed("v", 2, "INTEGER"), typed("b", 3, "TEXT"), typed("s", 4, "INTEGER")]
        );
        assert_eq!(of("vg"), [typed("b", 1, "TEXT"), typed("s", 2, "INTEGER")]);
        assert_eq!(of("docs"), [("body".to_string(), 1, None)]);
    }

    #[test]
    fn storage_guarantees_declared_types_only_for_stored_tables() {
        let connection = Arc::new(Mutex::new(Connection::open_in_memory().unwrap()));
        connection
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TABLE plain(x REAL);
                 CREATE TABLE strict_one(x REAL) STRICT;
                 CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1);
                 CREATE VIEW v AS SELECT x FROM plain;
                 ATTACH DATABASE ':memory:' AS mounted;
                 CREATE TABLE mounted.far(x REAL);",
            )
            .unwrap();
        let introspector = SqliteIntrospector::new(connection);
        let fact = |schema: Option<&str>, name: &str| introspector.storage_guarantees_declared_types(schema, name).unwrap();

        assert_eq!(fact(None, "plain"), Some(true));
        assert_eq!(fact(None, "strict_one"), Some(true));
        assert_eq!(fact(None, "rt"), Some(false));
        assert_eq!(fact(None, "v"), Some(false));
        assert_eq!(fact(Some("mounted"), "far"), Some(true));
        assert_eq!(fact(None, "absent"), None);
    }
}
