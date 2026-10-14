// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Database Introspection Types
//!
//! This module provides the core introspection trait and types used by both:
//! - `delightql-core` (for runtime/bootstrap database introspection)
//! - `delightql-backends` (for user-facing target database introspection)
//!
//! These are intentionally kept in `delightql-types` to avoid circular dependencies
//! between core and backends.

use crate::error::Result;
use crate::identifier::SqlIdentifier;

/// Backend-agnostic database introspection trait
///
/// This trait allows different database backends (SQLite, DuckDB, Postgres) to provide
/// their own introspection implementations while returning a common format.
///
/// Each backend implements this trait to query its own system catalogs:
/// - SQLite: queries `sqlite_master` and `PRAGMA table_info`
/// - DuckDB: queries `information_schema.tables` and `information_schema.columns`
/// - Postgres: queries `pg_catalog` and `information_schema`
///
/// The discovered entities can be stored in metadata tables regardless
/// of the user database backend.
pub trait DatabaseIntrospector: Send {
    /// Introspect the database and return discovered entities
    ///
    /// # Returns
    /// * `Ok(Vec<DiscoveredEntity>)` - List of discovered tables/views with columns
    /// * `Err(DelightQLError)` - If introspection fails
    fn introspect_entities(&self) -> Result<Vec<DiscoveredEntity>>;

    /// Introspect a specific schema/database and return discovered entities
    ///
    /// This is used for introspecting attached databases (e.g., after ATTACH DATABASE in SQLite).
    /// For databases that don't support schemas, this should behave the same as introspect_entities().
    ///
    /// # Arguments
    /// * `schema` - Schema/database name to introspect
    ///
    /// # Returns
    /// * `Ok(Vec<DiscoveredEntity>)` - List of discovered tables/views with columns in that schema
    /// * `Err(DelightQLError)` - If introspection fails
    fn introspect_entities_in_schema(&self, schema: &str) -> Result<Vec<DiscoveredEntity>>;

    /// Introspect one relation by name, including backend-owned relations
    /// omitted from ordinary catalog enumeration (a table function).
    ///
    /// The default is sufficient for backends whose complete relation set is
    /// enumerable. Backends with relations they do not enumerate override
    /// this to ask for the named relation directly.
    fn introspect_relation(&self, relation_name: &str) -> Result<Option<DiscoveredEntity>> {
        Ok(self
            .introspect_entities()?
            .into_iter()
            .find(|entity| entity.name.as_str() == relation_name))
    }

    /// Whether a relation's storage guarantees its declared column types,
    /// in the backend's own terms: `Some(true)` when every value a column
    /// holds is what its declared type admits there, `Some(false)` when the
    /// storage does not enforce the declaration (a computed relation, or one
    /// whose storage is supplied by other code), `None` when the backend
    /// cannot tell.
    fn storage_guarantees_declared_types(
        &self,
        _schema: Option<&str>,
        _relation_name: &str,
    ) -> Result<Option<bool>> {
        Ok(None)
    }

    /// How a stored table's rows are identified, in the backend's own
    /// terms: whether its storage keeps a row locator a statement can read,
    /// and which stored column, if any, is that locator. `None` when the
    /// backend cannot tell (a view, a virtual table, a relation it does not
    /// serve).
    fn stored_row_identity(
        &self,
        _schema: Option<&str>,
        _relation_name: &str,
    ) -> Result<Option<StoredRowIdentity>> {
        Ok(None)
    }

    /// The columns of a stored table whose values its storage computes (a
    /// SQLite generated column), by name, in the backend's own terms: a
    /// statement reads them and never writes them. `None` when the backend
    /// cannot tell.
    fn computed_columns(
        &self,
        _schema: Option<&str>,
        _relation_name: &str,
    ) -> Result<Option<Vec<SqlIdentifier>>> {
        Ok(None)
    }

    /// Every object the engine holds, in every schema it exposes (its main
    /// schema, its temporary schema, each attached one), each with the kind
    /// the engine names it by (`table`, `view`, `index`, `trigger`, …), in
    /// the backend's own terms, its schemas in the order the engine searches
    /// them for an unqualified name. `None` when the backend has no
    /// realization of the question: the read refuses by name rather than
    /// answer an empty catalog.
    fn target_objects(&self) -> Result<Option<Vec<TargetObject>>> {
        Ok(None)
    }

    /// The columns of every table and view [`Self::target_objects`] answers,
    /// each at its 1-based position with the engine's declared type text,
    /// or none where the engine records none. `None` as there.
    fn target_columns(&self) -> Result<Option<Vec<TargetColumn>>> {
        Ok(None)
    }
}

/// One object a target engine holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetObject {
    pub schema: String,
    pub kind: String,
    pub name: String,
}

/// One column of a table or view a target engine holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetColumn {
    pub schema: String,
    pub name: String,
    pub column: String,
    pub position: i64,
    pub declared_type: Option<String>,
}

/// A stored table's row identity as its backend keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredRowIdentity {
    /// The storage keeps no row locator (a SQLite `WITHOUT ROWID` table).
    /// `key` is the table's declared primary key, its columns in key order;
    /// empty when it declares none.
    Unlocated { key: Vec<SqlIdentifier> },
    /// The storage keeps a row locator. `alias` is the stored column whose
    /// value is that locator (a SQLite `INTEGER PRIMARY KEY`), if one is.
    /// `occupied` is every name a column of the table takes in a statement,
    /// hidden and generated columns included, which a catalog listing of
    /// the table's columns may omit.
    Located {
        alias: Option<SqlIdentifier>,
        occupied: Vec<SqlIdentifier>,
    },
}

/// Discovered entity from database introspection
///
/// Represents a table or view discovered by querying database metadata.
#[derive(Debug, Clone)]
pub struct DiscoveredEntity {
    /// Entity name (table or view name)
    pub name: SqlIdentifier,
    /// Entity type ID from entity_type_enum
    /// - 10 = DBPermanentTable
    /// - 11 = DBPermanentView
    /// - 12 = DBTemporaryTable
    /// - 13 = DBTemporaryView
    pub entity_type_id: i32,
    /// Columns/attributes discovered for this entity
    pub attributes: Vec<DiscoveredAttribute>,
}

/// Discovered column/attribute from database introspection
///
/// Represents a column in a table or view.
#[derive(Debug, Clone)]
pub struct DiscoveredAttribute {
    /// Column name
    pub name: SqlIdentifier,
    /// SQL data type (e.g., "INTEGER", "TEXT", "BOOLEAN")
    pub data_type: String,
    /// Column position (0-indexed)
    pub position: i32,
    /// Whether column accepts NULL values
    pub is_nullable: bool,
}
