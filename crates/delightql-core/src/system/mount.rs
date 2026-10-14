// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The mount relation from attach to detach: each mounted namespace's one
//! binding, the shared attach spine and its file, bytes, external, tree and
//! create-first entrances, refresh, unmount, and emptying `main` back to its
//! fixture. A binding that borrowed an already-open schema never detaches it.

use super::created::retire_session_pool;
use super::entity_rows;
use super::population::{ensure_catalog_initialized, register_catalog_wrapper};
use super::removal::{outside_borrow, refuse_while_children_remain, refuse_while_dependents_remain, BorrowedAs};
use super::{
    ensure_namespace_available, validate_producer_target, validate_user_namespace_target, BootstrapTxn,
    CatalogSavepoint,
    DelightQLSystem, LiveSession, PRIMARY_CONNECTION_ID,
};
use crate::ddl::lifecycle::{admit_kind, Verb};
use crate::diagnostic::{Constraint, Internal, Runtime};
use crate::error::{DelightQLError, Result};
use crate::external_effects::CreatedFilePriorState;
use delightql_types::{ConnectionComponents, ConnectionFactory, DatabaseConnection};
use log::debug;
use rusqlite::{Connection, OptionalExtension};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MountBinding {
    namespace_id: i64,
    cartridge_id: i64,
    pub(super) connection_id: i64,
    attach_alias: Option<String>,
    /// Who opened the schema this binding names — `Some("owned")` when this
    /// mount attached it, `Some("borrowed")` when it was already open.
    /// `None` for an external mount, which holds no attachment handle.
    attachment: Option<String>,
    qualification: String,
    engine_schema: Option<String>,
    class: String,
}

/// Who opened the physical schema a mount names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attachment {
    /// This mount attached it, and teardown may detach it.
    Owned,
    /// It was already open. This mount named it and nothing more; closing it
    /// was never this binding's to do.
    Borrowed,
}

impl Attachment {
    fn as_str(self) -> &'static str {
        match self {
            Attachment::Owned => "owned",
            Attachment::Borrowed => "borrowed",
        }
    }
}

impl MountBinding {
    fn attach(
        namespace_id: i64,
        cartridge_id: i64,
        connection_id: i64,
        alias: impl Into<String>,
        attachment: Attachment,
        qualification: impl Into<String>,
    ) -> Self {
        Self {
            namespace_id,
            cartridge_id,
            connection_id,
            attach_alias: Some(alias.into()),
            attachment: Some(attachment.as_str().to_string()),
            qualification: qualification.into(),
            engine_schema: None,
            class: "attach".to_string(),
        }
    }

    /// The schema this binding's teardown may DETACH.
    ///
    /// Not the schema it NAMES: a binding that BORROWED an already-open
    /// schema never acquired the right to close it — the schema may be
    /// SQLite's own `main`, which cannot be detached at all, or another
    /// owner's attachment that is still being read.
    ///
    /// One answer, here, because there is more than one teardown road: the
    /// ordinary destroy and `main`'s empty-back-to-fixture. A road that
    /// decided this for itself would be a second authority, and the second
    /// one is the one that gets it wrong.
    pub(super) fn detachable_alias(&self) -> Option<String> {
        match self.attachment.as_deref() {
            Some("borrowed") => None,
            _ => self.attach_alias.clone(),
        }
    }

    fn external(
        namespace_id: i64,
        cartridge_id: i64,
        connection_id: i64,
        engine_schema: Option<String>,
    ) -> Self {
        Self {
            namespace_id,
            cartridge_id,
            connection_id,
            attach_alias: None,
            attachment: None,
            qualification: if engine_schema.is_some() {
                "engine_schema".to_string()
            } else {
                "unqualified".to_string()
            },
            engine_schema,
            class: "external".to_string(),
        }
    }
}

/// What a mounted namespace's own mount row binds it to.
pub(super) struct BoundNamespace {
    pub(super) source_uri: String,
    pub(super) identity: Option<String>,
    pub(super) connection_id: i64,
    pub(super) entities: usize,
}

/// Parameters for one attach-class mount, consumed by the shared spine
/// (`mount_attach_class`). The path-specific halves —
/// how to attach, and what counts as the same source — travel as closures.
struct AttachClassMount<'a> {
    /// Target namespace fq_name.
    namespace: &'a str,
    /// `cartridge.source_uri` (also the conflict-message spelling).
    source_uri: String,
    /// `namespace.source_path` value (file path or locator).
    source_path: String,
    /// `namespace.provenance` ("file" | "bytes").
    provenance: &'static str,
    /// sys::connections registration: resource / mechanism / identity.
    conn_resource: &'a str,
    conn_mechanism: &'static str,
    conn_identity: Option<String>,
    conn_description: String,
    /// The engine schema this resource is ALREADY open under on the session
    /// connection, when it is.
    ///
    /// A file may be the connection's own `main`, or already attached for
    /// another namespace. Attaching it a second time gives one connection two
    /// independent handles on one file, and SQLite refuses to let one of them
    /// write while the other is reading it — "database is locked", from a
    /// statement with no second party anywhere in sight. One resource, one
    /// schema: the namespace is the naming, and naming a file twice must not
    /// open it twice.
    existing_schema: Option<String>,
}

/// Guard for a freshly attached mount alias. Ordinary mount exits must call
/// `rollback` or `commit` explicitly; `Drop` is only an emergency backstop
/// for panic/unwinding and cannot be the required cleanup path.
struct DetachOnDrop<'a> {
    connection: Arc<Mutex<dyn DatabaseConnection>>,
    alias: &'a str,
    armed: bool,
}

impl DetachOnDrop<'_> {
    fn commit(&mut self) {
        self.armed = false;
    }

    fn rollback(&mut self) -> Result<()> {
        if !self.armed {
            return Ok(());
        }
        let result = match self.connection.lock() {
            Ok(conn) => conn
                .execute(&format!("DETACH DATABASE '{}'", self.alias), &[])
                .map(|_| ())
                .map_err(|error| {
                    DelightQLError::from(Runtime::General {
                        message: format!("Failed to detach mounted alias '{}'", self.alias),
                        details: error.to_string(),
                    })
                }),
            Err(error) => Err(Runtime::poisoned(
                format!(
                    "Failed to acquire connection lock to detach '{}'",
                    self.alias
                ),
                format!("Connection was poisoned: {error}"),
            )),
        };
        // A failed explicit inverse is transferred to session health by the
        // caller. Disarm here so Drop never retries it; reset owns recovery.
        self.armed = false;
        result
    }
}

impl Drop for DetachOnDrop<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        match self.connection.lock() {
            Ok(conn) => {
                if let Err(e) = conn.execute(&format!("DETACH DATABASE '{}'", self.alias), &[]) {
                    debug!("mount cleanup: DETACH '{}' failed: {}", self.alias, e);
                }
            }
            Err(_) => debug!(
                "mount cleanup: connection lock poisoned; alias '{}' may leak",
                self.alias
            ),
        }
    }
}

/// A host-bound database image: static rodata
/// (`include_bytes!`, referenced zero-copy at attach) or an owned
/// runtime-built buffer (copied into SQLite memory at attach). Both are
/// validated once, at bind time, in a scratch connection.
#[derive(Clone)]
pub(super) enum ByteBinding {
    Static(&'static [u8]),
    Owned(std::sync::Arc<[u8]>),
}

/// Byte-binding names are lowercase capability labels: `[a-z][a-z0-9._-]*`.
fn valid_byte_binding_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && chars
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
}

/// Validate a bound image ONCE, at bind time, in a scratch connection —
/// never on the session connection. sqlite3_deserialize installs a buffer
/// without validating it (validation is lazy, on first access), and a
/// garbage image POISONS the hosting connection: every later statement,
/// including the DETACH that would remove it, fails with "file is not a
/// database". Bindings are immutable, so one bind-time proof covers every
/// future mount.
fn validate_sqlite_image(name: &str, bytes: &[u8]) -> Result<()> {
    if bytes.len() < 100 || !bytes.starts_with(b"SQLite format 3\0") {
        return Err(DelightQLError::from(Runtime::General {
            message: format!(
                "byte binding '{}' is not a valid SQLite database image",
                name
            ),
            details: "delightql-bytes:// bindings must be complete SQLite images".to_string(),
        }));
    }
    let mut scratch = Connection::open_in_memory().map_err(|e| {
        Runtime::catalog(
            "Failed to open scratch connection for image validation",
            e.to_string(),
        )
    })?;
    scratch
        .deserialize_read_exact("main", bytes, bytes.len(), true)
        .and_then(|_| {
            scratch.query_row("SELECT count(*) FROM sqlite_master", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .map_err(|e| {
            DelightQLError::from(Runtime::General {
                message: format!(
                    "byte binding '{}' is not a valid SQLite database image: {}",
                    name, e
                ),
                details: "delightql-bytes:// bindings must be complete SQLite images".to_string(),
            })
        })?;
    Ok(())
}

/// Materialize the namespace tree required by a mounted data leaf.
///
/// A qualified mount such as `cli::surface` is two catalog facts, not one flat
/// row whose `name` happens to contain `::`: `cli` is a structural container
/// parented to `_`, and `surface` is the data namespace parented to `cli`.
/// Existing ancestors are reused without changing their ownership kind (a data
/// mount may legitimately live below a consulted library namespace).
fn create_mounted_namespace_path(
    conn: &Connection,
    namespace: &str,
    provenance: &str,
    source_path: &str,
) -> Result<(i32, Vec<String>)> {
    let mut specs =
        crate::import::namespace::parse_namespace_path(conn, namespace).map_err(|e| {
            Runtime::catalog(
                format!("Failed to construct namespace path '{}': {}", namespace, e),
                e.to_string(),
            )
        })?;

    let created_names: Vec<String> = specs.iter().map(|spec| spec.fq_name.clone()).collect();
    // Every segment this mount will CREATE must honor the
    // alias/namespace exclusivity invariant and its parent's name pool.
    for name in &created_names {
        ensure_namespace_available(conn, name)?;
        super::refuse_child_named_like_entity(conn, name)?;
    }
    for spec in &mut specs {
        if spec.fq_name == namespace {
            spec.kind = crate::namespace::NamespaceKind::Data;
            spec.provenance = Some(provenance.into());
            spec.source_path = Some(source_path.into());
        } else {
            spec.kind = crate::namespace::NamespaceKind::Container;
            spec.provenance = Some("mount".into());
            spec.source_path = None;
        }
    }

    crate::import::namespace::create_namespace_hierarchy(conn, &specs).map_err(|e| {
        Runtime::catalog(
            format!("Failed to create namespace path '{}': {}", namespace, e),
            e.to_string(),
        )
    })?;

    let leaf_id = if let Some(leaf) = specs.last() {
        leaf.id
    } else {
        conn.query_row(
            "SELECT id FROM namespace WHERE fq_name = ?1",
            [namespace],
            |row| row.get(0),
        )
        .map_err(|e| {
            Runtime::catalog(
                format!("Failed to find namespace '{}': {}", namespace, e),
                e.to_string(),
            )
        })?
    };

    Ok((leaf_id, created_names))
}

fn register_mounted_catalog_wrappers(
    conn: &Connection,
    namespace: &str,
    created_names: &[String],
    sys_meta_ns_id: i32,
    catalog_id: i32,
) -> Result<()> {
    for fq_name in created_names {
        register_catalog_wrapper(conn, fq_name, sys_meta_ns_id, catalog_id)?;
    }
    // Reused empty leaves (notably `main`, and a former structural parent)
    // are absent from `created_names`; the idempotent registration covers both.
    register_catalog_wrapper(conn, namespace, sys_meta_ns_id, catalog_id)
}

impl DelightQLSystem {
    /// Read the authoritative mount binding for a namespace.  The connection
    /// is intentionally derived through the cartridge: `mount` owns the
    /// namespace↔cartridge binding, and `cartridge.connection_id` is the
    /// single connection authority.
    pub(super) fn mount_binding(
        bootstrap_conn: &Connection,
        namespace_id: i64,
    ) -> Result<Option<MountBinding>> {
        bootstrap_conn
            .query_row(
                "SELECT m.namespace_id, m.cartridge_id, c.connection_id,
                        m.attach_alias, m.attachment, m.qualification,
                        m.engine_schema, m.class
                 FROM mount m
                 JOIN cartridge c ON c.id = m.cartridge_id
                 WHERE m.namespace_id = ?1",
                [namespace_id],
                |row| {
                    Ok(MountBinding {
                        namespace_id: row.get(0)?,
                        cartridge_id: row.get(1)?,
                        connection_id: row.get(2)?,
                        attach_alias: row.get(3)?,
                        attachment: row.get(4)?,
                        qualification: row.get(5)?,
                        engine_schema: row.get(6)?,
                        class: row.get(7)?,
                    })
                },
            )
            .optional()
            .map_err(|e| Runtime::catalog("Failed to read namespace mount binding", e.to_string()))
    }

    /// Insert the single binding for a mounted namespace. The UNIQUE/FK
    /// constraints in `mount` make orphaned bindings and a second namespace
    /// on one cartridge loud. A shared attach ALIAS is not among them: one
    /// file may be named by several namespaces, and the alternative — opening
    /// it once per name — is a self-deadlock. Teardown refcounts instead.
    /// Refresh explicitly clears the old row before inserting its
    /// replacement; an unexpected second writer therefore refuses rather
    /// than silently re-pointing a live namespace. Callers must invoke this
    /// inside their catalog transaction.
    fn record_mount_binding(bootstrap_conn: &Connection, binding: &MountBinding) -> Result<()> {
        bootstrap_conn
            .execute(
                "INSERT INTO mount
                 (namespace_id, cartridge_id, attach_alias, attachment,
                  qualification, engine_schema, class)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    binding.namespace_id,
                    binding.cartridge_id,
                    binding.attach_alias,
                    binding.attachment,
                    binding.qualification,
                    binding.engine_schema,
                    binding.class,
                ],
            )
            .map_err(|e| Runtime::catalog("Failed to record mount binding", e.to_string()))?;
        Ok(())
    }

    /// Remove a binding before its cartridge/namespace is deleted.  Callers
    /// must invoke this inside the same catalog transaction as the cascade.
    pub(super) fn clear_mount_binding(
        bootstrap_conn: &Connection,
        namespace_id: i64,
    ) -> Result<()> {
        bootstrap_conn
            .execute("DELETE FROM mount WHERE namespace_id = ?1", [namespace_id])
            .map_err(|e| Runtime::catalog("Failed to clear mount binding", e.to_string()))?;
        Ok(())
    }

    /// The binding a mounted namespace holds, read through its own mount
    /// row: the source it was mounted from, the identity that source
    /// asserted, the connection its cartridge reaches and how many entities
    /// it activated. `None` for a namespace no mount binds (absent, or a
    /// consulted library's). A catalog that cannot answer is an error.
    pub(super) fn bound_namespace(
        bootstrap_conn: &Connection,
        namespace: &str,
    ) -> Result<Option<BoundNamespace>> {
        bootstrap_conn
            .query_row(
                "SELECT c.source_uri, co.identity, c.connection_id,
                        (SELECT COUNT(*) FROM activated_entity ae WHERE ae.namespace_id = n.id)
                 FROM namespace n
                 JOIN mount m ON m.namespace_id = n.id
                 JOIN cartridge c ON c.id = m.cartridge_id
                 JOIN connection co ON co.id = c.connection_id
                 WHERE n.fq_name = ?1",
                [namespace],
                |row| {
                    Ok(BoundNamespace {
                        source_uri: row.get(0)?,
                        identity: row.get(1)?,
                        connection_id: row.get(2)?,
                        entities: row.get::<_, i64>(3)? as usize,
                    })
                },
            )
            .optional()
            .map_err(|e| Runtime::catalog("Failed to read the namespace's mount binding", e.to_string()))
    }

    /// Bind one database's schemas, each with its own components but all
    /// carrying the one child the factory opened, as `namespace::<schema>`
    /// on ONE connection. Judged before anything is published:
    ///
    /// - no member exists: the first registration opens the session's
    ///   route and every later one binds to it (`LiveSession::SharedWith`);
    /// - every member exists, mounted from this resource (its spelling or
    ///   its asserted identity) and all on one connection: the tree is
    ///   already mounted; the bindings stand and the fresh child is
    ///   discarded, as a same-namespace re-mount discards its handle;
    /// - some members exist and some do not: refused. The existing members
    ///   stand on a session the fresh child is not, so the missing ones can
    ///   neither join that session nor open a second one under the same
    ///   tree without splitting it; delist the tree first.
    ///
    /// Answers the member namespaces in the factory's order.
    pub(crate) fn bind_tree(
        &mut self,
        per_schema: Vec<(String, ConnectionComponents)>,
        namespace: &str,
        uri: &str,
    ) -> Result<Vec<String>> {
        let members: Vec<String> = per_schema
            .iter()
            .map(|(schema, _)| format!("{}::{}", namespace, schema))
            .collect();
        let existing: Vec<(String, BoundNamespace)> = {
            let bootstrap_conn = &self.bootstrap_connection;
            let mut existing = Vec::new();
            for member in &members {
                if let Some(bound) = Self::bound_namespace(&bootstrap_conn, member)? {
                    existing.push((member.clone(), bound));
                }
            }
            existing
        };
        if !existing.is_empty() {
            let spell = |bound: &BoundNamespace| -> String {
                format!("'{}' on connection {}", bound.source_uri, bound.connection_id)
            };
            if existing.len() != members.len() {
                let standing: Vec<String> = existing
                    .iter()
                    .map(|(member, bound)| format!("{member} (from {})", spell(bound)))
                    .collect();
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "mount_tree!() cannot bind '{}' from '{}': {} of its {} schemas are already \
                         mounted — {} — and the rest would open a second session for the same tree. \
                         Delist the mounted members first, or mount the remaining schemas with mount!()",
                        namespace,
                        uri,
                        existing.len(),
                        members.len(),
                        standing.join(", ")
                    ),
                    details: "Tree partly mounted".to_string(),
                }));
            }
            let identity = per_schema.first().and_then(|(_, components)| components.identity.as_deref());
            let one_connection = existing[0].1.connection_id;
            for (member, bound) in &existing {
                let same_resource = bound.source_uri == uri
                    || matches!((identity, bound.identity.as_deref()), (Some(a), Some(b)) if a == b);
                if !same_resource {
                    return Err(DelightQLError::from(Runtime::General {
                        message: format!(
                            "Namespace '{member}' already exists (mounted from '{}'), cannot re-mount from '{uri}'",
                            bound.source_uri
                        ),
                        details: "Duplicate namespace with different source".to_string(),
                    }));
                }
                if bound.connection_id != one_connection {
                    return Err(DelightQLError::from(Runtime::General {
                        message: format!(
                            "mount_tree!() found '{}' mounted across two sessions ({member} is on \
                             connection {}, '{}' on connection {one_connection}); a tree is one session",
                            namespace, bound.connection_id, existing[0].0
                        ),
                        details: "Tree split across sessions".to_string(),
                    }));
                }
            }
            return Ok(members);
        }
        // The first schema's registration opens the session's route; every
        // later schema binds to that same id, since the factory handed every
        // schema one child. A registration answering another connection
        // than the one it was told to share is a defect, never a binding.
        let mut created = Vec::with_capacity(per_schema.len());
        let mut session = LiveSession::Opened;
        for (member, (_, components)) in members.iter().zip(per_schema) {
            let (connection_id, _) = self.register_external_connection(components, member, uri, session)?;
            if let LiveSession::SharedWith(expected) = session {
                if connection_id != expected {
                    return Err(Internal::invariant(
                        "system::bind_tree",
                        format!("'{member}' bound to connection {connection_id} while its tree shares connection {expected}"),
                    ));
                }
            }
            session = LiveSession::SharedWith(connection_id);
            created.push(member.clone());
        }
        Ok(created)
    }

    /// Register an external connection: introspect, register in bootstrap, activate in namespace.
    /// Used by import! when a ConnectionFactory is available (for delightql-siso://, file://, etc.).
    ///
    /// `session` says which live session the namespace binds to: one the
    /// components opened (its own connection row and routing entry), or
    /// another schema of a session already routed. A connection id, once
    /// routed, is never repointed at another session: the namespaces
    /// published under it stand on that session's temporary objects,
    /// options and transaction.
    ///
    /// Returns (connection_id, entity_count) on success.
    pub fn register_external_connection(
        &mut self,
        components: ConnectionComponents,
        namespace: &str,
        connection_uri: &str,
        session: LiveSession,
    ) -> Result<(i64, usize)> {
        // SANCTIONED CATALOG WRITER: the store fence admits definition-table
        // writes only while this window is open.
        let _catalog_window = self.bootstrap_guard.catalog_window();
        let bootstrap_conn = &self.bootstrap_connection;

        // Idempotent mount: a namespace already bound to this resource (the
        // same spelling, or another spelling of the same asserted identity)
        // answers with ITS OWN binding — the connection its mount row
        // reaches, never another session that happens to reach the same
        // resource. A namespace bound to another resource is an error.
        // A namespace that exists but has NO activated entities (e.g. the
        // empty "main" pre-created by open()) is NOT "already mounted" — it
        // is reused and populated below.
        let mut empty_namespace_id: Option<i32> = None;
        match Self::bound_namespace(&bootstrap_conn, namespace)? {
            Some(bound) => {
                let same_spelling = bound.source_uri == connection_uri;
                let same_identity = matches!(
                    (components.identity.as_deref(), bound.identity.as_deref()),
                    (Some(new_id), Some(old_id)) if new_id == old_id
                );
                if same_spelling || same_identity {
                    return Ok((bound.connection_id, bound.entities));
                }
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "Namespace '{}' already exists (mounted from '{}'), cannot re-mount from '{}'",
                        namespace, bound.source_uri, connection_uri
                    ),
                    details: "Duplicate namespace with different source".to_string(),
                }));
            }
            None => {
                // No mount link. The namespace may still EXIST — and if
                // it holds activated entities it is someone else's
                // (a lib/consult namespace deliberately has a NULL
                // link): reusing it would flip it to 'data' and mix the
                // new cartridge into its definitions. Mirror the attach
                // spine's occupancy check: only
                // a genuinely EMPTY namespace is reusable.
                if let Ok(ns_id) = bootstrap_conn.query_row(
                    "SELECT id FROM namespace WHERE fq_name = ?1",
                    [namespace],
                    |row| row.get::<_, i32>(0),
                ) {
                    let occupied: bool = bootstrap_conn
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM activated_entity WHERE namespace_id = ?1)",
                            [ns_id],
                            |row| row.get(0),
                        )
                        .map_err(|e| {
                            Runtime::catalog("Failed to check namespace occupancy", e.to_string())
                        })?;
                    if occupied {
                        return Err(DelightQLError::from(Runtime::General {
                            message: format!(
                                "Namespace '{}' already exists and is in use, cannot mount '{}' over it",
                                namespace, connection_uri
                            ),
                            details: "Namespace occupied".to_string(),
                        }));
                    }
                    empty_namespace_id = Some(ns_id);
                }
            }
        }

        // Determine connection type from db_type string
        let db_type_lower = components.db_type.to_lowercase();
        let connection_type = match db_type_lower.as_str() {
            "sqlite" => 1,
            "duckdb" => 4,
            "postgres" | "postgresql" => 3,
            other => panic!(
                "catch-all hit in system.rs mount_database: unexpected db_type: {}",
                other
            ),
        };

        // Atomic registration: every bootstrap write
        // from here — connection, cartridge, entities, namespace, link,
        // wrappers — rolls back together on any failure, so a partially
        // registered external mount (e.g. a linked namespace whose
        // connection never reached connection_map) cannot exist.
        let txn = BootstrapTxn::begin(&bootstrap_conn, "external_mount")?;

        // The connection row: a live session's own, or the one the shared
        // session is routed under. A shared id this host does not route to
        // is a caller's defect, refused before anything is written.
        let connection_id = match session {
            LiveSession::Opened => crate::import::register_live_connection(
                &bootstrap_conn,
                connection_uri,
                &components.mechanism,
                components.identity.as_deref(),
                connection_type,
                &format!("Mounted database: {}", namespace),
            )
            .map_err(|e| {
                Runtime::catalog(
                    format!("Failed to register connection: {}", e),
                    e.to_string(),
                )
            })? as i64,
            LiveSession::SharedWith(id) => {
                if !self.connection_map.contains_key(&id) {
                    return Err(Internal::invariant(
                        "system::register_external_connection",
                        format!("namespace '{namespace}' binds to connection {id}, which this host does not route to"),
                    ));
                }
                id
            }
        };

        // Introspect the connection to discover entities
        let entities = components.introspector.introspect_entities().map_err(|e| {
            Runtime::catalog(
                format!("Failed to introspect imported database: {}", e),
                e.to_string(),
            )
        })?;

        // Install the source cartridge. `source_ns` remains source metadata;
        // the binding written below owns qualification policy. A specific
        // schema (`#schema` / `mount_tree!`) is retained here
        // for non-mount source consumers too, but mounted reads do not infer
        // policy from this nullable field.
        let cartridge_id = {
            bootstrap_conn
                .execute(
                    "INSERT INTO cartridge (language, source_type_enum, source_uri, source_ns, connected, connection_id, is_universal)
                     VALUES (?1, ?2, ?3, ?4, 1, ?5, 0)",
                    rusqlite::params![
                        connection_type,
                        crate::bootstrap::SourceType::Db.as_i32(),
                        connection_uri,
                        components.mounted_schema.as_deref(),
                        connection_id,
                    ],
                )
                .map_err(|e| {
                    Runtime::catalog("Failed to insert cartridge", e.to_string())
                })?;
            bootstrap_conn.last_insert_rowid() as i32
        };

        // Insert discovered entities into bootstrap metadata
        let entity_count = entities.len();
        crate::bootstrap::introspect::insert_discovered_entities(
            &bootstrap_conn,
            cartridge_id,
            &entities,
        )
        .map_err(|e| {
            Runtime::catalog(
                format!("Failed to insert discovered entities: {}", e),
                e.to_string(),
            )
        })?;

        // Create the namespace — or reuse a pre-existing EMPTY one (the
        // "main" namespace open() pre-creates), recording its new source.
        let (namespace_id, created_names) = if let Some(id) = empty_namespace_id {
            bootstrap_conn
                .execute(
                    "UPDATE namespace
                     SET kind = 'data', provenance = 'uri', source_path = ?2
                     WHERE id = ?1",
                    rusqlite::params![id, connection_uri],
                )
                .map_err(|e| Runtime::catalog("Failed to update empty namespace", e.to_string()))?;
            (id, Vec::new())
        } else {
            create_mounted_namespace_path(&bootstrap_conn, namespace, "uri", connection_uri)?
        };

        // Activate all entities from the cartridge in the namespace
        crate::import::activate_entities_from_cartridge(
            &bootstrap_conn,
            cartridge_id,
            namespace_id,
        )
        .map_err(|e| {
            Runtime::catalog(format!("Failed to activate entities: {}", e), e.to_string())
        })?;

        // External/factory mounts have no ATTACH alias.  Their qualification
        // policy is the mounted engine schema (or unqualified engine default)
        // and their live connection is retained in the registry-owned maps.
        Self::record_mount_binding(
            &bootstrap_conn,
            &MountBinding::external(
                namespace_id as i64,
                cartridge_id as i64,
                connection_id,
                components.mounted_schema.clone(),
            ),
        )?;

        // Register catalog wrapper for the new namespace (lazy-init catalog if needed)
        let catalog_id = ensure_catalog_initialized(&self.catalog_cartridge_id, &bootstrap_conn)?;
        let sys_meta_ns_id: i32 = bootstrap_conn
            .query_row(
                "SELECT id FROM namespace WHERE fq_name = 'sys::meta'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| {
                Runtime::catalog(
                    "Failed to query sys::meta namespace for catalog wrapper",
                    e.to_string(),
                )
            })?;
        register_mounted_catalog_wrappers(
            &bootstrap_conn,
            namespace,
            &created_names,
            sys_meta_ns_id,
            catalog_id,
        )?;

        debug!(
            "register_external_connection: Registered {} entities in namespace '{}' (connection_id={})",
            entity_count, namespace, connection_id
        );

        // All bootstrap writes landed — commit before touching the
        // in-memory maps, so catalog and maps can never disagree.
        txn.commit()?;

        // Route the session the registration opened. A shared session is
        // already routed, and stays as its opener registered it: inserting
        // here would repoint the id at another handle of the same child
        // and replace the opener's schema and introspector.
        if session == LiveSession::Opened {
            self.connection_map
                .insert(connection_id, components.connection);
            self.introspector_map
                .insert(connection_id, components.introspector);
            self.journal_external_connection(connection_id);
        }

        Ok((connection_id, entity_count))
    }

    /// Install the connection factory used to mount URI-scheme databases
    /// (`delightql-siso://`, etc.). Without it, `mount_database` on a URI errors with
    /// "connection factory not available in this context". Installed by
    /// `open()` when the embedding provides a types-level factory.
    pub fn set_connection_factory(&mut self, factory: Box<dyn ConnectionFactory>) {
        self.connection_factory = Some(factory);
    }

    /// `mount_tree!()`'s system half:
    /// enumerate the target's PERSISTENT schemas and bind one sub-namespace
    /// per schema (`namespace::<schema>`), ALL on ONE connection.
    ///
    /// The factory's `create_tree` opens a single connection (one fatboy
    /// child) and hands back one `ConnectionComponents` per schema. The
    /// first registration opens the route; every later one binds its
    /// schema to that session (`LiveSession::SharedWith`), so every
    /// sub-namespace lands on ONE `connection_id` (a cross-schema `run!`
    /// is a single-connection, one-bracket plan). Returns the created
    /// sub-namespaces in enumeration order (for the receipt's JSON array).
    /// SQLite/siso targets refuse inside `create_tree`.
    pub fn mount_database_tree(&mut self, uri: &str, namespace: &str) -> Result<Vec<String>> {
        // SANCTIONED CATALOG WRITER: the store fence admits definition-table
        // writes only while this window is open.
        let _catalog_window = self.bootstrap_guard.catalog_window();
        // System name guard: the USER-TYPED root may not take over a reserved
        // system name (the sub-namespaces derive from it).
        validate_user_namespace_target(namespace)?;
        validate_producer_target(namespace, super::Producer::Data)?;

        // Enumerate + build per-schema components (all sharing one child).
        // The factory borrow ends here (NLL), freeing `&mut self` for the
        // registration loop below (mount_database's own pattern).
        let per_schema = {
            let factory = self.connection_factory.as_ref().ok_or_else(|| {
                DelightQLError::from(Runtime::General {
                    message: format!(
                        "Cannot mount_tree! '{}': URI schemes require a connection factory \
                         (not available in this context)",
                        uri
                    ),
                    details: "No connection factory configured".to_string(),
                })
            })?;
            factory.create_tree(uri)?
        };

        if per_schema.is_empty() {
            return Err(DelightQLError::from(Runtime::General {
                message: format!("mount_tree!() found no persistent schemas on '{}'", uri),
                details: "Empty schema tree".to_string(),
            }));
        }

        self.bind_tree(per_schema, namespace, uri)
    }

    /// Bind a static database image under a host-chosen name, resolvable by
    /// `mount!("delightql-bytes://<name>", ...)(*)`.
    /// Names are lowercase capability labels (`[a-z][a-z0-9._-]*`) and are
    /// immutable for the life of the handle: rebinding refuses, even to the
    /// same bytes, so a locator's referent can never change underneath a
    /// mounted namespace.
    pub fn bind_static_bytes(&mut self, name: &str, bytes: &'static [u8]) -> Result<()> {
        if !valid_byte_binding_name(name) {
            return Err(DelightQLError::from(Constraint::General {
                message: format!(
                    "invalid byte-binding name '{}': expected [a-z][a-z0-9._-]*",
                    name
                ),
            }));
        }
        if self.byte_bindings.contains_key(name) {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "byte binding '{}' already exists — bindings are immutable",
                    name
                ),
                details: "Rebinding refuses so a locator's referent cannot change".to_string(),
            }));
        }
        validate_sqlite_image(name, bytes)?;
        self.byte_bindings
            .insert(name.to_string(), ByteBinding::Static(bytes));
        Ok(())
    }

    /// Owned-buffer sibling of `bind_static_bytes` (same grammar,
    /// immutability, and bind-time validation): for images built at
    /// runtime, e.g. the CLI's live surface database. The buffer is copied
    /// into SQLite-owned memory at attach.
    pub fn bind_owned_bytes(&mut self, name: &str, bytes: Vec<u8>) -> Result<()> {
        if !valid_byte_binding_name(name) {
            return Err(DelightQLError::from(Constraint::General {
                message: format!(
                    "invalid byte-binding name '{}': expected [a-z][a-z0-9._-]*",
                    name
                ),
            }));
        }
        if self.byte_bindings.contains_key(name) {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "byte binding '{}' already exists — bindings are immutable",
                    name
                ),
                details: "Rebinding refuses so a locator's referent cannot change".to_string(),
            }));
        }
        validate_sqlite_image(name, &bytes)?;
        self.byte_bindings.insert(
            name.to_string(),
            ByteBinding::Owned(std::sync::Arc::from(bytes)),
        );
        Ok(())
    }

    /// Mount a database and register it with a namespace
    ///
    /// This is called by the `mount!()` pseudo-predicate to:
    /// 1. Open a database connection at the specified path or URI
    /// 2. Register it in the bootstrap connection table
    /// 3. Introspect its schema and install as a cartridge
    /// 4. Activate all entities into the specified namespace
    /// 5. Add the connection to the routing map
    ///
    /// # Arguments
    /// * `db_path` - Path to the database file or URI (e.g., "delightql-siso://snowflake")
    /// * `namespace` - Namespace name to register (e.g., "mfg", "sales")
    ///
    /// # Returns
    /// * `Ok(())` - Database successfully mounted and namespace registered
    /// * `Err(...)` - If database cannot be opened, introspected, or registered
    ///
    /// # Example
    /// ```ignore
    /// system.mount_database("./data.db", "mydata")?;
    /// // Now can query: mydata::users(*)
    /// ```
    pub fn mount_database(&mut self, db_path: &str, namespace: &str) -> Result<()> {
        // SANCTIONED CATALOG WRITER: the store fence admits definition-table
        // writes only while this window is open.
        let _catalog_window = self.bootstrap_guard.catalog_window();
        // System name guard: a USER-TYPED mount target
        // may not take over or nest under a reserved system name. mount_database
        // is only reached from the user-facing mount! verb (surface + embedded
        // directive), never from system-minted machinery.
        validate_user_namespace_target(namespace)?;
        validate_producer_target(namespace, super::Producer::Data)?;

        // delightql-bytes:// resolves BEFORE the generic URI→factory routing:
        // it is attach-class — the image joins the
        // session connection's schema space so the mounted namespace is
        // joinable — never a separate factory-created backend.
        if let Some(binding_name) = db_path.strip_prefix("delightql-bytes://") {
            return self.mount_database_from_static_bytes(binding_name, namespace);
        }

        let has_uri_scheme = db_path.contains("://");
        if has_uri_scheme {
            if let Some(factory) = self.connection_factory.as_ref() {
                let components = factory.create(db_path)?;
                self.register_external_connection(components, namespace, db_path, LiveSession::Opened)?;
                return Ok(());
            } else {
                return Err(DelightQLError::from(Runtime::General {
    message: format!(
                        "Cannot mount '{}': URI schemes require a connection factory (not available in this context)",
                        db_path
                    ),
    details: "No connection factory configured".to_string(),
}));
            }
        }

        // A relative path resolves against the base directory in force; there is
        // no fallback to the process directory.
        let resolved_path = self.resolve_path(db_path)?;
        let db_path = resolved_path.display().to_string();
        let db_path = db_path.as_str();

        // Guard: file must exist and be a valid SQLite database
        let path = std::path::Path::new(db_path);
        if !path.exists() {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "mount!() failed: file '{}' does not exist. \
                     mount!() attaches an existing database; to create a new \
                     SQLite database there, use mount_new!() with the same arguments.",
                    db_path
                ),
                details: "File not found".to_string(),
            }));
        }
        {
            use std::io::Read;
            let mut file = std::fs::File::open(path).map_err(|e| {
                DelightQLError::from(Runtime::General {
                    message: format!("mount!() failed: cannot open '{}': {}", db_path, e),
                    details: "File open failed".to_string(),
                })
            })?;
            let mut header = [0u8; 16];
            let bytes_read = file.read(&mut header).map_err(|e| {
                DelightQLError::from(Runtime::General {
                    message: format!("mount!() failed: cannot read '{}': {}", db_path, e),
                    details: "File read failed".to_string(),
                })
            })?;
            // DuckDB file (magic "DUCK" at offset 8): route through the
            // connection factory like any external resource — the factory
            // classifies the path and picks the duckdb adapter
            // (resource-first surface).
            if bytes_read >= 12 && &header[8..12] == b"DUCK" {
                if let Some(factory) = self.connection_factory.as_ref() {
                    let components = factory.create(db_path)?;
                    self.register_external_connection(components, namespace, db_path, LiveSession::Opened)?;
                    return Ok(());
                }
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "mount!() failed: '{}' is a DuckDB database but no \
                         connection factory is available",
                        db_path
                    ),
                    details: "No connection factory".to_string(),
                }));
            }
            // mount! is attach-only. An empty (0-byte, e.g. /dev/null) or
            // short file is not a
            // valid SQLite database and is rejected here — create intent
            // belongs to mount_new!, which materializes a valid header first.
            // Pinned by crates/delightql-cli/tests/mount_validation.rs.
            if bytes_read < 16 || &header != b"SQLite format 3\0" {
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "mount!() failed: '{}' is not a valid SQLite database",
                        db_path
                    ),
                    details: "Invalid database file".to_string(),
                }));
            }
        }

        // ── Everything past validation is the shared attach-class spine:
        // authoritative idempotency, atomic
        // registration, one unforgettable tail. Only the file-mount
        // specifics live here, as closures.
        let attach_identity = std::fs::canonicalize(db_path)
            .ok()
            .map(|abs| format!("realpath:{}", abs.display()));
        let same_path = db_path.to_string();
        let same_source = move |existing: &str| -> bool {
            // Different SPELLING may still be the same FILE (the symlink
            // trap): compare filesystem identity.
            if existing == same_path {
                return true;
            }
            match (
                std::fs::canonicalize(existing),
                std::fs::canonicalize(&same_path),
            ) {
                (Ok(a), Ok(b)) => a == b,
                _ => false,
            }
        };
        let existing_schema = self.open_schema_for_file(db_path);
        let attach_path = db_path.to_string();
        let attach = move |conn: &dyn DatabaseConnection, alias: &str| -> Result<()> {
            conn.execute(
                &format!("ATTACH DATABASE '{}' AS '{}'", attach_path, alias),
                &[],
            )
            .map(|_| ())
            .map_err(|e| {
                DelightQLError::from(Runtime::General {
                    message: format!("Failed to attach database: {}", e),
                    details: e.to_string(),
                })
            })
        };
        self.mount_attach_class(
            AttachClassMount {
                namespace,
                source_uri: format!("file://{}", db_path),
                source_path: db_path.to_string(),
                provenance: "file",
                conn_resource: db_path,
                conn_mechanism: "attach",
                conn_identity: attach_identity,
                conn_description: format!("Mounted database: {}", namespace),
                existing_schema,
            },
            &same_source,
            &attach,
        )
    }

    /// The engine schema the session connection ALREADY holds this file
    /// under, if any.
    ///
    /// The connection answers, not the catalog: `PRAGMA database_list` is
    /// where the session's own `main` shows up, and the session's main is the
    /// case the catalog cannot see — nothing mounted it, so no namespace
    /// records it. Filesystem identity, not spelling, because `main.sqlite`
    /// and `./main.sqlite` and a symlink to either are one file.
    ///
    /// `None` for anything unresolvable: a connection that cannot answer, a
    /// path that cannot be canonicalized, an in-memory or temp schema (empty
    /// file). Not knowing means attaching.
    fn open_schema_for_file(&self, db_path: &str) -> Option<String> {
        let want = std::fs::canonicalize(db_path).ok()?;
        let guard = self.connection.lock().ok()?;
        let (_cols, rows) = guard.query_all_rows("PRAGMA database_list", &[]).ok()?;
        rows.iter().find_map(|row| {
            let alias = row.get(1)?.as_wire_text()?;
            let file = row.get(2)?.as_wire_text()?;
            if file.is_empty() {
                return None;
            }
            (std::fs::canonicalize(file).ok()? == want).then_some(alias)
        })
    }

    /// The shared attach-class mount spine. Every
    /// attach-class mount path (file, `delightql-bytes://`; `mount_new!` by
    /// delegation) runs through here, so the recipe is correct exactly once:
    ///
    /// - IDENTITY IS AUTHORITATIVE: idempotency consults
    ///   `namespace.source_path` — never `activated_entity` joins — so a
    ///   valid-but-empty database has an identity too.
    /// - FAILURE IS ATOMIC: all bootstrap writes run inside one transaction,
    ///   and any failure after attachment rolls the metadata back AND
    ///   detaches the alias — a failed mount leaves nothing behind.
    /// - THE TAIL IS UNFORGETTABLE: connection → cartridge → entities →
    ///   namespace → activation → catalog wrappers → schema refresh happen
    ///   here, so a new mount path cannot partially transcribe the recipe.
    fn mount_attach_class(
        &mut self,
        m: AttachClassMount<'_>,
        same_source: &dyn Fn(&str) -> bool,
        attach: &dyn Fn(&dyn DatabaseConnection, &str) -> Result<()>,
    ) -> Result<()> {
        let bootstrap_conn = &self.bootstrap_connection;

        // ── Authoritative idempotency (namespace.source_path) ──
        let existing: Option<(i32, Option<String>)> = match bootstrap_conn.query_row(
            "SELECT id, source_path FROM namespace WHERE fq_name = ?1",
            [m.namespace],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok(pair) => Some(pair),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => {
                return Err(Runtime::catalog(
                    "Failed to check namespace existence",
                    e.to_string(),
                ));
            }
        };
        let existing_namespace_id: Option<i32> = match existing {
            None => None,
            Some((_, Some(ref existing_source))) if !existing_source.is_empty() => {
                if same_source(existing_source) {
                    // Same resource (any spelling) — idempotent, skip.
                    return Ok(());
                }
                return Err(DelightQLError::from(Runtime::General {
    message: format!(
                        "Namespace '{}' already exists (mounted from '{}'), cannot re-mount from '{}'",
                        m.namespace, existing_source, m.source_uri
                    ),
    details: "Duplicate namespace with different source".to_string(),
}));
            }
            Some((ns_id, _)) => {
                // Namespace exists with no recorded source (e.g. a
                // pre-created empty "main"). Reusable only while nothing is
                // activated in it — an occupied namespace is someone else's.
                let occupied: bool = bootstrap_conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM activated_entity WHERE namespace_id = ?1)",
                        [ns_id],
                        |row| row.get(0),
                    )
                    .map_err(|e| {
                        Runtime::catalog("Failed to check namespace occupancy", e.to_string())
                    })?;
                if occupied {
                    return Err(DelightQLError::from(Runtime::General {
    message: format!(
                            "Namespace '{}' already exists and is in use, cannot mount '{}' over it",
                            m.namespace, m.source_uri
                        ),
    details: "Namespace occupied".to_string(),
}));
                }
                Some(ns_id)
            }
        };

        // Auto-generate unique SQLite schema alias
        let next_id: i32 = bootstrap_conn
            .query_row(
                "SELECT COALESCE(MAX(id), 0) + 1 FROM cartridge",
                [],
                |row| row.get(0),
            )
            .map_err(|e| Runtime::catalog("Failed to query next cartridge ID", e.to_string()))?;
        let schema_alias = match &m.existing_schema {
            Some(alias) => alias.clone(),
            None => format!("_imported_{}", next_id),
        };
        debug!(
            "mount_attach_class: alias {} for {} -> {}",
            schema_alias, m.source_uri, m.namespace
        );

        // The identity check and alias allocation are complete before the
        // target is touched.

        // ── Attach, unless the connection already holds this resource. No
        // bootstrap writes have happened yet, so an attach failure needs no
        // rollback. ──
        if m.existing_schema.is_none() {
            {
                let user_conn = self.connection.lock().map_err(|e| {
                    Runtime::poisoned(
                        "Failed to acquire user connection lock",
                        format!("Connection was poisoned: {}", e),
                    )
                })?;
                attach(&*user_conn, &schema_alias)?;
            }
            // A liminal program abort must detach what it attached; the
            // journal rollback is best-effort, so a mount failure that
            // already detached the alias makes the abort's DETACH a harmless
            // no-op.
            self.journal_attached_sqlite(schema_alias.clone());
        }

        // ── Registration, atomically: one bootstrap transaction, with
        // the alias guard armed from here — BEGIN failure, registration
        // failure, and COMMIT failure all detach on every exit path.
        //
        // Armed only for a schema THIS mount attached. Detaching one it found
        // already open would close a database somebody else is standing on —
        // and for the session's own `main` there is nothing to detach at all.
        let mut alias_guard = DetachOnDrop {
            connection: Arc::clone(&self.connection),
            alias: &schema_alias,
            armed: m.existing_schema.is_none(),
        };
        let registration = (|| -> Result<()> {
            let bootstrap_conn = &self.bootstrap_connection;
            // A nestable savepoint, not BEGIN: mount! is liminal-eligible, so
            // this registration may run INSIDE the liminal-program savepoint
            // (where a raw BEGIN cannot start a transaction within a
            // transaction).
            if let Err(error) = bootstrap_conn.execute_batch("SAVEPOINT dql_mount_attach") {
                return Err(Runtime::catalog(
                    "Failed to begin mount transaction",
                    error.to_string(),
                ));
            }
            let transaction = CatalogSavepoint {
                conn: &bootstrap_conn,
                name: "dql_mount_attach",
                active: true,
            };
            let registered = (|| -> Result<()> {
                crate::import::register_connection(
                    &bootstrap_conn,
                    m.conn_resource,
                    m.conn_mechanism,
                    m.conn_identity.as_deref(),
                    1, // sqlite-format data
                    &m.conn_description,
                )
                .map_err(|e| {
                    Runtime::catalog(
                        format!("Failed to register connection: {}", e),
                        e.to_string(),
                    )
                })?;

                let entities = self
                    .introspector
                    .introspect_entities_in_schema(&schema_alias)
                    .map_err(|e| {
                        Runtime::catalog(
                            format!(
                                "Failed to introspect attached database schema '{}': {}",
                                schema_alias, e
                            ),
                            e.to_string(),
                        )
                    })?;

                // source_ns records the physical source namespace uniformly,
                // main included. Whether generated SQL spells it is a separate
                // fact, carried by mount.qualification — encoding that decision
                // as NULL-ness here would conflate "which namespace" with
                // "whether to write it".
                let effective_source_ns = Some(schema_alias.as_str());
                let cartridge_id = {
                    let sql = r#"
                    INSERT INTO cartridge (language, source_type_enum, source_uri, source_ns, connected, connection_id, is_universal)
                    VALUES (?1, ?2, ?3, ?4, 1, ?5, 0)
                "#;
                    bootstrap_conn
                        .execute(
                            sql,
                            rusqlite::params![
                                3, // SQLite language ID
                                crate::bootstrap::SourceType::Db.as_i32(),
                                &m.source_uri,
                                effective_source_ns,
                                2, // user connection (the schema is attached there)
                            ],
                        )
                        .map_err(|e| {
                            Runtime::catalog("Failed to insert cartridge", e.to_string())
                        })?;
                    bootstrap_conn.last_insert_rowid() as i32
                };

                crate::bootstrap::introspect::insert_discovered_entities(
                    &bootstrap_conn,
                    cartridge_id,
                    &entities,
                )
                .map_err(|e| {
                    Runtime::catalog(
                        format!("Failed to insert discovered entities: {}", e),
                        e.to_string(),
                    )
                })?;

                let (namespace_id, created_names) = if let Some(ns_id) = existing_namespace_id {
                    bootstrap_conn
                        .execute(
                            "UPDATE namespace
                         SET kind = 'data', provenance = ?2, source_path = ?3
                         WHERE id = ?1",
                            rusqlite::params![ns_id, m.provenance, &m.source_path],
                        )
                        .map_err(|e| {
                            Runtime::catalog(
                                "Failed to record mount source on reused namespace",
                                e.to_string(),
                            )
                        })?;
                    (ns_id, Vec::new())
                } else {
                    create_mounted_namespace_path(
                        &bootstrap_conn,
                        m.namespace,
                        m.provenance,
                        &m.source_path,
                    )?
                };

                let activated_count = crate::import::activate_entities_from_cartridge(
                    &bootstrap_conn,
                    cartridge_id,
                    namespace_id,
                )
                .map_err(|e| {
                    Runtime::catalog(format!("Failed to activate entities: {}", e), e.to_string())
                })?;
                debug!(
                    "mount_attach_class: activated {} entities in '{}'",
                    activated_count, m.namespace
                );

                // Authoritative mount relation: `main` keeps unqualified
                // resolution policy while the relation retains the physical
                // attachment alias separately.
                Self::record_mount_binding(
                    &bootstrap_conn,
                    &MountBinding::attach(
                        namespace_id as i64,
                        cartridge_id as i64,
                        2,
                        &schema_alias,
                        // Whoever attached it may detach it, and this mount
                        // did so only when it found nothing already open.
                        match m.existing_schema {
                            Some(_) => Attachment::Borrowed,
                            None => Attachment::Owned,
                        },
                        if m.namespace == "main" {
                            "unqualified"
                        } else {
                            "aliased"
                        },
                    ),
                )?;

                // Catalog wrapper: what makes `ns::(*)` resolve for the mount.
                let catalog_id =
                    ensure_catalog_initialized(&self.catalog_cartridge_id, &bootstrap_conn)?;
                let sys_meta_ns_id: i32 = bootstrap_conn
                    .query_row(
                        "SELECT id FROM namespace WHERE fq_name = 'sys::meta'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|e| {
                        Runtime::catalog(
                            "Failed to query sys::meta namespace for catalog wrapper",
                            e.to_string(),
                        )
                    })?;
                register_mounted_catalog_wrappers(
                    &bootstrap_conn,
                    m.namespace,
                    &created_names,
                    sys_meta_ns_id,
                    catalog_id,
                )?;
                Ok(())
            })();
            if let Err(e) = registered {
                drop(transaction); // rolls back the savepoint
                return Err(e);
            }
            // A failed RELEASE rolls back via the savepoint's Drop. The
            // explicit alias inverse runs after this closure, so cleanup
            // failures can update session health.
            transaction.commit("Failed to commit mount transaction")?;
            Ok(())
        })();
        if let Err(error) = registration {
            // The alias is already attached and journaled. Make the inverse
            // explicit even when registration failed before a catalog row was
            // written; a failed inverse is retained by session health instead
            // of disappearing into Drop.
            let cleanup = alias_guard.rollback();
            return Err(self.mount_error_after_alias_rollback(&schema_alias, cleanup, error));
        }
        alias_guard.commit();

        Ok(())
    }

    /// Mount a host-bound static database image (`delightql-bytes://<name>`).
    /// Attach-class via the shared mount spine: the
    /// image is deserialized into a fresh in-memory schema ATTACHed to the
    /// session connection (joinable with `main`), read-only by rule. All
    /// bytes-specific refusals (bad name, unbound name, non-SQLite primary
    /// via the trait default) fire before any attachment.
    fn mount_database_from_static_bytes(
        &mut self,
        binding_name: &str,
        namespace: &str,
    ) -> Result<()> {
        let locator = format!("delightql-bytes://{}", binding_name);

        if !valid_byte_binding_name(binding_name) {
            return Err(DelightQLError::from(Constraint::General {
                message: format!(
                    "mount!() failed: invalid byte-binding name '{}': expected [a-z][a-z0-9._-]*",
                    binding_name
                ),
            }));
        }
        let Some(binding) = self.byte_bindings.get(binding_name).cloned() else {
            // Bound names are an intentionally enumerable, non-secret host
            // surface — the miss teaches, like dql man.
            let mut known: Vec<&str> = self.byte_bindings.keys().map(|s| s.as_str()).collect();
            known.sort_unstable();
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "mount!() failed: no byte binding named '{}' (bound: {})",
                    binding_name,
                    if known.is_empty() {
                        "none".to_string()
                    } else {
                        known.join(", ")
                    }
                ),
                details: "delightql-bytes:// resolves only names the host has bound".to_string(),
            }));
        };

        let expected = locator.clone();
        let same_source = move |existing: &str| existing == expected;
        let attach = move |conn: &dyn DatabaseConnection, alias: &str| -> Result<()> {
            match &binding {
                // Static rodata: referenced in place, zero-copy.
                ByteBinding::Static(b) => conn.attach_static_bytes(alias, b),
                // Runtime-built buffer: copied into SQLite-owned memory.
                ByteBinding::Owned(a) => conn.attach_bytes_copied(alias, a),
            }
        };
        self.mount_attach_class(
            AttachClassMount {
                namespace,
                source_uri: locator.clone(),
                source_path: locator.clone(),
                provenance: "bytes",
                conn_resource: &locator,
                conn_mechanism: "deserialize",
                conn_identity: Some(format!("host-binding:{}", binding_name)),
                conn_description: format!("Mounted embedded database: {}", namespace),
                // A bytes image is deserialized into a FRESH in-memory schema
                // every time; there is no file for the connection to already
                // hold, and two locators are two images.
                existing_schema: None,
            },
            &same_source,
            &attach,
        )
    }

    /// Provision a fresh, valid, empty SQLite database at `db_path` and bind it
    /// as namespace `namespace`. The create-intent counterpart of `mount_database`: where
    /// `mount!` ATTACHES an existing database and rejects a missing/empty/
    /// invalid path, `mount_new!` MATERIALIZES the database first, then binds
    /// it exactly as `mount!` would.
    ///
    /// CLOBBER POLICY (the `table!`/`table_replace!` refuse-over-clobber
    /// posture): refuse when the path already holds content — a real database
    /// OR any other non-empty bytes; only a MISSING or 0-byte path is
    /// materialized. On refusal the existing file is left untouched.
    ///
    /// v1 SCOPE: SQLite files only. A URI scheme (`postgres://`, …) or
    /// a DuckDB target refuses cleanly — extending to other engines is a
    /// future increment.
    ///
    /// MATERIALIZE: `rusqlite::Connection::open(path)` + `PRAGMA user_version =
    /// 0` forces the SQLite header page out (a valid 4096-byte empty db;
    /// a 0-byte file or a bare
    /// read-only open does NOT). Then delegate to `mount_database`, so the
    /// resulting mount — reserved-name refusal, namespace registration,
    /// catalog wrapper — is identical to `mount!` of a valid empty database.
    ///
    /// Pinned by `mount_new_database_tests` (below) and the CLI
    /// `mount_new_roundtrip` integration test (mount_new! then mount!).
    pub fn mount_new_database(&mut self, db_path: &str, namespace: &str) -> Result<()> {
        // Reserved-name refusal is inherited from mount_database; run it up
        // front so we never materialize a file for a target we will refuse
        // anyway. (mount_database re-runs it harmlessly on delegation.)
        validate_user_namespace_target(namespace)?;
        validate_producer_target(namespace, super::Producer::Data)?;

        // v1 SCOPE: SQLite files only. A URI scheme refuses cleanly — the same
        // `://` classification mount_database itself uses to route URIs.
        if db_path.contains("://") {
            let engine = db_path.split("://").next().unwrap_or("that engine");
            return Err(Runtime::catalog(
                format!(
                    "mount_new!() creates a new SQLite database; to create on {}, \
                     use its native tooling then mount!()",
                    engine
                ),
                "Unsupported create target",
            ));
        }

        // Resolve exactly as mount_database will, so the
        // file we materialize is the file it attaches.
        let resolved = self.resolve_path(db_path)?;
        let path = resolved.as_path();

        // CLOBBER POLICY: refuse a path already holding content. Only a MISSING
        // or 0-byte path is ours to create. (A non-empty DuckDB file lands here
        // too — refused as a clobber; attach it with mount!.)
        let prior_state = if path.exists() {
            let len = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if len > 0 {
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "mount_new!() failed: '{}' already exists; use mount!() to attach it",
                        resolved.display()
                    ),
                    details: "Refuse to clobber".to_string(),
                }));
            }
            CreatedFilePriorState::Empty
        } else {
            CreatedFilePriorState::Absent
        };

        // MATERIALIZE a valid empty SQLite database (a header-bearing 4096-byte
        // file). `PRAGMA user_version = 0` forces the header page out — a bare
        // open would leave a 0-byte file that mount!'s attach-only guard
        // rejects.
        {
            let conn = rusqlite::Connection::open(path).map_err(|e| {
                DelightQLError::from(Runtime::General {
                    message: format!(
                        "mount_new!() failed: cannot create database at '{}': {}",
                        resolved.display(),
                        e
                    ),
                    details: e.to_string(),
                })
            })?;
            conn.execute_batch("PRAGMA user_version = 0;")
                .map_err(|e| {
                    DelightQLError::from(Runtime::General {
                        message: format!(
                            "mount_new!() failed: cannot initialize database at '{}': {}",
                            resolved.display(),
                            e
                        ),
                        details: e.to_string(),
                    })
                })?;
        }

        // The file exists independently of the bootstrap catalog. If an
        // enclosing consultation later aborts, catalog rollback/unmount is not
        // enough: restore the exact pre-program filesystem state as well.
        self.journal_created_file(path.to_path_buf(), prior_state);

        // Delegate to the ordinary mount path: the resulting mount is identical
        // to mount!() of a valid empty database.
        self.mount_database(db_path, namespace)
    }

    /// Empty `main` back to its pre-created bootstrap state (the unmount
    /// counterpart of open()'s pre-creation): contents and the mount
    /// cartridge go, the ROW and its wiring (home enlistment, routing)
    /// stay, and the mount facts are cleared so the next mount reuses it.
    /// Returns the physical cleanup identity like destroy_namespace.
    fn empty_main_namespace(bootstrap_conn: &Connection) -> Result<(Option<i64>, Option<String>)> {
        let ns_id: i64 = bootstrap_conn
            .query_row(
                "SELECT id FROM namespace WHERE fq_name = 'main'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| Runtime::catalog("main namespace missing", e.to_string()))?;

        // Physical cleanup identity, read from the authoritative relation
        // BEFORE clearing it.
        let link_identity = Self::mount_binding(&bootstrap_conn, ns_id)?.map(|binding| {
            (
                binding.cartridge_id,
                Some(binding.connection_id),
                binding.detachable_alias(),
            )
        });

        let txn = BootstrapTxn::begin(&bootstrap_conn, "empty_main")?;
        // FK choreography: un-point before the cartridge dies; restore the
        // row's pre-created face.
        Self::clear_mount_binding(&bootstrap_conn, ns_id)?;
        bootstrap_conn
            .execute(
                "UPDATE namespace
                 SET source_path = NULL, provenance = 'bootstrap'
                 WHERE id = ?1",
                [ns_id],
            )
            .map_err(|e| Runtime::catalog("Failed to reset main namespace", e.to_string()))?;
        Self::clear_namespace_contents(&bootstrap_conn, ns_id)?;
        if let Some((cart_id, _, _)) = link_identity {
            entity_rows::retire_load(&bootstrap_conn, cart_id)?;
        }
        txn.commit()?;

        Ok(link_identity
            .map(|(_, conn_id, alias)| (conn_id, alias))
            .unwrap_or((None, None)))
    }

    /// Unmount a data namespace, releasing its database connection.
    ///
    /// Validates the namespace is of kind 'data', is not borrowed by any
    /// grounded namespace, and has no namespace beneath it. If clear, deletes
    /// its bootstrap metadata and performs physical cleanup (DETACH or
    /// connection_map removal).
    pub fn unmount_database(&mut self, namespace: &str) -> Result<()> {
        // SANCTIONED CATALOG WRITER: the store fence admits definition-table
        // writes only while this window is open.
        let _catalog_window = self.bootstrap_guard.catalog_window();
        // A consulted file may undo a mount it created itself, but may not
        // rearrange a mount owned by the caller's pre-program session. The
        // savepoint makes the catalog mutation reversible; this remains a
        // language/session policy rather than a rollback limitation.
        self.refuse_preexisting_namespace_mutation_in_program(
            namespace,
            "unmounting",
            |message| crate::diagnostic::Directive::UnmountUncompensable { message }.into(),
        )?;
        let bootstrap_conn = &self.bootstrap_connection;

        // 1. The namespace and every namespace under it: the scope the borrow
        //    and child judgments read.
        let tree = crate::namespace::Subtree::of(&bootstrap_conn, namespace)?.ok_or_else(|| {
            DelightQLError::from(Runtime::General {
                message: format!("Namespace '{}' not found", namespace),
                details: "Namespace not found".to_string(),
            })
        })?;
        admit_kind(Verb::Unmount, namespace, tree.root().kind())?;

        // 2. Borrow check: a grounding rooted outside the subtree that
        //    borrows a namespace in it refuses it (the borrower named is the derived
        //    world's ROOT).
        if let Some(borrow) = outside_borrow(&bootstrap_conn, &tree, BorrowedAs::Data)? {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "Cannot unmount '{}' — {} is borrowed by grounded namespace '{}'. \
                     Unconsult the grounded namespace first.",
                    namespace, borrow.member, borrow.borrower
                ),
                details: "Namespace borrowed".to_string(),
            }));
        }
        // 3. One namespace: refuse while anything stands beneath it.
        refuse_while_children_remain("unmount", namespace, &tree)?;
        refuse_while_dependents_remain(&bootstrap_conn, "unmount", namespace)?;

        // 4–6 run under ONE transaction window: the
        // catalog tree AND the physical DETACH commit or fail
        // together. A failed DETACH rolls the catalog back, so the mount
        // identity is retained and the operation reports failure — never
        // "unmounted" in the catalog with the database still attached.
        // (In-memory map removals are collected and applied only after
        // COMMIT, so memory follows the catalog.)
        let unmount_txn = BootstrapTxn::begin(&bootstrap_conn, "unmount_window")?;

        let mut schemas_to_detach: Vec<String> = Vec::new();
        let mut connections_to_remove: Vec<i64> = Vec::new();

        // `main` is a bootstrap FIXTURE:
        // unmount EMPTIES it back to its pre-created state instead of
        // destroying the row — destroying loses the wiring open() gave it
        // (home enlistment, unqualified-read routing), which a later
        // remount cannot recreate. The
        // next mount then takes the ordinary reuse-empty branch.
        let (connection_id, source_ns) = if namespace == "main" {
            Self::empty_main_namespace(&bootstrap_conn)?
        } else {
            Self::destroy_namespace(&bootstrap_conn, tree.root())?
        };
        if let Some(conn_id) = connection_id {
            if conn_id > 2 {
                connections_to_remove.push(conn_id);
            }
        }
        if let Some(schema) = source_ns {
            schemas_to_detach.push(schema);
        }

        // Refcount, and the handover that makes it complete. One file may be
        // bound by more than one namespace — mounting it a second time reuses
        // the schema rather than opening the file twice — so unmounting one
        // binding must not pull the database out from under the others.
        //
        // Every alias reaching here was OWNED by the binding this tree
        // destroyed; a borrowed one contributed none. If a binding survives
        // naming it, that binding inherits the ownership the destroyed one
        // held and the schema stays attached: someone must still be able to
        // close it, and without the handover the last one out would find
        // only borrowed rows and leak the attachment for the session.
        let mut retained = Vec::with_capacity(schemas_to_detach.len());
        for schema in schemas_to_detach {
            let heir: Option<i64> = bootstrap_conn
                .query_row(
                    "SELECT namespace_id FROM mount WHERE attach_alias = ?1 LIMIT 1",
                    [&schema],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    Runtime::catalog("Failed to check surviving mount bindings", e.to_string())
                })?;
            match heir {
                Some(namespace_id) => {
                    bootstrap_conn
                        .execute(
                            "UPDATE mount SET attachment = 'owned' WHERE namespace_id = ?1",
                            [namespace_id],
                        )
                        .map_err(|e| {
                            Runtime::catalog(
                                "Failed to hand the attachment to a surviving binding",
                                e.to_string(),
                            )
                        })?;
                }
                None => retained.push(schema),
            }
        }
        let schemas_to_detach = retained;

        // Physical DETACH, inside the window: any failure returns Err and
        // the guard rolls the catalog tree back. (`unmount_txn` is
        // on the BOOTSTRAP connection; the DETACH runs on the USER
        // connection, so the two cannot deadlock.)
        if !schemas_to_detach.is_empty() {
            let user_conn = self.connection.lock().map_err(|e| {
                Runtime::poisoned(
                    "Failed to acquire user connection lock for unmount detach",
                    format!("Connection was poisoned: {}", e),
                )
            })?;
            for schema in &schemas_to_detach {
                if let Err(e) = user_conn.execute(&format!("DETACH DATABASE '{}'", schema), &[]) {
                    return Err(Runtime::catalog(
                        format!(
                            "unmount!() failed: could not DETACH '{}' — the mount is \
                             retained (catalog rolled back): {}",
                            schema, e
                        ),
                        e.to_string(),
                    )); // unmount_txn rolls back on unwind
                }
            }
        }

        // A mount_tree! creates several binding rows over one connection.
        // Do not retire a live routing resource while a sibling binding still
        // references it; the relation is now the refcount authority.
        connections_to_remove.sort_unstable();
        connections_to_remove.dedup();
        let connections_to_remove: Vec<i64> = connections_to_remove
            .into_iter()
            .filter(|connection_id| {
                !bootstrap_conn
                    .query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM mount m
                             JOIN cartridge c ON c.id = m.cartridge_id
                             WHERE c.connection_id = ?1
                         )",
                        [connection_id],
                        |row| row.get::<_, bool>(0),
                    )
                    .unwrap_or(true)
            })
            .collect();
        for connection_id in &connections_to_remove {
            retire_session_pool(&bootstrap_conn, *connection_id)?;
        }

        unmount_txn.commit()?;

        // Memory follows the committed catalog.
        for conn_id in connections_to_remove {
            self.connection_map.remove(&conn_id);
            self.introspector_map.remove(&conn_id);
        }

        debug!("unmount_database: Unmounted namespace '{}'", namespace);
        Ok(())
    }

    /// Refresh a data namespace by re-introspecting its source database.
    ///
    /// Clears all entity metadata and re-discovers entities from the same
    /// database source. Preserves namespace identity, enlistments, aliases,
    /// and groundings. Validates grounding contracts after refresh.
    pub fn refresh_namespace(&mut self, namespace: &str) -> Result<usize> {
        // SANCTIONED CATALOG WRITER: the store fence admits definition-table
        // writes only while this window is open.
        let _catalog_window = self.bootstrap_guard.catalog_window();
        let bootstrap_conn = &self.bootstrap_connection;

        // 1. Validate namespace exists and is 'data' kind
        let (ns_id, kind): (i64, Option<String>) = bootstrap_conn
            .query_row(
                "SELECT id, kind FROM namespace WHERE fq_name = ?1",
                [namespace],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|_| {
                DelightQLError::from(Runtime::General {
                    message: format!("Namespace '{}' not found", namespace),
                    details: "Namespace not found".to_string(),
                })
            })?;
        admit_kind(
            Verb::Refresh,
            namespace,
            crate::namespace::NamespaceKind::decode(namespace, kind.as_deref())?,
        )?;

        // 2. Retrieve cartridge metadata for re-introspection
        // The mount's cartridge is the STORED link — authoritative even for a
        // valid-but-EMPTY image (a file image re-introspects to zero
        // entities; a bytes image reaches the immutable refusal below).
        // Identity is read from the stored link, never inferred from entity
        // joins or source matching.
        let cartridge_meta: Option<(
            i64,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            Option<String>,
            Option<String>,
        )> = bootstrap_conn
            .query_row(
                "SELECT m.cartridge_id, c.connection_id, c.source_ns, c.source_uri,
                            m.attach_alias, m.class, m.engine_schema, m.attachment
                     FROM mount m
                     JOIN cartridge c ON c.id = m.cartridge_id
                     WHERE m.namespace_id = ?1",
                [ns_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| {
                Runtime::catalog("Failed to read mount binding for refresh", e.to_string())
            })?;

        let (
            old_cartridge_id,
            connection_id,
            source_ns,
            source_uri,
            attach_alias,
            mount_class,
            engine_schema,
            mount_attachment,
        ) = match &cartridge_meta {
            Some((cart_id, conn_id, src_ns, src_uri, alias, class, engine_schema, attachment)) => (
                *cart_id,
                conn_id.unwrap_or(2),
                src_ns.clone(),
                src_uri.clone().unwrap_or_default(),
                alias.clone(),
                class.clone(),
                engine_schema.clone(),
                match attachment.as_deref() {
                    Some("borrowed") => Attachment::Borrowed,
                    _ => Attachment::Owned,
                },
            ),
            None => {
                return Err(DelightQLError::from(Runtime::General {
                    message: format!(
                        "Namespace '{}' has no cartridge — cannot refresh",
                        namespace
                    ),
                    details: "No cartridge found".to_string(),
                }));
            }
        };

        // delightql-bytes:// mounts refuse refresh: an immutable embedded
        // image cannot have changed, so a refresh has
        // nothing to observe. unmount!/mount! if a re-mount is really wanted.
        if source_uri.starts_with("delightql-bytes://") {
            return Err(DelightQLError::from(Runtime::General {
                message: format!(
                    "Cannot refresh '{}': it is mounted from an immutable embedded image ({}). \
                     Use unmount!() and mount!() to re-mount.",
                    namespace, source_uri
                ),
                details: "Embedded images are immutable".to_string(),
            }));
        }

        // 3. Begin a nestable transaction: refresh! is liminal-eligible and
        // may therefore run under the program-level savepoint.
        let transaction = CatalogSavepoint::begin(
            &bootstrap_conn,
            "dql_refresh_namespace",
            "Failed to begin refresh transaction",
        )?;

        // 4. Clear contents — FK choreography first: un-point the link BEFORE
        // the old cartridge row is deleted, inside this transaction, so a
        // rollback restores link and cartridge TOGETHER. Then clear the
        // entity-discovered cartridges plus the authoritative one from the
        // link (an ENTITYLESS cartridge is invisible to the entity scan;
        // the explicit clear is a no-op when the scan
        // already removed it).
        let clear_result = Self::clear_mount_binding(&bootstrap_conn, ns_id)
            .and_then(|_| Self::clear_namespace_contents(&bootstrap_conn, ns_id))
            .and_then(|_| entity_rows::retire_load(&bootstrap_conn, old_cartridge_id));
        if let Err(e) = clear_result {
            return Err(e);
        }

        // 5. Re-introspect
        let entities =
            if connection_id == PRIMARY_CONNECTION_ID {
                // ATTACH path: the PHYSICAL alias comes from the mount binding.
                // Substituting the namespace NAME would introspect SQLite's hub
                // instead of the attached database.
                // The read is LOUD: for an attach-class
                // mount the alias is REQUIRED identity — a catalog error or a
                // NULL is an internal consistency failure, never a silent
                // fallback.
                let Some(alias) = attach_alias.as_deref() else {
                    return Err(DelightQLError::from(Runtime::General {
                        message: format!(
                            "Cannot refresh '{}': it has a mount cartridge but no recorded \
                         attachment alias — internal catalog inconsistency",
                            namespace
                        ),
                        details: "Missing attach_alias for attach-class mount".to_string(),
                    }));
                };
                match self.introspector.introspect_entities_in_schema(alias) {
                    Ok(e) => e,
                    Err(e) => {
                        return Err(Runtime::catalog(
                            format!("Failed to re-introspect schema '{}': {}", alias, e),
                            e.to_string(),
                        ));
                    }
                }
            } else {
                // Factory path: use connection_factory
                match &self.connection_factory {
                    Some(factory) => {
                        let components = factory.create(&source_uri)?;
                        match components.introspector.introspect_entities() {
                            Ok(e) => e,
                            Err(e) => {
                                return Err(Runtime::catalog(
                                    format!("Failed to re-introspect '{}': {}", source_uri, e),
                                    e.to_string(),
                                ));
                            }
                        }
                    }
                    None => {
                        return Err(DelightQLError::from(Runtime::General {
    message: "Cannot refresh factory-mounted namespace without connection factory".to_string(),
    details: "No connection factory".to_string(),
}));
                    }
                }
            };

        // 6. Re-register: new cartridge + entities
        let cartridge_id = {
            let language = if connection_id == PRIMARY_CONNECTION_ID {
                3
            } else {
                // Determine from source_uri
                if source_uri.starts_with("postgres://") || source_uri.starts_with("postgresql://")
                {
                    3
                } else {
                    3
                }
            };
            bootstrap_conn.execute(
                "INSERT INTO cartridge (language, source_type_enum, source_uri, source_ns, connected, connection_id, is_universal)
                 VALUES (?1, ?2, ?3, ?4, 1, ?5, 0)",
                rusqlite::params![
                    language,
                    crate::bootstrap::SourceType::Db.as_i32(),
                    &source_uri,
                    source_ns.as_deref(),
                    connection_id,
                ],
            ).map_err(|e| {
                Runtime::catalog("Failed to create refresh cartridge", e.to_string())
            })?;
            bootstrap_conn.last_insert_rowid() as i32
        };

        let replacement = if mount_class == "attach" {
            MountBinding::attach(
                ns_id,
                cartridge_id as i64,
                connection_id,
                attach_alias.clone().ok_or_else(|| {
                    DelightQLError::from(Runtime::General {
                        message: "Cannot refresh attach mount without an attachment alias"
                            .to_string(),
                        details: "Missing mount alias".to_string(),
                    })
                })?,
                // Refresh re-reads a schema that is already open; it opens
                // nothing, so it cannot turn a borrowed handle into an owned
                // one. The fact travels from the row being replaced.
                mount_attachment,
                if namespace == "main" {
                    "unqualified"
                } else {
                    "aliased"
                },
            )
        } else {
            MountBinding::external(ns_id, cartridge_id as i64, connection_id, engine_schema)
        };
        // The refresh savepoint rolls back on drop. A plain ROLLBACK here
        // would end the enclosing program's savepoint as well.
        Self::record_mount_binding(&bootstrap_conn, &replacement)?;

        let entity_count = entities.len();
        if let Err(e) = crate::bootstrap::introspect::insert_discovered_entities(
            &bootstrap_conn,
            cartridge_id,
            &entities,
        ) {
            return Err(Runtime::catalog(
                format!("Failed to insert discovered entities: {}", e),
                e.to_string(),
            ));
        }

        if let Err(e) = crate::import::activate_entities_from_cartridge(
            &bootstrap_conn,
            cartridge_id,
            ns_id as i32,
        ) {
            return Err(Runtime::catalog(
                format!("Failed to activate entities: {}", e),
                e.to_string(),
            ));
        }

        // 7. The refreshed data world must still answer every derived
        // world's data holes: re-admit each world bound to it, whole, by
        // the same admission that published it.
        for root_id in crate::defuse::grounded_world::roots_bound_to(&bootstrap_conn, ns_id)? {
            crate::defuse::grounded_world::DerivedWorld::current(&bootstrap_conn, root_id)?
                .admit(&bootstrap_conn)
                .map_err(|e| {
                    Runtime::catalog(
                        format!("Grounding contract violation: data '{namespace}'. {e}"),
                        "Grounding contract violated",
                    )
                })?;
        }

        // 8. Commit
        transaction.commit("Failed to commit refresh transaction")?;

        debug!(
            "refresh_namespace: Refreshed namespace '{}' with {} entities",
            namespace, entity_count
        );

        Ok(entity_count)
    }
}

#[cfg(test)]
mod schema_mount_recording_tests {
    //! The mounted
    //! engine schema is a RECORDED per-mount fact. Mount qualification is read
    //! from `mount`; cartridge.source_ns remains source metadata and is never
    //! a second policy authority. A mount given a specific schema records THAT
    //! schema (and introspects it); a bare mount records unqualified policy and
    //! the creation target resolves the engine default downstream.
    use crate::creation_target::DurablePlacement;
    use crate::system::{LiveSession, ReadySystem};
    use delightql_types::factory::ConnectionComponents;
    use delightql_types::introspect::{
        DatabaseIntrospector, DiscoveredAttribute, DiscoveredEntity,
    };
    use delightql_types::test_utils::{MockDatabaseConnection, MockSchemaProvider};
    use delightql_types::Result;
    use std::sync::{Arc, Mutex};

    /// Whether an entity named `name` is activated in the namespace `fq` —
    /// the catalog fact, read by identity.
    fn activated_in(system: &ReadySystem, fq: &str, name: &str) -> bool {
        let guard = system.bootstrap_connection();
        guard
            .query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM activated_entity ae
                     JOIN entity e ON e.id = ae.entity_id
                     JOIN namespace n ON n.id = ae.namespace_id
                     WHERE n.fq_name = ?1 AND e.name = ?2 COLLATE NOCASE)",
                rusqlite::params![fq, name],
                |row| row.get::<_, bool>(0),
            )
            .expect("activation probe")
    }

    /// Discovers ONE entity named after the schema it was built for — the
    /// mock analog of `FatboyIntrospector` introspecting its own bound
    /// schema. Proves the schema flows to INTROSPECTION, not merely to the
    /// recorded fact.
    struct SchemaEchoIntrospector {
        schema: Option<String>,
    }
    impl DatabaseIntrospector for SchemaEchoIntrospector {
        fn introspect_entities(&self) -> Result<Vec<DiscoveredEntity>> {
            let s = self.schema.as_deref().unwrap_or("public");
            Ok(vec![DiscoveredEntity {
                name: format!("in_{s}").into(),
                entity_type_id: 10,
                attributes: vec![DiscoveredAttribute {
                    name: "id".into(),
                    data_type: "INTEGER".to_string(),
                    position: 0,
                    is_nullable: true,
                }],
            }])
        }
        fn introspect_entities_in_schema(&self, _schema: &str) -> Result<Vec<DiscoveredEntity>> {
            Ok(vec![])
        }
    }

    fn fresh_system() -> ReadySystem {
        let conn = Arc::new(Mutex::new(MockDatabaseConnection::new()));
        ReadySystem::new(
            conn,
            Box::new(SchemaEchoIntrospector { schema: None }),
            "sqlite",
        )
        .expect("fresh in-memory system should build")
    }

    /// A postgres-typed mock mount whose `ConnectionComponents.mounted_schema`
    /// and introspector schema AGREE (the wiring `create_fatboy_system_components`
    /// builds).
    fn pg_components(mounted_schema: Option<&str>) -> ConnectionComponents {
        ConnectionComponents {
            connection: Arc::new(Mutex::new(MockDatabaseConnection::new())),
            schema: Box::new(MockSchemaProvider::new()),
            introspector: Box::new(SchemaEchoIntrospector {
                schema: mounted_schema.map(str::to_string),
            }),
            db_type: "postgresql".to_string(),
            mechanism: "fatboy".to_string(),
            identity: None,
            mounted_schema: mounted_schema.map(str::to_string),
        }
    }

    fn shared_pg_components(
        mounted_schema: &str,
        identity: &str,
        connection: Arc<Mutex<dyn delightql_types::DatabaseConnection>>,
    ) -> ConnectionComponents {
        ConnectionComponents {
            connection,
            schema: Box::new(MockSchemaProvider::new()),
            introspector: Box::new(SchemaEchoIntrospector {
                schema: Some(mounted_schema.to_string()),
            }),
            db_type: "postgresql".to_string(),
            mechanism: "fatboy".to_string(),
            identity: Some(identity.to_string()),
            mounted_schema: Some(mounted_schema.to_string()),
        }
    }

    /// The durable placement a creation target reads for a namespace.
    fn durable_placement(system: &ReadySystem, fq: &str) -> DurablePlacement {
        let conn = &system.bootstrap_connection;
        crate::creation_target::DataTarget::read(
            &*conn,
            crate::definition_catalog::NamespaceKey::Fq(fq),
            "a placement probe",
        )
        .expect("a data-backed namespace")
        .durable()
        .clone()
    }

    /// A mount given a SPECIFIC schema records it on `mount`; the creation
    /// target reads that recorded fact VERBATIM (type 3 would have DERIVED
    /// `public`); and the mount introspected THAT schema's entity. A
    /// connection-type derivation alone would ignore the recorded schema and
    /// answer `public` here regardless.
    #[test]
    fn mount_records_the_engine_schema_and_the_target_reads_it() {
        let mut system = fresh_system();
        let (_conn_id, count) = system
            .register_external_connection(pg_components(Some("reporting")), "rep", "mock://rep", LiveSession::Opened)
            .expect("register the reporting-schema mount");
        assert_eq!(count, 1, "the schema's one entity is introspected");
        assert_eq!(
            durable_placement(&system, "rep"),
            DurablePlacement::Schema("reporting".to_string()),
            "the target reads the RECORDED schema, not the connection-type default"
        );
        // Introspection followed the schema: the discovered entity is named
        // for 'reporting' and is registered in the namespace.
        assert!(
            activated_in(&system, "rep", "in_reporting"),
            "the mount introspected the 'reporting' schema's entity"
        );
    }

    /// A BARE postgres mount records unqualified policy; its durable
    /// placement is the engine default spelled out, since an unspelled
    /// schema would resolve through search_path.
    #[test]
    fn bare_postgres_mount_places_durable_objects_in_public() {
        let mut system = fresh_system();
        system
            .register_external_connection(pg_components(None), "plain", "mock://plain", LiveSession::Opened)
            .expect("register the bare mount");
        assert_eq!(
            durable_placement(&system, "plain"),
            DurablePlacement::Schema("public".to_string()),
        );
        // The default introspection discovered the default schema's entity.
        assert!(activated_in(&system, "plain", "in_public"));
    }

    /// Qualified mounts create catalog topology, rather than storing the full
    /// path in a flat leaf row. This is shared by URI mounts and SQLite ATTACH
    /// mounts, so the cheap mock path pins the engine-level invariant while the
    /// corpus exercises the real file mount.
    #[test]
    fn qualified_mount_materializes_and_protects_its_container_parent() {
        let mut system = fresh_system();
        system
            .register_external_connection(
                pg_components(Some("reporting")),
                "client::reporting",
                "mock://nested-reporting",
                LiveSession::Opened,
            )
            .expect("register a qualified external mount");

        let conn = system.bootstrap_connection();
        let root_id: i32 = conn
            .query_row("SELECT id FROM namespace WHERE fq_name = '_'", [], |row| {
                row.get(0)
            })
            .unwrap();
        let (parent_id, parent_name, parent_pid, parent_kind): (i32, String, Option<i32>, String) =
            conn.query_row(
                "SELECT id, name, pid, kind FROM namespace WHERE fq_name = 'client'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        let (leaf_name, leaf_pid, leaf_kind): (String, Option<i32>, String) = conn
            .query_row(
                "SELECT name, pid, kind FROM namespace WHERE fq_name = 'client::reporting'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();

        assert_eq!(parent_name, "client");
        assert_eq!(parent_pid, Some(root_id));
        assert_eq!(parent_kind, "container");
        assert_eq!(leaf_name, "reporting", "leaf name is one path segment");
        assert_eq!(leaf_pid, Some(parent_id));
        assert_eq!(leaf_kind, "data");

        let wrapper_count: i64 = conn
            .query_row(
                "SELECT COUNT(*)
                 FROM entity e
                 JOIN cartridge c ON c.id = e.cartridge_id
                 WHERE c.source_uri = 'catalog://sys::meta'
                   AND e.name IN ('client::', 'client::reporting::')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(wrapper_count, 2, "parent and leaf each have one wrapper");

        let err = system
            .unconsult_namespace("client")
            .expect_err("a structural mount parent is not a consulted library");
        assert!(err.to_string().contains("structural container"));
    }

    #[test]
    fn shared_connection_survives_until_the_last_tree_binding_is_unmounted() {
        let mut system = fresh_system();
        let shared: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (connection_id, _) = system
            .register_external_connection(
                shared_pg_components("a", "pg-system-id:tree", Arc::clone(&shared)),
                "tree::a",
                "mock://tree",
                LiveSession::Opened,
            )
            .expect("mount first schema");
        let (same_connection_id, _) = system
            .register_external_connection(
                shared_pg_components("b", "pg-system-id:tree", Arc::clone(&shared)),
                "tree::b",
                "mock://tree",
                LiveSession::SharedWith(connection_id),
            )
            .expect("mount second schema");
        assert_eq!(connection_id, same_connection_id);

        system
            .unmount_database("tree::a")
            .expect("unmount first leaf");
        assert!(
            system.get_connection(connection_id).is_ok(),
            "a sibling mount row still owns the shared live connection"
        );

        system
            .unmount_database("tree::b")
            .expect("unmount final leaf");
        assert!(
            system.get_connection(connection_id).is_err(),
            "the last mount row releases the shared live connection"
        );
    }

    struct FailingIntrospector;
    impl DatabaseIntrospector for FailingIntrospector {
        fn introspect_entities(&self) -> Result<Vec<DiscoveredEntity>> {
            Err(crate::diagnostic::DelightQLError::from(
                crate::diagnostic::Runtime::General {
                    message: "induced external introspection failure".to_string(),
                    details: "schema_mount_recording_tests".to_string(),
                },
            ))
        }

        fn introspect_entities_in_schema(&self, _schema: &str) -> Result<Vec<DiscoveredEntity>> {
            Ok(vec![])
        }
    }

    #[test]
    fn failed_external_mount_rolls_back_connection_namespace_and_binding() {
        let mut system = fresh_system();
        let components = ConnectionComponents {
            connection: Arc::new(Mutex::new(MockDatabaseConnection::new())),
            schema: Box::new(MockSchemaProvider::new()),
            introspector: Box::new(FailingIntrospector),
            db_type: "postgresql".to_string(),
            mechanism: "fatboy".to_string(),
            identity: Some("pg-system-id:failing".to_string()),
            mounted_schema: Some("public".to_string()),
        };

        system
            .register_external_connection(components, "failed", "mock://failed", LiveSession::Opened)
            .expect_err("the injected introspection failure must abort the mount");

        let conn = &system.bootstrap_connection;
        let leftovers: i64 = conn
            .query_row(
                "SELECT
                    (SELECT count(*) FROM namespace WHERE fq_name = 'failed') +
                    (SELECT count(*) FROM connection WHERE resource_uri = 'mock://failed') +
                    (SELECT count(*) FROM cartridge WHERE source_uri = 'mock://failed') +
                    (SELECT count(*) FROM mount m JOIN namespace n ON n.id = m.namespace_id
                     WHERE n.fq_name = 'failed')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            leftovers, 0,
            "external mount failure must leave no catalog fragment"
        );
        assert_eq!(
            system.connection_map.len(),
            1,
            "a failed registration routes nothing: the primary alone"
        );
    }

    /// Whether two handles are one live session (one allocation).
    fn same_session(
        a: &Arc<Mutex<dyn delightql_types::DatabaseConnection>>,
        b: &Arc<Mutex<dyn delightql_types::DatabaseConnection>>,
    ) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
    }

    /// Two sessions reaching one resource are two connections: the second
    /// gets its own id, and the first keeps the session it opened — the
    /// temporary objects and transaction published under its namespaces
    /// are not swapped away by a later mount.
    #[test]
    fn a_second_session_to_the_same_resource_is_its_own_connection() {
        let mut system = fresh_system();
        let first_session: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let second_session: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (first, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:9/db:one", Arc::clone(&first_session)),
                "one",
                "mock://one",
                LiveSession::Opened,
            )
            .expect("mount the first session");
        let (second, _) = system
            .register_external_connection(
                shared_pg_components("s2", "pg-system-id:9/db:one", Arc::clone(&second_session)),
                "one_again",
                "mock://one#s2",
                LiveSession::Opened,
            )
            .expect("mount a second session to the same database");
        assert_ne!(first, second, "a second live session folded into the first's connection id");
        assert!(
            same_session(&system.get_connection(first).unwrap(), &first_session),
            "the first connection id was repointed at the second session"
        );
        assert!(
            same_session(&system.get_connection(second).unwrap(), &second_session),
            "the second connection id routes to the session it opened"
        );
        let rows: i64 = {
            let conn = &system.bootstrap_connection;
            conn.query_row(
                "SELECT count(*) FROM connection WHERE identity = 'pg-system-id:9/db:one'",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(rows, 2, "each live session has a connection row recording the resource");
    }

    /// Another schema of a session already routed binds to that session's
    /// id and leaves the route as its opener set it, even though the
    /// factory hands each schema its own handle of the one child.
    #[test]
    fn a_shared_schema_binding_keeps_the_openers_route() {
        let mut system = fresh_system();
        let opener: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let another_handle: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (id, _) = system
            .register_external_connection(
                shared_pg_components("a", "pg-system-id:tree", Arc::clone(&opener)),
                "tree::a",
                "mock://tree",
                LiveSession::Opened,
            )
            .expect("open the session");
        let (same, _) = system
            .register_external_connection(
                shared_pg_components("b", "pg-system-id:tree", another_handle),
                "tree::b",
                "mock://tree",
                LiveSession::SharedWith(id),
            )
            .expect("bind another schema");
        assert_eq!(id, same);
        assert!(
            same_session(&system.get_connection(id).unwrap(), &opener),
            "a shared binding replaced the opener's session handle"
        );
        assert!(activated_in(&system, "tree::b", "in_b"));
    }

    /// A shared binding names a connection this host does not route to:
    /// refused before any catalog write.
    #[test]
    fn a_shared_binding_to_an_unrouted_connection_refuses() {
        let mut system = fresh_system();
        let error = system
            .register_external_connection(
                pg_components(Some("b")),
                "tree::b",
                "mock://tree",
                LiveSession::SharedWith(999),
            )
            .expect_err("no session is routed under 999");
        assert!(error.to_string().contains("does not route to"), "{error}");
        let conn = &system.bootstrap_connection;
        let leftovers: i64 = conn
            .query_row(
                "SELECT (SELECT count(*) FROM namespace WHERE fq_name LIKE 'tree%')
                      + (SELECT count(*) FROM cartridge WHERE source_uri = 'mock://tree')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(leftovers, 0);
    }

    /// Mounting a namespace again from the same resource is idempotent and
    /// keeps the session the namespace already stands on; the handle the
    /// re-mount opened is discarded, never routed in its place.
    #[test]
    fn a_same_namespace_remount_keeps_the_live_session() {
        let mut system = fresh_system();
        let original: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (id, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:9/db:one", Arc::clone(&original)),
                "one",
                "mock://one",
                LiveSession::Opened,
            )
            .expect("mount");
        let (again, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:9/db:one", Arc::new(Mutex::new(MockDatabaseConnection::new()))),
                "one",
                "mock://one",
                LiveSession::Opened,
            )
            .expect("re-mount the same namespace from the same resource");
        assert_eq!(id, again);
        assert!(same_session(&system.get_connection(id).unwrap(), &original));
    }

    /// Two live sessions reach one resource; a namespace mounted again
    /// answers with the session ITS mount reaches, by the same spelling and
    /// by another spelling of the same identity — never the other session.
    #[test]
    fn a_remount_recovers_the_namespaces_own_session_not_anothers() {
        let mut system = fresh_system();
        let first_session: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let second_session: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (first, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:9/db:one", Arc::clone(&first_session)),
                "a",
                "mock://db",
                LiveSession::Opened,
            )
            .expect("mount a");
        let (second, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:9/db:one", Arc::clone(&second_session)),
                "b",
                "mock://db",
                LiveSession::Opened,
            )
            .expect("mount b, a second session to the same resource");
        assert_ne!(first, second);
        // The resource's rows: the second session's row is the later one,
        // which a resource-keyed recovery would or would not find first;
        // the namespace's own binding is the only right answer.
        for (namespace, expected, uri) in [
            ("a", first, "mock://db"),
            ("b", second, "mock://db"),
            ("a", first, "mock://db-alt-spelling"),
            ("b", second, "mock://db-alt-spelling"),
        ] {
            let (again, _) = system
                .register_external_connection(
                    shared_pg_components("public", "pg-system-id:9/db:one", Arc::new(Mutex::new(MockDatabaseConnection::new()))),
                    namespace,
                    uri,
                    LiveSession::Opened,
                )
                .expect("re-mount");
            assert_eq!(again, expected, "'{namespace}' re-mounted from '{uri}' answered another session's connection");
        }
        assert!(same_session(&system.get_connection(first).unwrap(), &first_session));
        assert!(same_session(&system.get_connection(second).unwrap(), &second_session));
    }

    /// The per-schema components a tree factory hands over: one identity,
    /// each schema its own handle of the one child.
    fn tree_components(schemas: &[&str], identity: &str) -> Vec<(String, ConnectionComponents)> {
        let child: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        schemas
            .iter()
            .map(|schema| (schema.to_string(), shared_pg_components(schema, identity, Arc::clone(&child))))
            .collect()
    }

    /// Every member of a tree lands on one fresh session.
    #[test]
    fn a_tree_binds_every_schema_to_one_fresh_session() {
        let mut system = fresh_system();
        let created = system
            .bind_tree(tree_components(&["aaa", "zzz"], "pg-system-id:tree"), "tree", "mock://tree")
            .expect("bind the tree");
        assert_eq!(created, vec!["tree::aaa".to_string(), "tree::zzz".to_string()]);
        let conn = &system.bootstrap_connection;
        let a = crate::system::DelightQLSystem::bound_namespace(&conn, "tree::aaa").unwrap().unwrap();
        let z = crate::system::DelightQLSystem::bound_namespace(&conn, "tree::zzz").unwrap().unwrap();
        assert_eq!(a.connection_id, z.connection_id, "a tree is one session");
        assert!(activated_in(&system, "tree::zzz", "in_zzz"));
    }

    /// A tree mounted again from its resource is already mounted: the
    /// bindings stand on the session that opened them and the fresh child
    /// is discarded.
    #[test]
    fn a_fully_mounted_tree_remounts_idempotently() {
        let mut system = fresh_system();
        system
            .bind_tree(tree_components(&["aaa", "zzz"], "pg-system-id:tree"), "tree", "mock://tree")
            .expect("bind the tree");
        let opener = {
            let conn = &system.bootstrap_connection;
            crate::system::DelightQLSystem::bound_namespace(&conn, "tree::aaa").unwrap().unwrap().connection_id
        };
        let live_before = system.get_connection(opener).unwrap();
        let again = system
            .bind_tree(tree_components(&["aaa", "zzz"], "pg-system-id:tree"), "tree", "mock://tree-alt-spelling")
            .expect("the same tree again, by another spelling of its identity");
        assert_eq!(again, vec!["tree::aaa".to_string(), "tree::zzz".to_string()]);
        let conn = &system.bootstrap_connection;
        for member in ["tree::aaa", "tree::zzz"] {
            let bound = crate::system::DelightQLSystem::bound_namespace(&conn, member).unwrap().unwrap();
            assert_eq!(bound.connection_id, opener, "{member} moved to another session");
        }
        assert!(same_session(&system.get_connection(opener).unwrap(), &live_before));
        assert_eq!(system.connection_map.len(), 2, "the primary and the one tree session; no second child routed");
    }

    /// A tree one of whose members is already mounted — on a session the
    /// factory's fresh child is not — refuses before binding anything, even
    /// when another session already reaches the same resource.
    #[test]
    fn a_partly_mounted_tree_refuses_before_binding() {
        let mut system = fresh_system();
        let other: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (other_id, _) = system
            .register_external_connection(
                shared_pg_components("public", "pg-system-id:tree", Arc::clone(&other)),
                "other",
                "mock://tree",
                LiveSession::Opened,
            )
            .expect("the whole database mounted as `other`");
        let member: Arc<Mutex<dyn delightql_types::DatabaseConnection>> =
            Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let (member_id, _) = system
            .register_external_connection(
                shared_pg_components("aaa", "pg-system-id:tree", Arc::clone(&member)),
                "tree::aaa",
                "mock://tree#aaa",
                LiveSession::Opened,
            )
            .expect("one schema mounted as a tree member");
        assert_ne!(other_id, member_id);
        let error = system
            .bind_tree(tree_components(&["aaa", "zzz"], "pg-system-id:tree"), "tree", "mock://tree")
            .expect_err("a partly mounted tree");
        let message = error.to_string();
        assert!(message.contains("tree::aaa") && message.contains("already"), "{message}");
        let conn = &system.bootstrap_connection;
        assert!(
            crate::system::DelightQLSystem::bound_namespace(&conn, "tree::zzz").unwrap().is_none(),
            "the refusal published a binding"
        );
        let aaa = crate::system::DelightQLSystem::bound_namespace(&conn, "tree::aaa").unwrap().unwrap();
        assert_eq!(aaa.connection_id, member_id, "the existing member left its session");
        assert_eq!(system.connection_map.len(), 3, "the primary, `other`, and the member: no third child routed");
        assert!(same_session(&system.get_connection(other_id).unwrap(), &other));
        assert!(same_session(&system.get_connection(member_id).unwrap(), &member));
    }

    /// The dialect of a selected connection fails closed: a session this
    /// host routes to answers from its catalog row; a missing id, a row
    /// without a route, and a transport the catalog does not declare are
    /// errors, never SQLite and never the primary's dialect.
    #[test]
    fn a_selected_connections_dialect_fails_closed() {
        use crate::pipeline::generator::SqlDialect;
        let mut system = fresh_system();
        assert_eq!(system.dialect_of_connection(1).unwrap(), SqlDialect::SQLite, "the runtime database");
        assert_eq!(system.primary_dialect().unwrap(), SqlDialect::SQLite, "the primary, selected as the default");
        let (pg, _) = system
            .register_external_connection(pg_components(None), "pg", "mock://pg", LiveSession::Opened)
            .expect("mount a postgres session");
        assert_eq!(system.dialect_of_connection(pg).unwrap(), SqlDialect::PostgreSQL);

        let missing = system.dialect_of_connection(999).expect_err("no such connection");
        assert!(missing.to_string().contains("not a session this host routes to"), "{missing}");

        // A catalog row this host does not route to (an attached schema's
        // row is one such): a row is not a route.
        let unrouted: i64 = {
            let conn = &system.bootstrap_connection;
            conn.execute(
                "INSERT INTO connection (resource_uri, mechanism, identity, connection_type, description)
                 VALUES ('side.sqlite', 'attach', NULL, 1, 'attached')",
                [],
            )
            .unwrap();
            conn.last_insert_rowid()
        };
        let error = system.dialect_of_connection(unrouted).expect_err("a row without a route");
        assert!(error.to_string().contains("not a session this host routes to"), "{error}");

        // A routed session whose row names a transport the catalog does not
        // declare (written past the catalog's own key check, as a corrupt
        // or future catalog would hold it).
        {
            let conn = &system.bootstrap_connection;
            conn.execute("PRAGMA foreign_keys = OFF", []).unwrap();
            conn.execute("UPDATE connection SET connection_type = 42 WHERE id = ?1", [pg]).unwrap();
        }
        let error = system.dialect_of_connection(pg).expect_err("an undeclared transport");
        assert!(error.to_string().contains("not one the catalog declares"), "{error}");

        // A routed session whose row the catalog lost.
        {
            let conn = &system.bootstrap_connection;
            conn.execute("DELETE FROM connection WHERE id = ?1", [pg]).unwrap();
        }
        let error = system.dialect_of_connection(pg).expect_err("a missing row");
        assert!(error.to_string().contains("no row for connection"), "{error}");
    }
}

#[cfg(test)]
mod detach_guard_tests {
    //! The alias guard's contract:
    //! Armed from immediately after ATTACH to just after COMMIT, it must
    //! DETACH on every early exit and stay silent once disarmed.

    use super::DetachOnDrop;
    use delightql_types::test_utils::MockDatabaseConnection;
    use delightql_types::DatabaseConnection;
    use std::sync::{Arc, Mutex};

    #[test]
    fn armed_guard_detaches_and_disarmed_guard_does_not() {
        let mock = Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let conn: Arc<Mutex<dyn DatabaseConnection>> = mock.clone();

        // Armed guard dropped (any early return after ATTACH) → DETACH runs.
        {
            let _guard = DetachOnDrop {
                connection: Arc::clone(&conn),
                alias: "_imported_991",
                armed: true,
            };
        }
        assert!(
            mock.lock()
                .unwrap()
                .assert_executed("DETACH DATABASE '_imported_991'"),
            "armed guard must DETACH its alias on drop"
        );

        // Disarmed guard (post-COMMIT) → no DETACH.
        {
            let mut guard = DetachOnDrop {
                connection: Arc::clone(&conn),
                alias: "_imported_992",
                armed: true,
            };
            guard.armed = false;
        }
        assert!(
            !mock.lock().unwrap().assert_executed("_imported_992"),
            "disarmed guard must not DETACH"
        );
    }

    #[test]
    fn explicit_rollback_detaches_without_relying_on_drop() {
        let mock = Arc::new(Mutex::new(MockDatabaseConnection::new()));
        let conn: Arc<Mutex<dyn DatabaseConnection>> = mock.clone();
        let mut guard = DetachOnDrop {
            connection: Arc::clone(&conn),
            alias: "_imported_993",
            armed: true,
        };

        guard.rollback().expect("explicit inverse should detach");
        assert!(mock
            .lock()
            .unwrap()
            .assert_executed("DETACH DATABASE '_imported_993'"));
        drop(guard);
        assert_eq!(
            mock.lock()
                .unwrap()
                .get_executed_queries()
                .iter()
                .filter(|query| query.sql.contains("_imported_993"))
                .count(),
            1,
            "Drop must not retry an explicitly completed inverse"
        );
    }

    #[test]
    fn failed_explicit_rollback_is_disarmed_for_health_recovery() {
        let mock = Arc::new(Mutex::new(MockDatabaseConnection::new()));
        mock.lock()
            .unwrap()
            .expect_error("DETACH DATABASE '_imported_994'", "scripted detach failure");
        let conn: Arc<Mutex<dyn DatabaseConnection>> = mock.clone();
        let mut guard = DetachOnDrop {
            connection: Arc::clone(&conn),
            alias: "_imported_994",
            armed: true,
        };

        let error = guard
            .rollback()
            .expect_err("scripted inverse must be observable");
        assert!(error.to_string().contains("Failed to detach"));
        drop(guard);
        assert_eq!(
            mock.lock()
                .unwrap()
                .get_executed_queries()
                .iter()
                .filter(|query| query.sql.contains("_imported_994"))
                .count(),
            1,
            "Drop must not retry a failed explicit inverse"
        );
    }
}

#[cfg(test)]
mod mount_new_database_tests {
    //! `mount_new!`: PROVISION a fresh, valid, empty SQLite
    //! database and bind it — the create-intent counterpart of `mount!`. These
    //! pin the three behaviors (materialization, clobber refusal, v1
    //! SQLite-only scope) + reserved-name inheritance. The end-to-end
    //! round-trip (mount_new! then mount! the same file, with a real read-back)
    //! is the CLI `mount_new_roundtrip` integration test.

    use crate::system::{LiminalProgramKind, ReadySystem};
    use delightql_types::introspect::{DatabaseIntrospector, DiscoveredEntity};
    use delightql_types::test_utils::MockDatabaseConnection;
    use delightql_types::Result;
    use std::sync::{Arc, Mutex};

    struct EmptyIntrospector;
    impl DatabaseIntrospector for EmptyIntrospector {
        fn introspect_entities(&self) -> Result<Vec<DiscoveredEntity>> {
            Ok(vec![])
        }
        fn introspect_entities_in_schema(&self, _schema: &str) -> Result<Vec<DiscoveredEntity>> {
            Ok(vec![])
        }
    }

    fn fresh_system() -> ReadySystem {
        let conn = Arc::new(Mutex::new(MockDatabaseConnection::new()));
        ReadySystem::new(conn, Box::new(EmptyIntrospector), "sqlite")
            .expect("fresh in-memory system should build")
    }

    /// A valid empty SQLite database has the 16-byte header magic.
    fn is_valid_sqlite(path: &std::path::Path) -> bool {
        use std::io::Read;
        let mut header = [0u8; 16];
        std::fs::File::open(path)
            .and_then(|mut f| f.read_exact(&mut header))
            .map(|()| &header == b"SQLite format 3\0")
            .unwrap_or(false)
    }

    /// mount_new! on a MISSING path materializes a valid, non-zero SQLite
    /// database (header-bearing) and the namespace resolves.
    #[test]
    fn mount_new_provisions_a_valid_database_and_binds_the_namespace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fresh.db");
        assert!(!path.exists(), "path must start missing");

        let mut system = fresh_system();
        system
            .mount_new_database(path.to_str().unwrap(), "freshns")
            .expect("mount_new! should provision + bind");

        // File exists, non-zero, valid SQLite header.
        assert!(path.exists(), "database file must exist after mount_new!");
        let len = std::fs::metadata(&path).expect("metadata").len();
        assert!(
            len > 0,
            "materialized db must be non-empty, got {len} bytes"
        );
        assert!(
            is_valid_sqlite(&path),
            "materialized db must carry the SQLite header"
        );

        // The namespace is registered and reachable: enlist_namespace requires
        // the namespace to exist. The CLI round-trip test proves an
        // in-session read end-to-end.
        system
            .enlist_namespace("freshns")
            .expect("mount_new!'s namespace must be registered + reachable");
    }

    /// CLOBBER: mount_new! on a path holding a REAL database refuses with the
    /// substring, and the existing database is left untouched.
    #[test]
    fn mount_new_refuses_to_clobber_an_existing_database() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("existing.db");
        // A real db with a table + row.
        {
            let conn = rusqlite::Connection::open(&path).expect("seed db");
            conn.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (7);")
                .expect("seed schema");
        }
        let before = std::fs::read(&path).expect("read before");

        let mut system = fresh_system();
        let err = system
            .mount_new_database(path.to_str().unwrap(), "clobberns")
            .expect_err("mount_new! must refuse to clobber a non-empty path");
        let msg = format!("{err}");
        assert!(
            msg.contains("already exists; use mount!() to attach it"),
            "clobber message must teach mount!(): {msg}"
        );

        // The existing database is byte-for-byte untouched.
        let after = std::fs::read(&path).expect("read after");
        assert_eq!(
            before, after,
            "existing db must be untouched on clobber refusal"
        );
    }

    /// A 0-byte file is NOT content — mount_new! materializes over it.
    #[test]
    fn mount_new_materializes_over_a_zero_byte_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("empty.db");
        std::fs::write(&path, b"").expect("touch 0-byte file");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);

        let mut system = fresh_system();
        system
            .mount_new_database(path.to_str().unwrap(), "zerons")
            .expect("mount_new! should materialize over a 0-byte file");
        assert!(is_valid_sqlite(&path), "0-byte file must become a valid db");
    }

    /// The external journal distinguishes a caller-owned zero-byte placeholder
    /// from an absent path. Aborting the program restores the placeholder; it
    /// must not delete it as though mount_new! had created the path itself.
    #[test]
    fn aborted_program_restores_zero_byte_mount_new_placeholder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("placeholder.db");
        std::fs::write(&path, b"").expect("touch 0-byte file");

        let mut system = fresh_system();
        let mark = system.max_namespace_id().expect("namespace mark");
        assert!(system
            .begin_liminal_program(mark, LiminalProgramKind::Consult)
            .expect("begin program"));
        system
            .mount_new_database(path.to_str().unwrap(), "temporary_mount")
            .expect("mount_new inside program");
        assert!(std::fs::metadata(&path).unwrap().len() > 0);

        system.rollback_liminal_external_effects();
        system
            .end_liminal_program(false)
            .expect("rollback program catalog");

        assert!(path.exists(), "caller-owned placeholder must remain");
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            0,
            "placeholder must return to its exact pre-program state"
        );
    }

    /// v1 SCOPE: a URI target (postgres://, …) refuses cleanly with the
    /// SQLite-only substring — no file is created.
    #[test]
    fn mount_new_refuses_non_sqlite_targets() {
        let mut system = fresh_system();
        let err = system
            .mount_new_database("postgres://localhost/db", "pgns")
            .expect_err("mount_new! is SQLite-only in v1");
        let msg = format!("{err}");
        assert!(
            msg.contains("mount_new!() creates a new SQLite database"),
            "v1-scope message must state SQLite-only: {msg}"
        );
    }

    /// Reserved-name refusal is inherited from mount_database: a `sys`-prefixed
    /// target is refused BEFORE any file is materialized.
    #[test]
    fn mount_new_inherits_the_reserved_name_refusal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("reserved.db");

        let mut system = fresh_system();
        let err = system
            .mount_new_database(path.to_str().unwrap(), "sysinfo")
            .expect_err("mount_new! must refuse a reserved namespace");
        assert!(
            format!("{err}").contains("reserved"),
            "reserved-name refusal must survive: {err}"
        );
        // No file materialized for a refused target.
        assert!(
            !path.exists(),
            "no db must be created for a reserved-name refusal"
        );
    }
}
