// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The engine side of DelightQL's adapters (fatboys), shared by every
//! native host: the CLI and the C library build their connection factories
//! on it, so one implementation finds, spawns and talks to an adapter.
//!
//! A fatboy is a separate process speaking the relay protocol over its
//! stdin/stdout with a foreign engine behind it (dql-fatboy-postgres,
//! dql-fatboy-duckdb — the LSP model). The host spawns it on demand and the
//! transport reaps it on drop. An adapter is always a mounted connection,
//! never the session's primary, and everything the engine asks of it rides
//! the connection's one relay session (`FatboyManager::relay`), so a
//! statement's result, its transaction brackets and the TEMP objects it
//! reads share one engine session:
//!
//! - **Statement results**: `FatboyConnection::query_answer` hands the
//!   adapter's dimensions and cells to the engine as the adapter sent them
//!   (`RelayAnswer`).
//! - **Catalog reads**: `FatboyIntrospector`/`FatboySchema` issue
//!   `information_schema` SQL as ordinary relay queries and read the
//!   answers as text, explicitly (`RelayAnswer::catalog_text`).
//!
//! Protocol framing stays in `delightql-protocol`; what a host says about
//! itself (flags, presentation, its own namespaces) stays in the host.

pub mod components;
pub mod locate;
pub mod relay;
pub mod route;

pub use components::{
    create_fatboy_system_components, create_fatboy_tree_components, FatboyConnection,
    FatboyIntrospector, FatboySchema,
};
pub use locate::{
    fatboy_name, fatboy_store_dir, locate_fatboy, AdapterSearch, FatboyLocation, FATBOY_DIR_ENV,
    PROFILES,
};
pub use relay::{FatboyManager, FatboyRelay, RelayAnswer};
pub use route::{classify, looks_like_uri, split_schema_fragment, Route};
