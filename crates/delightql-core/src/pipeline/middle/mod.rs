// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The middle end: one statement elaborated into a frozen core
//! graph in which every semantic fact of the fragment is decided once.
//!
//! It is the query entrance of every road: a statement it does not cover
//! refuses. `facade` is the door for most retained code; `elaborate/unread.rs`
//! also walks the AST directly.

pub(crate) mod api;
mod core;
mod elaborate;
mod facade;
mod facts;
mod select;
mod realize;
