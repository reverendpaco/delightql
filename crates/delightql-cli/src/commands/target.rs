// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! `dql target list` — the passive face of the adapter machinery. Reports
//! each known adapter and where it resolves from, by walking exactly the
//! chain query-time resolution walks (the relay crate's ambient search) — the
//! list and the behavior cannot disagree. dql never fetches or installs an
//! adapter: a package puts it in place.

use anyhow::Result;

use delightql_fatboy_relay::{
    fatboy_name, fatboy_store_dir, locate_fatboy, FatboyLocation, FATBOY_DIR_ENV, PROFILES,
};

pub fn handle_target_list() -> Result<()> {
    let pin = std::env::var(FATBOY_DIR_ENV).ok();
    match &pin {
        Some(dir) => {
            println!("{FATBOY_DIR_ENV}: {dir} (hard pin — only this directory is searched)")
        }
        None => {
            let store = fatboy_store_dir()
                .map(|d| d.display().to_string())
                .unwrap_or_else(|| "<no home directory>".to_string());
            println!("adapter store: {store}");
        }
    }
    println!();

    for profile in PROFILES {
        let line = match locate_fatboy(profile) {
            FatboyLocation::Pinned(p) if p.is_file() => {
                format!("installed  pinned       {}", describe(&p))
            }
            FatboyLocation::Pinned(p) => {
                format!("MISSING    pinned       {} (not there)", p.display())
            }
            FatboyLocation::Sibling(p) => {
                format!("installed  next to dql  {}", describe(&p))
            }
            FatboyLocation::Store(p) => {
                format!("installed  store        {}", describe(&p))
            }
            FatboyLocation::OnPath(p) => {
                format!("installed  PATH         {}", describe(&p))
            }
            FatboyLocation::NotFound => "not installed".to_string(),
        };
        println!("{profile:<10} {line}");
    }

    if pin.is_none() {
        println!(
            "\nAn adapter comes with dql's package, or place its binary (e.g. {}) \
             next to dql, in the store, or on PATH; from source: cargo build -p delightql-duckdb",
            fatboy_name("duckdb")
        );
    }
    Ok(())
}

/// Path plus size — the honest facts we have without spawning it.
fn describe(p: &std::path::Path) -> String {
    match std::fs::metadata(p) {
        Ok(md) => format!("{} ({})", p.display(), human_size(md.len())),
        Err(_) => p.display().to_string(),
    }
}

fn human_size(bytes: u64) -> String {
    if bytes >= 1_000_000 {
        format!("{:.1} MB", bytes as f64 / 1_000_000.0)
    } else {
        format!("{} kB", bytes.div_ceil(1000))
    }
}
