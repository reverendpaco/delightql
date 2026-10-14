// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Where an adapter executable comes from: the known profiles, the file
//! name an adapter has, the managed store, and the search a handle runs,
//! either the ambient chain (`DQL_FATBOY_DIR` as a hard pin, else the
//! running executable's sibling, the store, PATH) or one directory a host
//! gave the handle, which is a hard pin too. An explicit pin never falls
//! through: a miss there refuses loudly instead of resolving to some other
//! installation.

use std::path::{Path, PathBuf};

/// Known fatboy profiles and their per-profile bits. Catalog discovery
/// is ordinary queries (the relay convention) — both engines speak
/// information_schema; only the schema name differs.
pub const PROFILES: &[&str] = &["postgres", "duckdb"];

pub fn fatboy_name(profile: &str) -> String {
    format!("dql-fatboy-{}{}", profile, std::env::consts::EXE_SUFFIX)
}

/// The managed store — delightql's libexec: per-version, private, never on
/// PATH, under delightql's platform data directory. dql never creates it;
/// this side only probes.
pub fn fatboy_store_dir() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "delightql").map(|dirs| {
        dirs.data_dir()
            .join("fatboys")
            .join(delightql_buildinfo::VERSION)
    })
}

/// The one env override: a DIRECTORY (git's GIT_EXEC_PATH precedent,
/// not a per-profile file variable), and a HARD pin — when set, the
/// ambient search looks only here and a miss is a loud refusal. Fall-through would
/// let a typoed pin silently resolve to an older store binary: the
/// silent-wrong of configuration.
pub const FATBOY_DIR_ENV: &str = "DQL_FATBOY_DIR";

/// Where an adapter resolved from. One enum serves query-time
/// resolution, the refusal message, and `dql target list`, so their
/// vocabularies cannot drift.
pub enum FatboyLocation {
    /// A pinned directory (the handle's own, or DQL_FATBOY_DIR). The pin
    /// is hard: this is the answer whether or not the file exists — a
    /// missing pin refuses loudly at spawn instead of falling through.
    Pinned(PathBuf),
    Sibling(PathBuf),
    Store(PathBuf),
    OnPath(PathBuf),
    NotFound,
}

/// How one handle finds its adapters. Every handle carries one; two
/// handles in one process may carry different ones, which is why the
/// pin is a value here and not a process-wide setting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterSearch {
    /// The chain: `DQL_FATBOY_DIR` when set (a hard pin), else the sibling
    /// of the running executable, then the managed store, then PATH.
    Ambient,
    /// Only this directory, a hard pin: the adapter is looked for there
    /// and nowhere else, and a miss refuses at spawn. An absolute
    /// directory (`pinned_in` binds a relative one), so the directory
    /// searched at spawn is the one the handle was opened with.
    Directory(PathBuf),
}

impl AdapterSearch {
    /// The pin a host hands a handle, bound to the directory the handle is
    /// opened from: a relative `dir` is joined onto `base` here, once, and
    /// that bound directory is what every later spawn on the handle
    /// searches. Resolving at spawn instead follows the process's current
    /// directory, which an embedding host may change after open: the
    /// directory validated at open and the one searched would be two
    /// directories, and the second may hold a different program. `.`
    /// components are dropped (`A/./adapters` is `A/adapters`); nothing
    /// else is resolved, so the pin names the directory the host named.
    pub fn pinned_in(base: &Path, dir: &Path) -> AdapterSearch {
        let bound = if dir.is_absolute() {
            dir.to_path_buf()
        } else {
            base.join(dir)
        };
        AdapterSearch::Directory(bound.components().collect())
    }

    /// Where `profile`'s adapter resolves from under this search.
    pub fn locate(&self, profile: &str) -> FatboyLocation {
        let name = fatboy_name(profile);
        match self {
            AdapterSearch::Directory(dir) => return FatboyLocation::Pinned(dir.join(name)),
            AdapterSearch::Ambient => {}
        }
        if let Ok(dir) = std::env::var(FATBOY_DIR_ENV) {
            return FatboyLocation::Pinned(PathBuf::from(dir).join(name));
        }
        if let Some(sibling) = std::env::current_exe()
            .ok()
            .and_then(|me| sibling_of(&me, &name))
        {
            return FatboyLocation::Sibling(sibling);
        }
        if let Some(store) = fatboy_store_dir() {
            let stored = store.join(&name);
            if stored.is_file() {
                return FatboyLocation::Store(stored);
            }
        }
        if let Some(paths) = std::env::var_os("PATH") {
            if let Some(found) = std::env::split_paths(&paths)
                .map(|d| d.join(&name))
                .find(|c| c.is_file())
            {
                return FatboyLocation::OnPath(found);
            }
        }
        FatboyLocation::NotFound
    }

    /// The directory this search is pinned to, if it is pinned: the
    /// handle's own, or the environment's.
    pub fn pin(&self) -> Option<PathBuf> {
        match self {
            AdapterSearch::Directory(dir) => Some(dir.clone()),
            AdapterSearch::Ambient => std::env::var_os(FATBOY_DIR_ENV).map(PathBuf::from),
        }
    }

    /// The path to hand to spawn for `profile`.
    pub(crate) fn binary(&self, profile: &str) -> PathBuf {
        match self.locate(profile) {
            FatboyLocation::Pinned(p)
            | FatboyLocation::Sibling(p)
            | FatboyLocation::Store(p)
            | FatboyLocation::OnPath(p) => p,
            // Hand the bare name to spawn so its NotFound carries the
            // OS-level cause; the refusal message does the explaining.
            FatboyLocation::NotFound => PathBuf::from(fatboy_name(profile)),
        }
    }
}

/// The adapter named `name` beside the executable `exe`, when it is there.
/// The executable's symlinks are resolved first, so the sibling is the one
/// beside the real file: a launcher symlinked into a bin directory (uv
/// tool, pipx, a hand-made link) finds the adapter installed next to the
/// program it points at. Linux reports the running executable resolved
/// already; macOS reports the path it was started by, symlink included.
pub fn sibling_of(exe: &Path, name: &str) -> Option<PathBuf> {
    let real = exe.canonicalize().unwrap_or_else(|_| exe.to_path_buf());
    let sibling = real.with_file_name(name);
    sibling.is_file().then_some(sibling)
}

/// The ambient search's answer: where `profile`'s adapter resolves from
/// for a process that pinned nothing of its own.
pub fn locate_fatboy(profile: &str) -> FatboyLocation {
    AdapterSearch::Ambient.locate(profile)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn the_sibling_is_beside_the_real_executable_not_the_symlink() {
        let root = std::env::temp_dir().join(format!(
            "dql-sibling-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let (real, bin) = (root.join("venv/bin"), root.join("bin"));
        std::fs::create_dir_all(&real).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        let name = fatboy_name("duckdb");
        std::fs::write(real.join("dql"), b"").unwrap();
        std::fs::write(real.join(&name), b"").unwrap();
        std::os::unix::fs::symlink(real.join("dql"), bin.join("dql")).unwrap();

        let expected = real.canonicalize().unwrap().join(&name);
        assert_eq!(sibling_of(&bin.join("dql"), &name), Some(expected.clone()));
        assert_eq!(sibling_of(&real.join("dql"), &name), Some(expected));
        // Beside the link alone is not beside the program.
        std::fs::remove_file(real.join(&name)).unwrap();
        std::fs::write(bin.join(&name), b"").unwrap();
        assert_eq!(sibling_of(&bin.join("dql"), &name), None);
        // An executable that cannot be resolved is taken as named.
        assert_eq!(
            sibling_of(&bin.join("missing"), &name),
            Some(bin.join(&name))
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_relative_pin_is_bound_to_the_opening_directory_once() {
        let base = Path::new(if cfg!(windows) { r"C:\work\A" } else { "/work/A" });
        let bound = AdapterSearch::pinned_in(base, Path::new("./adapters"));
        assert_eq!(bound, AdapterSearch::Directory(base.join("adapters")));
        assert_eq!(bound.pin(), Some(base.join("adapters")));
        match bound.locate("postgres") {
            FatboyLocation::Pinned(p) => {
                assert_eq!(p, base.join("adapters").join(fatboy_name("postgres")))
            }
            _ => panic!("a pinned search answers Pinned"),
        }
        // An absolute pin is already bound.
        let elsewhere = Path::new(if cfg!(windows) { r"D:\else" } else { "/else" });
        assert_eq!(
            AdapterSearch::pinned_in(base, elsewhere),
            AdapterSearch::Directory(elsewhere.to_path_buf())
        );
    }
}
