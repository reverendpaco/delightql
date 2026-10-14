// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Resource classification: the one place a `--db` or `mount!` input is
//! read as a resource and a mechanism chosen for it. Users speak in
//! resources; an unknown scheme teaches and never falls through to file
//! handling.

use delightql_types::diagnostic::{Client, DelightQLError, Mount};

/// True when the string is URI-shaped (`scheme://...`) rather than a file
/// path. One shared test so no caller can fall through to file handling.
pub fn looks_like_uri(path: &str) -> bool {
    match path.find("://") {
        Some(end) if end > 0 => path[..end]
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-')),
        _ => false,
    }
}

/// Split a trailing `#schema` FRAGMENT off a URI-shaped mount target,
/// CLIENT-SIDE: a fragment is a locator
/// WITHIN the resource and is never sent to the server — libpq / the
/// DuckDB adapter receive only the base. `postgres:///db#production`
/// → (`postgres:///db`, Some("production")); no fragment → (input, None).
/// Only URI-shaped inputs are split; a bare file path keeps any `#`
/// verbatim (a legit filename character), so the fragment surface is a
/// deliberate URI feature. `?schema=` is NOT a fragment and is never
/// consulted here — it reads as fake conninfo, and is refused as such.
pub fn split_schema_fragment(input: &str) -> (String, Option<String>) {
    if !looks_like_uri(input) {
        return (input.to_string(), None);
    }
    match input.split_once('#') {
        Some((base, frag)) if !frag.is_empty() => (base.to_string(), Some(frag.to_string())),
        _ => (input.to_string(), None),
    }
}

/// One classified route for a `--db` / `mount!()` input — THE single
/// scheme-dispatch point (users speak in resources, DelightQL chooses
/// mechanisms). An unknown scheme teaches; it can never fall through to
/// file-path handling.
#[derive(Debug, Clone, PartialEq)]
pub enum Route {
    /// A SQLite file — in-process.
    Sqlite(String),
    /// A DuckDB file (magic bytes / extension) — the duckdb fatboy.
    DuckdbFatboy(String),
    /// A worldly postgres resource — the postgres fatboy, with the URL
    /// handed to libpq verbatim as conninfo (worldly syntax, worldly
    /// semantics; `postgres:///db` is libpq's own env-completed form).
    PostgresFatboy { url: String, display_db: String },
    /// `delightql-siso://<profile>[/<target>]` — the pipe-coprocess
    /// residue for resources with no worldly URI (osqueryi and kin).
    Siso { rest: String },
}

/// Classify a `--db` / mount input. `via` is the mechanism override
/// (`--via`); it applies to postgres resources (fatboy | siso).
/// A locator this session cannot open, as the typed mount refusal.
fn locator(message: String) -> DelightQLError {
    Mount::Locator { message }.into()
}

pub fn classify(input: &str, via: Option<&str>) -> delightql_types::Result<Route> {
    if let Some(v) = via {
        if !matches!(v, "fatboy" | "siso") {
            return Err(Client::Argument {
                message: format!("unknown --via '{v}' (known mechanisms: fatboy, siso)"),
            }
            .into());
        }
    }

    if let Some(rest) = input.strip_prefix("delightql-siso://") {
        if rest.is_empty() {
            return Err(locator(
                "delightql-siso:// needs a profile: delightql-siso://<profile>[/<target>]"
                    .to_string(),
            ));
        }
        return Ok(Route::Siso {
            rest: rest.to_string(),
        });
    }

    if looks_like_uri(input) {
        let scheme_end = input.find("://").expect("looks_like_uri checked");
        let scheme = input[..scheme_end].to_ascii_lowercase();
        return match scheme.as_str() {
            "postgres" | "postgresql" => {
                let url = url::Url::parse(input)
                    .map_err(|e| locator(format!("'{input}': not a valid postgres URL: {e}")))?;
                if url.password().is_some() {
                    return Err(locator(format!(
                        "'{input}': passwords are never accepted in connection URLs \
                         (they would persist into session metadata). Set PGPASSWORD \
                         in the environment instead."
                    )));
                }
                let display_db = url.path().trim_start_matches('/').to_string();
                match via {
                    None | Some("fatboy") => Ok(Route::PostgresFatboy {
                        url: input.to_string(),
                        display_db,
                    }),
                    Some("siso") => Ok(Route::Siso {
                        rest: if display_db.is_empty() {
                            "postgres".to_string()
                        } else {
                            format!("postgres/{display_db}")
                        },
                    }),
                    Some(_) => unreachable!("via validated above"),
                }
            }
            "file" => {
                // RFC 8089: file:///path (empty authority) or file://localhost/path.
                let url = url::Url::parse(input)
                    .map_err(|e| locator(format!("'{input}': not a valid file URL: {e}")))?;
                match url.host_str() {
                    None | Some("") | Some("localhost") => {}
                    Some(h) => {
                        return Err(locator(format!(
                            "'{input}': file URLs with a remote host ('{h}') are not \
                             supported — file:///absolute/path only."
                        )))
                    }
                }
                // The URL's path is percent-encoded text, not a file name:
                // `has%20space.db` spells `has space.db`, and classifying the
                // encoded text opens whichever file carries THAT name. The
                // URL crate decodes it into this platform's native path (a
                // drive letter on Windows); validation, classification and
                // opening all take that one path. Only a URL is decoded: a
                // plain path is a file name as written, `%` and `#` included.
                let path = url
                    .to_file_path()
                    .map_err(|()| locator(format!("'{input}': not a path on this machine")))?;
                let Some(path) = path.to_str() else {
                    return Err(locator(format!("'{input}': the path is not valid UTF-8")));
                };
                classify_file_path(path, via)
            }
            other => Err(locator(format!(
                "'{input}': unsupported URI scheme '{other}://'. Known: \
                 postgres://, file://, delightql-siso://, or a plain file path."
            ))),
        };
    }

    classify_file_path(input, via)
}

/// Classify a filesystem path by magic bytes / extension.
fn classify_file_path(path: &str, via: Option<&str>) -> delightql_types::Result<Route> {
    use std::io::Read;

    if let Some(v) = via {
        if v != "fatboy" {
            return Err(Client::Argument {
                message: format!("--via {v} does not apply to file-backed databases"),
            }
            .into());
        }
    }

    // DuckDB magic: "DUCK" at offset 8 of the 16-byte header.
    if let Ok(mut file) = std::fs::File::open(path) {
        let mut header = [0u8; 16];
        if file.read_exact(&mut header).is_ok() && &header[8..12] == b"DUCK" {
            return Ok(Route::DuckdbFatboy(path.to_string()));
        }
    }
    if path.ends_with(".duckdb") || path.ends_with(".ddb") {
        return Ok(Route::DuckdbFatboy(path.to_string()));
    }

    // SQLite for .db/.sqlite/anything else (including files to create).
    Ok(Route::Sqlite(path.to_string()))
}

/// Connection information structure (unified across all database types)

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_urls_route_to_the_fatboy() {
        let r = classify("postgres://alice@db.example:5432/prod", None).unwrap();
        assert_eq!(
            r,
            Route::PostgresFatboy {
                url: "postgres://alice@db.example:5432/prod".into(),
                display_db: "prod".into()
            }
        );
        // libpq's env-completed form
        let r = classify("postgres:///dql_core", None).unwrap();
        assert_eq!(
            r,
            Route::PostgresFatboy {
                url: "postgres:///dql_core".into(),
                display_db: "dql_core".into()
            }
        );
        // postgresql:// spelling too
        assert!(matches!(
            classify("postgresql://h/d", None).unwrap(),
            Route::PostgresFatboy { .. }
        ));
        // --via siso reroutes to the pipe coprocess
        assert_eq!(
            classify("postgres:///dql_core", Some("siso")).unwrap(),
            Route::Siso {
                rest: "postgres/dql_core".into()
            }
        );
    }

    #[test]
    fn secrets_never_enter_connection_urls() {
        let err = classify("postgres://alice:hunter2@h/d", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("passwords are never accepted"), "{err}");
        assert!(err.contains("PGPASSWORD"), "{err}");
    }

    #[test]
    fn file_urls_and_paths_classify_by_content() {
        assert_eq!(
            classify("some/dir/data.db", None).unwrap(),
            Route::Sqlite("some/dir/data.db".into())
        );
        assert_eq!(
            classify("weird:name.db", None).unwrap(),
            Route::Sqlite("weird:name.db".into())
        );
        // duckdb by extension routes to the fatboy — no teaching error
        assert_eq!(
            classify("analytics.duckdb", None).unwrap(),
            Route::DuckdbFatboy("analytics.duckdb".into())
        );
        #[cfg(not(windows))]
        assert_eq!(
            classify("file:///data/x.duckdb", None).unwrap(),
            Route::DuckdbFatboy("/data/x.duckdb".into())
        );
        let err = classify("file://remotehost/x.db", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("remote host"), "{err}");
    }

    /// A file URL's path is encoded text; what is classified is the native
    /// path it decodes to. A plain path is never decoded: `%20` in a file
    /// name is three characters of that name.
    #[test]
    fn file_urls_decode_to_the_native_path_and_plain_paths_stay_as_written() {
        #[cfg(not(windows))]
        {
            assert_eq!(
                classify("file:///data/has%20space.duckdb", None).unwrap(),
                Route::DuckdbFatboy("/data/has space.duckdb".into())
            );
            assert_eq!(
                classify("file:///data/100%25.db", None).unwrap(),
                Route::Sqlite("/data/100%.db".into())
            );
            // An encoded `#` is part of the name, not a schema fragment.
            let (base, fragment) = split_schema_fragment("file:///data/a%23b.db");
            assert_eq!(fragment, None);
            assert_eq!(classify(&base, None).unwrap(), Route::Sqlite("/data/a#b.db".into()));
            assert_eq!(
                classify("file://localhost/data/x.db", None).unwrap(),
                Route::Sqlite("/data/x.db".into())
            );
        }
        #[cfg(windows)]
        {
            assert_eq!(
                classify("file:///C:/data/has%20space.duckdb", None).unwrap(),
                Route::DuckdbFatboy(r"C:\data\has space.duckdb".into())
            );
            assert_eq!(
                classify("file:///C:/data/100%25.db", None).unwrap(),
                Route::Sqlite(r"C:\data\100%.db".into())
            );
            let (base, fragment) = split_schema_fragment("file:///C:/data/a%23b.db");
            assert_eq!(fragment, None);
            assert_eq!(classify(&base, None).unwrap(), Route::Sqlite(r"C:\data\a#b.db".into()));
        }
        for plain in ["data/has%20space.db", "data/100%.db", "data/a#b.db"] {
            assert_eq!(classify(plain, None).unwrap(), Route::Sqlite(plain.into()), "{plain}");
        }
    }

    #[test]
    fn unknown_schemes_teach_the_supported_set() {
        for input in ["mysql://host/db", "oracle://host/db", "delightql://x"] {
            let err = classify(input, None).unwrap_err().to_string();
            let scheme = &input[..input.find("://").unwrap()];
            assert!(
                err.contains(&format!("unsupported URI scheme '{scheme}://'")),
                "{input}: {err}"
            );
            assert!(err.contains("Known: postgres://"), "{input}: {err}");
        }
    }

    #[test]
    fn siso_scheme_routes() {
        assert_eq!(
            classify("delightql-siso://osqueryi", None).unwrap(),
            Route::Siso {
                rest: "osqueryi".into()
            }
        );
        assert_eq!(
            classify("delightql-siso://postgres/dql_core", None).unwrap(),
            Route::Siso {
                rest: "postgres/dql_core".into()
            }
        );
    }
}
