// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! An adapter's result reaches the CLI as the adapter sent it. Through a
//! live DuckDB adapter backing `main`, and mounted beneath a SQLite `main`,
//! every cell is its bytes under `-f raw` and under the result digest:
//! absence, the empty BLOB, the bytes spelling NULL, UTF-8, an embedded
//! NUL, and bytes that are not UTF-8, including families a lossy UTF-8
//! reading merges into one value. The result is read on the session that
//! holds its TEMP objects and its open transaction.
//!
//! The expected bytes are written below. Each expected digest is
//! `dql-result-digest/1` computed here from its preimage law
//! (`result-observation-law: THE WIRE CELL IS THE DIGEST'S EVIDENCE`), never
//! captured from a run, and no digest is compared across engines. A process
//! level witness: the adapter is a child process, so no ball can reach it.
//!
//! Run with `DQL_FATBOY_DIR` naming a directory that holds
//! `dql-fatboy-duckdb`, and `--include-ignored`.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// Each witness: its key, and the cell (`None` is SQL NULL) as hex.
const WITNESSES: [(&str, Option<&str>); 10] = [
    ("w01", None),
    ("w02", Some("")),
    ("w03", Some("4E554C4C")),
    ("w04", Some("68C3A96C6C6F")),
    ("w05", Some("610062")),
    ("w06", Some("0001FF")),
    ("w07", Some("0001FE")),
    ("w08", Some("0001EFBFBD")),
    ("w09", Some("FF")),
    ("w10", Some("C3")),
];

/// The pin of the ten witnesses as one `(k, v)` result: the pin of
/// `relay_opaque_bytes/01_present_cells_cross_as_their_bytes`, which the
/// built-in SQLite road delivers.
const TEN_WITNESS_PIN: &str = "0qviWEeg";

const DEADLINE: Duration = Duration::from_secs(120);

fn adapters() -> PathBuf {
    let dir = std::env::var_os("DQL_FATBOY_DIR")
        .map(PathBuf::from)
        .expect("an adapter witness: set DQL_FATBOY_DIR to a directory holding dql-fatboy-duckdb");
    assert!(
        dir.join("dql-fatboy-duckdb").is_file(),
        "DQL_FATBOY_DIR ({}) holds no dql-fatboy-duckdb",
        dir.display()
    );
    dir
}

struct Run {
    ok: bool,
    stdout: Vec<u8>,
    stderr: String,
}

/// `dql query --db <db> <args>` in `dir` with the adapters in `adapter_dir`
/// and the program on stdin, killed if it has not finished by the deadline.
fn dql(dir: &Path, adapter_dir: &Path, db: &str, args: &[&str], program: &str) -> Run {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dql"))
        .arg("query")
        .arg("--db")
        .arg(db)
        .args(args)
        .current_dir(dir)
        .env("DQL_STATE_DIR", dir.join("state"))
        .env("DQL_FATBOY_DIR", adapter_dir)
        .env_remove("DQL_DIALECT")
        .env_remove("DQL_TEST_PANIC")
        .env_remove("RUST_BACKTRACE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dql");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(program.as_bytes())
        .expect("write the program");
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let out = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).map(|_| bytes)
    });
    let err = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).map(|_| bytes)
    });
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll dql") {
            break status;
        }
        if started.elapsed() > DEADLINE {
            let _ = child.kill();
            let _ = child.wait();
            panic!("dql did not finish within {DEADLINE:?}: {program}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    Run {
        ok: status.success(),
        stdout: out.join().unwrap().expect("read stdout"),
        stderr: String::from_utf8_lossy(&err.join().unwrap().expect("read stderr")).into_owned(),
    }
}

fn expect_ok(run: Run, what: &str) -> Vec<u8> {
    assert!(run.ok, "{what} failed: {}", run.stderr);
    run.stdout
}

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `dql-result-digest/1` from its law: a present cell framed as its bytes
/// with `\` and `|` escaped by `\`, NULL framed `\N`, each cell closed by
/// `|`; a row digest is SHA-256 of its frames; the data digest is SHA-256
/// of `ROWS:` and the sorted lowercase-hex row digests, each closed by `\n`.
fn law_digest(rows: &[Vec<Option<Vec<u8>>>]) -> [u8; 32] {
    let mut row_digests: Vec<String> = rows
        .iter()
        .map(|row| {
            let mut preimage = Vec::new();
            for cell in row {
                match cell {
                    None => preimage.extend_from_slice(b"\\N"),
                    Some(bytes) => {
                        for &b in bytes {
                            if b == b'\\' || b == b'|' {
                                preimage.push(b'\\');
                            }
                            preimage.push(b);
                        }
                    }
                }
                preimage.push(b'|');
            }
            hex(&Sha256::digest(&preimage))
        })
        .collect();
    row_digests.sort();
    let mut hasher = Sha256::new();
    hasher.update(b"ROWS:");
    for digest in &row_digests {
        hasher.update(digest.as_bytes());
        hasher.update(b"\n");
    }
    hasher.finalize().into()
}

/// The pin spelling: the first eight characters of the digest's URL-safe
/// base64.
fn pin(digest: &[u8; 32]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let b = digest;
    [
        b[0] >> 2,
        (b[0] & 0x03) << 4 | b[1] >> 4,
        (b[1] & 0x0f) << 2 | b[2] >> 6,
        b[2] & 0x3f,
        b[3] >> 2,
        (b[3] & 0x03) << 4 | b[4] >> 4,
        (b[4] & 0x0f) << 2 | b[5] >> 6,
        b[5] & 0x3f,
    ]
    .iter()
    .map(|&six| ALPHABET[six as usize] as char)
    .collect()
}

fn unhex_of(cell: Option<&str>) -> String {
    match cell {
        None => "unhex:(null)".to_string(),
        Some(h) => format!("unhex:(\"{h}\")"),
    }
}

/// A scratch directory holding the DuckDB fixture and a SQLite `main`.
fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../new_test_suite/databases");
    std::fs::copy(suite.join("probe.duckdb"), dir.path().join("probe.duckdb")).unwrap();
    let lite = rusqlite::Connection::open(dir.path().join("main.sqlite")).unwrap();
    lite.execute_batch("CREATE TABLE marker(x INTEGER); INSERT INTO marker VALUES (1);")
        .unwrap();
    dir
}

const MOUNTED: &str = "#!dql query-sequence\nmount!(\"probe.duckdb\", \"dk\")(*)\n";

/// Each witness through one road: `-f raw` writes exactly its bytes (NULL
/// writes none), and `-f hash` is the law's digest of the one cell, which
/// tells NULL from the empty cell.
fn each_cell_crosses_as_its_bytes(db: &str, read: impl Fn(&str) -> String) {
    let dir = fixture();
    let adapters = adapters();
    for (key, cell) in WITNESSES {
        let program = read(&unhex_of(cell));
        let expected = cell.map(bytes);
        let raw = expect_ok(
            dql(dir.path(), &adapters, db, &["-f", "raw"], &program),
            key,
        );
        assert_eq!(
            hex(&raw),
            hex(expected.as_deref().unwrap_or_default()),
            "{key}: -f raw"
        );
        let digest = expect_ok(
            dql(dir.path(), &adapters, db, &["-f", "hash"], &program),
            key,
        );
        assert_eq!(
            String::from_utf8_lossy(&digest).trim(),
            hex(&law_digest(&[vec![expected]])),
            "{key}: -f hash"
        );
    }
}

#[test]
#[ignore = "needs a live DuckDB adapter (DQL_FATBOY_DIR)"]
fn duckdb_main_delivers_each_cell_as_its_bytes() {
    each_cell_crosses_as_its_bytes("probe.duckdb", |v| format!("_(x ---- 1) |> ({v} as v)"));
}

#[test]
#[ignore = "needs a live DuckDB adapter (DQL_FATBOY_DIR)"]
fn duckdb_mounted_beneath_sqlite_delivers_each_cell_as_its_bytes() {
    each_cell_crosses_as_its_bytes("main.sqlite", |v| {
        format!("{MOUNTED}dk.probe(*), id = 1 |> ({v} as v)\n")
    });
}

/// All ten in one result digest to the law's value on both roads, and that
/// value's pin is the SQLite ball's.
#[test]
#[ignore = "needs a live DuckDB adapter (DQL_FATBOY_DIR)"]
fn the_ten_witnesses_digest_to_the_law_on_main_and_mount() {
    let dir = fixture();
    let adapters = adapters();
    let rows: Vec<Vec<Option<Vec<u8>>>> = WITNESSES
        .iter()
        .map(|(k, cell)| vec![Some(k.as_bytes().to_vec()), cell.map(bytes)])
        .collect();
    let expected = law_digest(&rows);
    assert_eq!(pin(&expected), TEN_WITNESS_PIN);
    let grid = WITNESSES
        .iter()
        .map(|(k, cell)| match cell {
            None => format!("\"{k}\", null"),
            Some(h) => format!("\"{k}\", \"{h}\""),
        })
        .collect::<Vec<_>>()
        .join("; ");
    for (db, program) in [
        (
            "probe.duckdb",
            format!("_(k, h ---- {grid}) |> (k, unhex:(h) as v)"),
        ),
        ("main.sqlite", mounted_relation(&grid)),
    ] {
        let digest = expect_ok(
            dql(dir.path(), &adapters, db, &["-f", "hash"], &program),
            db,
        );
        assert_eq!(
            String::from_utf8_lossy(&digest).trim(),
            hex(&expected),
            "{db}"
        );
    }
}

/// The ten witnesses as cells DuckDB computes beneath a SQLite `main`: a
/// row of the mounted fixture carries the witness table, so the statement
/// reads the mount and runs there.
fn mounted_relation(grid: &str) -> String {
    format!("{MOUNTED}dk.probe(*), id = 1, _(k, h ---- {grid}) |> (k, unhex:(h) as v)\n")
}

/// A shim with the adapter's name that counts its starts, then becomes the
/// real adapter: every start is a child, and a child is an engine session.
#[cfg(unix)]
fn counting_adapters(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let shim_dir = dir.join("shim");
    std::fs::create_dir_all(&shim_dir).unwrap();
    let shim = shim_dir.join("dql-fatboy-duckdb");
    std::fs::write(
        &shim,
        format!(
            "#!/bin/sh\necho start >> '{}'\nexec '{}' \"$@\"\n",
            dir.join("starts").display(),
            adapters().join("dql-fatboy-duckdb").display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    shim_dir
}

#[cfg(unix)]
fn starts(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("starts"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

/// `temp_table!` stages its rows in a TEMP table, opens a transaction,
/// inserts into the staging table, creates the object, and reads its
/// receipt from the staging table before COMMIT: the receipt is a result
/// read inside that transaction, of a TEMP object of that session. A later
/// statement then reads the created TEMP table, and its cell crosses as
/// its bytes. One adapter start serves all of it.
#[cfg(unix)]
#[test]
#[ignore = "needs a live DuckDB adapter (DQL_FATBOY_DIR)"]
fn results_are_read_on_the_session_holding_their_temp_objects_and_transaction() {
    let dir = fixture();
    let shim = counting_adapters(dir.path());

    let receipt = expect_ok(
        dql(
            dir.path(),
            &shim,
            "probe.duckdb",
            &["-f", "json"],
            "probe(*) |> temp_table!(snap(*))(*)",
        ),
        "temp_table!",
    );
    let receipt = String::from_utf8_lossy(&receipt);
    assert!(
        receipt.contains("\"operation\": \"temp_table!\"") && receipt.contains("snap"),
        "the receipt read inside the transaction: {receipt}"
    );
    assert_eq!(starts(dir.path()), 1, "one adapter session per run");

    let read = expect_ok(
        dql(
            dir.path(),
            &shim,
            "probe.duckdb",
            &["-f", "raw"],
            "#!dql query-sequence\nprobe(*) |> temp_table!(snap(*))(*)\nsnap(*), id = 1 |> (unhex:(\"0001FF\") as v)\n",
        ),
        "the TEMP table read back",
    );
    assert_eq!(hex(&read), "0001ff");
    assert_eq!(starts(dir.path()), 2, "one adapter session per run");
}
