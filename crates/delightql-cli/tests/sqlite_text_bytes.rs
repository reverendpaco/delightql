// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! SQLite TEXT is the bytes the engine holds, and it need not be UTF-8
//! (`CAST(x'0001ff' AS TEXT)` is TEXT). Read through `dql`, such a cell
//! crosses `-f raw` and `-f hash` as those bytes, wherever it sits in the
//! result, and the session that read it answers the next statement.
//!
//! Expected bytes are the stored cells; expected digests are computed here
//! from the `dql-result-digest/1` preimage law, never captured from a run.

use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// One `dql query` run, bounded: killed if it has not ended in 60 seconds.
fn dql(dir: &Path, args: &[&str], stdin: &str) -> (bool, Vec<u8>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dql"))
        .arg("query")
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dql");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let mut out = child.stdout.take().unwrap();
    let mut err = child.stderr.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        out.read_to_end(&mut bytes).map(|_| bytes)
    });
    let errors = std::thread::spawn(move || {
        let mut text = String::new();
        err.read_to_string(&mut text).map(|_| text)
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("dql {args:?} did not end within 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    (
        status.success(),
        reader.join().unwrap().unwrap(),
        errors.join().unwrap().unwrap(),
    )
}

fn fixture(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("t.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TABLE tt(t TEXT);
         INSERT INTO tt VALUES (CAST(x'0001ff' AS TEXT)), (''), (NULL), ('héllo'),
                               (CAST(x'610062' AS TEXT)), (CAST(x'0001fe' AS TEXT));
         CREATE TABLE deep(n INTEGER, t TEXT);
         WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 2000)
         INSERT INTO deep SELECT n, CASE WHEN n = 1500 THEN CAST(x'c3' AS TEXT) ELSE 'ok' END FROM s;",
    )
    .unwrap();
}

/// The cells of `tt`, in row order.
fn stored() -> Vec<Option<Vec<u8>>> {
    vec![
        Some(vec![0x00, 0x01, 0xff]),
        Some(vec![]),
        None,
        Some("héllo".as_bytes().to_vec()),
        Some(b"a\0b".to_vec()),
        Some(vec![0x00, 0x01, 0xfe]),
    ]
}

/// `dql-result-digest/1` from its law: a present cell framed as its bytes
/// with `\` and `|` escaped by `\`, NULL framed `\N`, each cell closed by
/// `|`; a row digest is SHA-256 of its frames; the data digest is SHA-256
/// of `ROWS:` and the sorted lowercase-hex row digests, each closed by `\n`.
fn law_digest(rows: &[Vec<Option<Vec<u8>>>]) -> String {
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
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
    let mut data = b"ROWS:".to_vec();
    for digest in row_digests {
        data.extend_from_slice(digest.as_bytes());
        data.push(b'\n');
    }
    hex(&Sha256::digest(&data))
}

/// A declared TEXT column: `-f raw` writes every present cell's stored
/// bytes and nothing for NULL; `-f hash` is the law digest of the cells.
#[test]
fn text_that_is_not_utf8_crosses_raw_and_hash_as_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path());

    let (ok, raw, stderr) = dql(dir.path(), &["--db", "t.sqlite", "-f", "raw", "tt(*)"], "");
    assert!(ok, "{stderr}");
    let expected: Vec<u8> = stored().into_iter().flatten().flatten().collect();
    assert_eq!(raw, expected);

    let (ok, hash, stderr) = dql(dir.path(), &["--db", "t.sqlite", "-f", "hash", "tt(*)"], "");
    assert!(ok, "{stderr}");
    let rows: Vec<Vec<Option<Vec<u8>>>> = stored().into_iter().map(|cell| vec![cell]).collect();
    assert_eq!(
        String::from_utf8(hash).unwrap(),
        format!("{}\n", law_digest(&rows))
    );
}

/// An expression column has no declared type: it elects its descriptor
/// from the value, which the relay reads while holding the row back.
#[test]
fn an_undeclared_text_column_crosses_as_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path());
    let (ok, raw, stderr) = dql(
        dir.path(),
        &[
            "--db",
            "t.sqlite",
            "-f",
            "raw",
            r#"_(h ---- "0001FF"; "C3") |> (unhex:(h) ++ "" as t)"#,
        ],
        "",
    );
    assert!(ok, "{stderr}");
    assert_eq!(raw, [0x00, 0x01, 0xff, 0xc3]);
}

/// Row 1500 of a declared TEXT column arrives in the relay's second batch.
#[test]
fn text_past_the_first_batch_crosses_as_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path());
    let (ok, hash, stderr) = dql(
        dir.path(),
        &["--db", "t.sqlite", "-f", "hash", "deep(*)"],
        "",
    );
    assert!(ok, "{stderr}");
    let rows: Vec<Vec<Option<Vec<u8>>>> = (1..=2000)
        .map(|n| {
            let t = if n == 1500 {
                vec![0xc3]
            } else {
                b"ok".to_vec()
            };
            vec![Some(n.to_string().into_bytes()), Some(t)]
        })
        .collect();
    assert_eq!(
        String::from_utf8(hash).unwrap(),
        format!("{}\n", law_digest(&rows))
    );
}

/// One session reads the cells, then answers the next statement.
#[test]
fn the_session_answers_after_reading_text_that_is_not_utf8() {
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path());
    let (ok, raw, stderr) = dql(
        dir.path(),
        &["--db", "t.sqlite", "--sequential", "-f", "raw"],
        "tt(*)\n\ndeep(*)\n\n_(x ---- 7)\n",
    );
    assert!(ok, "{stderr}");
    assert_eq!(raw, b"7");
}
