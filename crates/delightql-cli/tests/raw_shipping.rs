// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! A mid-run `stdout!` set on the console under `-f raw`.
//!
//! The query authors the output stream. Raw emits the present payload
//! bytes by concatenation, adding no framing, separators, escaping, NULL
//! markers or color resets — for a shipped set exactly as for the final
//! result, so NULL and the empty cell both contribute nothing. The other
//! formats keep their own renderings of a shipped set, and a digest stays
//! one machine value with no shipped payload beside it.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// One `dql query` run, its stdout captured, bounded: killed if it has not
/// ended in 60 seconds.
fn dql(dir: &Path, args: &[&str]) -> (bool, Vec<u8>, String) {
    dql_into(dir, args, Stdio::piped())
}

/// One bounded `dql query` run writing its stdout to `stdout`; the bytes
/// are answered only when it is a pipe.
fn dql_into(dir: &Path, args: &[&str], stdout: Stdio) -> (bool, Vec<u8>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dql"))
        .arg("query")
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dql");
    let reader = child.stdout.take().map(|mut out| {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            out.read_to_end(&mut bytes).map(|_| bytes)
        })
    });
    let mut err = child.stderr.take().unwrap();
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
        reader.map_or_else(Vec::new, |reader| reader.join().unwrap().unwrap()),
        errors.join().unwrap().unwrap(),
    )
}

/// A fresh directory holding `t.sqlite`, whose `t` carries the payloads.
fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let conn = rusqlite::Connection::open(dir.path().join("t.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TABLE t(a TEXT, b TEXT);
         INSERT INTO t VALUES
           ('x', CAST(x'610062' AS TEXT)),
           (NULL, ''),
           ('<b>hi</b>', char(27) || '[31mred' || char(27) || '[0m');
         CREATE TABLE bin(p TEXT);
         INSERT INTO bin VALUES (CAST(x'0001ff' AS TEXT)), (CAST(x'c3' AS TEXT));",
    )
    .unwrap();
    dir
}

/// `t`'s present cells, row by row, concatenated: an embedded NUL, NULL
/// and the empty cell (nothing), authored HTML and terminal escapes.
fn payload() -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"x");
    bytes.extend_from_slice(b"a\0b");
    bytes.extend_from_slice(b"<b>hi</b>");
    bytes.extend_from_slice(b"\x1b[31mred\x1b[0m");
    bytes
}

const SHIPPING: &str = "t(*) |> stdout!(*) |> temp_table!(snap(*))(*)";
const UNSHIPPED: &str = "t(*) |> temp_table!(snap(*))(*)";

/// The shipped set is its payload bytes, and then the final result is
/// exactly what raw writes for it without a ship.
#[test]
fn raw_ships_the_present_payload_bytes_and_nothing_else() {
    let shipped = fixture();
    let (ok, stdout, stderr) = dql(shipped.path(), &["--db", "t.sqlite", "-f", "raw", SHIPPING]);
    assert!(ok, "{stderr}");

    let alone = fixture();
    let (ok, receipt, stderr) = dql(alone.path(), &["--db", "t.sqlite", "-f", "raw", UNSHIPPED]);
    assert!(ok, "{stderr}");
    assert!(!receipt.is_empty(), "the final receipt writes its cells");

    let mut expected = payload();
    expected.extend_from_slice(&receipt);
    assert_eq!(stdout, expected);
}

/// A binary payload ships unchanged: `bin` holds TEXT that is not UTF-8.
#[test]
fn raw_ships_a_binary_payload_unchanged() {
    let shipped = fixture();
    let (ok, stdout, stderr) = dql(
        shipped.path(),
        &[
            "--db",
            "t.sqlite",
            "-f",
            "raw",
            "bin(*) |> stdout!(*) |> temp_table!(snap(*))(*)",
        ],
    );
    assert!(ok, "{stderr}");
    let alone = fixture();
    let (ok, receipt, stderr) = dql(
        alone.path(),
        &[
            "--db",
            "t.sqlite",
            "-f",
            "raw",
            "bin(*) |> temp_table!(snap(*))(*)",
        ],
    );
    assert!(ok, "{stderr}");
    let mut expected = vec![0x00, 0x01, 0xff, 0xc3];
    expected.extend_from_slice(&receipt);
    assert_eq!(stdout, expected);
}

/// Raw's final result writes the same payload a ship does.
#[test]
fn the_final_raw_result_is_the_same_payload() {
    let dir = fixture();
    let (ok, stdout, stderr) = dql(dir.path(), &["--db", "t.sqlite", "-f", "raw", "t(*)"]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, payload());
}

/// The record formats still render a shipped set as a display: TSV writes
/// its heading, `\N` for NULL and escaped control bytes, then the final
/// result.
#[test]
fn tsv_still_renders_a_shipped_set_as_a_display() {
    let dir = fixture();
    let (ok, stdout, stderr) = dql(dir.path(), &["--db", "t.sqlite", "-f", "tsv", SHIPPING]);
    assert!(ok, "{stderr}");
    let shipped = "a\tb\n\
                   x\ta\\\\x00b\n\
                   \\N\t\n\
                   <b>hi</b>\t\\\\x1B[31mred\\\\x1B[0m\n";
    let stdout = String::from_utf8(stdout).unwrap();
    assert!(stdout.starts_with(shipped), "{stdout:?}");
    assert!(
        stdout[shipped.len()..].starts_with("success\toperation\ttarget\tcreated\n"),
        "{stdout:?}"
    );
}

/// A digest is one machine value: the shipped set contributes nothing to
/// it, so it equals the digest of the same final result unshipped.
#[test]
fn a_digest_stays_one_value_beside_a_ship() {
    let shipped = fixture();
    let (ok, with_ship, stderr) = dql(
        shipped.path(),
        &["--db", "t.sqlite", "-f", "hash", SHIPPING],
    );
    assert!(ok, "{stderr}");
    let alone = fixture();
    let (ok, without, stderr) = dql(alone.path(), &["--db", "t.sqlite", "-f", "hash", UNSHIPPED]);
    assert!(ok, "{stderr}");
    let line = String::from_utf8(with_ship.clone()).unwrap();
    assert!(
        line.len() == 65
            && line.ends_with('\n')
            && line[..64].chars().all(|c| c.is_ascii_hexdigit()),
        "{line:?}"
    );
    assert_eq!(with_ship, without);

    let (ok, stdout, stderr) = dql(
        shipped.path(),
        &["--db", "t.sqlite", "--to", "hash", "-f", "raw", SHIPPING],
    );
    assert!(!ok, "an inspection executed a ship: {stdout:?}");
    assert!(stdout.is_empty(), "{stdout:?}");
    assert!(stderr.contains("semantic/effect/observation"), "{stderr}");
}

/// A shipped set that cannot be written fails the command, whatever the
/// final result writes. The final result here is one NULL, which raw writes
/// as nothing; a 2000-byte set is too large to buffer, so its write fails
/// directly and no later flush meets the failure. The short set's failure
/// surfaces only at a flush. Writing to a pipe, both succeed with their
/// payload exactly.
#[cfg(target_os = "linux")]
#[test]
fn a_shipped_set_that_cannot_be_written_fails_the_command() {
    let dir = fixture();
    let long = "0".repeat(1999) + "1";
    for (cell, payload) in [
        (r#"printf:("%02000d", 1)"#, long.as_str()),
        (r#""payload""#, "payload"),
    ] {
        let query = format!("_(x ---- {cell}) |> stdout!(*) |> (null as n)");
        let args = ["--db", "t.sqlite", "-f", "raw", query.as_str()];

        let (ok, stdout, stderr) = dql(dir.path(), &args);
        assert!(ok, "{stderr}");
        assert_eq!(stdout, payload.as_bytes());

        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let (ok, _, stderr) = dql_into(dir.path(), &args, Stdio::from(full));
        assert!(
            !ok,
            "a ship that could not be written exited successfully: {cell}"
        );
        assert!(
            stderr.contains("a stdout! set could not be written to the console")
                && stderr.contains("No space left on device"),
            "{cell}: {stderr}"
        );
    }
}
