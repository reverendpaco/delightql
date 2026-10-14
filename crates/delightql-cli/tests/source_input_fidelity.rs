// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Bytes read as DelightQL source are admitted only as UTF-8 (top-grammar:
//! SOURCE TEXT IS UTF-8): a file, a stream, a consulted file, a query sent
//! to `dql server`, a companion cell. A malformed sequence refuses the
//! whole input before any of it is parsed, so none of it runs, and nothing
//! is replaced. A value fed to a served call or piped to a session act
//! refuses where it would become an argument (receipt-algebra-law: A
//! LIFTED VALUE IS ITS LITERAL). Every fixture holds real malformed bytes,
//! never a U+FFFD written in valid UTF-8; that character is the control.
//!
//! The witnesses that a refused input ran nothing put the malformed byte
//! inside a string an effect would write, so a decoder that replaced it
//! would have produced a program that runs.

use std::ffi::OsString;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Ran {
    code: Option<i32>,
    stdout: Vec<u8>,
    stderr: String,
}

impl Ran {
    /// The refusal's identity, as the CLI reports it.
    fn identity(&self) -> &str {
        self.stderr
            .split("[delightql-error://")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .unwrap_or_else(|| panic!("a refusal without an identity: {}", self.stderr))
    }

    fn refused(&self, identity: &str) -> &Self {
        assert_eq!(self.code, Some(1), "{}", self.stderr);
        assert_eq!(self.identity(), identity, "{}", self.stderr);
        assert!(self.stdout.is_empty(), "a refusal wrote {:?}", self.stdout);
        self
    }

    fn says(&self, text: &str) -> &Self {
        assert!(
            self.stderr.contains(text),
            "missing {text:?} in: {}",
            self.stderr
        );
        self
    }

    fn ok(&self) -> &Self {
        assert_eq!(self.code, Some(0), "{}", self.stderr);
        self
    }
}

/// Kill `child` if it has not ended by `deadline`.
fn wait_bounded(child: &mut Child, deadline: Instant, what: &str) -> Option<i32> {
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{what} did not end within its bound");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// One `dql` run in `dir`, killed if it has not ended in 60 seconds. Its
/// stdin is `input`, written whole and then closed, or empty and closed.
fn dql(dir: &Path, args: Vec<OsString>, input: Option<&[u8]>) -> Ran {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dql"))
        .args(&args)
        .current_dir(dir)
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dql");
    let writer = input.map(|bytes| {
        let mut stdin = child.stdin.take().unwrap();
        let bytes = bytes.to_vec();
        std::thread::spawn(move || {
            let _ = stdin.write_all(&bytes);
        })
    });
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
    let code = wait_bounded(
        &mut child,
        Instant::now() + Duration::from_secs(60),
        &format!("dql {args:?}"),
    );
    if let Some(writer) = writer {
        writer.join().unwrap();
    }
    Ran {
        code,
        stdout: reader.join().unwrap().unwrap(),
        stderr: errors.join().unwrap().unwrap(),
    }
}

fn args(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

/// A database holding `t(x TEXT)`, empty.
fn table(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE t(x TEXT);")
        .unwrap();
    path
}

fn rows_of(path: &Path) -> Vec<Vec<u8>> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT CAST(x AS BLOB) FROM t ORDER BY rowid")
        .unwrap();
    let rows = statement
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    rows
}

fn with(prefix: &[u8], inside: &[u8], suffix: &[u8]) -> Vec<u8> {
    [prefix, inside, suffix].concat()
}

const ENCODING: &str = "parse/encoding";
const BINDING: &str = "semantic/directive/binding/value";

/// Each malformed class, and where the admission says its first malformed
/// sequence starts.
fn malformed() -> Vec<(Vec<u8>, &'static str)> {
    vec![
        (
            b"_(x ---- \"a\x80b\")".to_vec(),
            "0x80 at byte offset 11 (line 1, column 12) is not a UTF-8 sequence",
        ),
        (
            b"_(x ---- 1)\n\xe2\x82".to_vec(),
            "it ends inside the incomplete sequence 0xE2 0x82 begun at byte offset 12 (line 2, column 1)",
        ),
        (
            b"_(x ---- \"\xe2\x82b\")".to_vec(),
            "0xE2 0x82 at byte offset 10 (line 1, column 11) is not a UTF-8 sequence",
        ),
        (
            b"\xff_(x ---- 1)".to_vec(),
            "0xFF at byte offset 0 (line 1, column 1) is not a UTF-8 sequence",
        ),
        (
            b"_(x ---- \"\xc3\xa9\xfe\")".to_vec(),
            "0xFE at byte offset 12 (line 1, column 12) is not a UTF-8 sequence",
        ),
        (
            b"_(x ---- 1)\n\xc0\xaf".to_vec(),
            "0xC0 at byte offset 12 (line 2, column 1) is not a UTF-8 sequence",
        ),
    ]
}

/// Every malformed class refuses whole from a file, from `--file -` and
/// from piped stdin, naming the input and where the sequence starts.
#[test]
fn every_malformed_class_refuses_from_a_file_and_from_standard_input() {
    let dir = tempfile::tempdir().unwrap();
    for (bytes, at) in malformed() {
        std::fs::write(dir.path().join("q.dql"), &bytes).unwrap();
        dql(dir.path(), args(&["query", "--file", "q.dql"]), None)
            .refused(ENCODING)
            .says(&format!("--file 'q.dql' is not UTF-8: {at}"))
            .says("nothing in it was parsed or run");
        dql(dir.path(), args(&["query", "--file", "-"]), Some(&bytes))
            .refused(ENCODING)
            .says(&format!("standard input is not UTF-8: {at}"));
        dql(dir.path(), args(&["query"]), Some(&bytes))
            .refused(ENCODING)
            .says(&format!("standard input is not UTF-8: {at}"));
    }
    std::fs::write(dir.path().join("q.dql"), b"_(x ---- \"\xff\")").unwrap();
    let json = dql(
        dir.path(),
        args(&["--error-format", "json", "query", "--file", "q.dql"]),
        None,
    );
    assert_eq!(json.code, Some(1));
    assert!(
        json.stderr
            .contains("\"uri\": \"delightql-error://parse/encoding\""),
        "{}",
        json.stderr
    );
}

/// A refused input runs nothing: not the statement whose string holds the
/// malformed byte, and not the complete, valid statement before it in a
/// sequence. The same programs written in valid UTF-8 run.
#[test]
fn a_refused_program_runs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let insert = |inside: &[u8]| with(b"_(x @ \"a", inside, b"b\") |> insert!(t(*))(*)\n");
    let sequence = |inside: &[u8]| {
        [
            &b"#!dql query-sequence\n_(x @ \"first\") |> insert!(t(*))(*)\n"[..],
            &insert(inside),
        ]
        .concat()
    };
    for (n, program) in [
        insert(b"\xff"),
        insert(b"\xe2\x82"),
        sequence(b"\xff"),
        sequence(b"\x80"),
    ]
    .into_iter()
    .enumerate()
    {
        let db = table(dir.path(), &format!("refused{n}.sqlite"));
        let db = db.to_str().unwrap();
        std::fs::write(dir.path().join("p.dql"), &program).unwrap();
        dql(
            dir.path(),
            args(&["query", "--db", db, "--file", "p.dql"]),
            None,
        )
        .refused(ENCODING);
        dql(
            dir.path(),
            args(&["query", "--db", db, "--file", "-"]),
            Some(&program),
        )
        .refused(ENCODING);
        dql(dir.path(), args(&["query", "--db", db]), Some(&program)).refused(ENCODING);
        let mut argv = args(&["query", "--db", db]);
        argv.push(OsString::from_vec(insert(b"\xff")));
        let refused = dql(dir.path(), argv, None);
        assert_eq!(refused.code, Some(2), "{}", refused.stderr);
        assert!(
            refused.stderr.contains("invalid UTF-8"),
            "{}",
            refused.stderr
        );
        assert!(rows_of(Path::new(db)).is_empty(), "program {n} ran");
    }
    let db = table(dir.path(), "admitted.sqlite");
    let db = db.to_str().unwrap();
    std::fs::write(dir.path().join("p.dql"), sequence("\u{FFFD}".as_bytes())).unwrap();
    dql(
        dir.path(),
        args(&["query", "--db", db, "--file", "p.dql"]),
        None,
    )
    .ok();
    assert_eq!(
        rows_of(Path::new(db)),
        [b"first".to_vec(), "a\u{FFFD}b".as_bytes().to_vec()]
    );
}

/// The program is admitted whole, wherever the reads that gather it end: a
/// character split across a read boundary is one character, and a
/// malformed sequence there refuses at its own offset.
#[test]
fn a_sequence_across_a_read_boundary_is_judged_whole() {
    let dir = tempfile::tempdir().unwrap();
    for boundary in [8192usize, 65536] {
        let start = boundary - 1;
        let program = |sequence: &[u8]| {
            let mut bytes = b"_(x ---- \"".to_vec();
            bytes.resize(start, b'a');
            bytes.extend_from_slice(sequence);
            bytes.extend_from_slice(b"\")");
            bytes
        };
        let ran = dql(
            dir.path(),
            args(&["query", "-f", "raw"]),
            Some(&program("€".as_bytes())),
        );
        ran.ok();
        assert!(ran.stdout.ends_with("a€".as_bytes()), "{boundary}");
        dql(
            dir.path(),
            args(&["query", "-f", "raw"]),
            Some(&program(b"\xe2\x82x")),
        )
        .refused(ENCODING)
        .says(&format!(
            "0xE2 0x82 at byte offset {start} (line 1, column {boundary}) is not a UTF-8 sequence"
        ));
        std::fs::write(dir.path().join("big.dql"), program(b"\xe2\x82x")).unwrap();
        dql(dir.path(), args(&["query", "--file", "big.dql"]), None)
            .refused(ENCODING)
            .says(&format!("at byte offset {start}"));
    }
}

/// What admission does not refuse: ASCII, any well-formed character, a
/// written U+FFFD. Valid UTF-8 that is not DelightQL reaches the parser,
/// which refuses it as syntax; so does a NUL, a character the grammar does
/// not admit, and nothing is cut off at it.
#[test]
fn well_formed_text_reaches_the_parser() {
    let dir = tempfile::tempdir().unwrap();
    for text in [
        "_(x ---- \"plain\")",
        "_(x ---- \"héllo, 世界 🌍\")",
        "_(x ---- \"a\u{FFFD}b\")",
    ] {
        let ran = dql(
            dir.path(),
            args(&["query", "-f", "raw"]),
            Some(text.as_bytes()),
        );
        ran.ok();
        let inner = text.split('"').nth(1).unwrap();
        assert_eq!(ran.stdout, inner.as_bytes());
    }
    dql(
        dir.path(),
        args(&["query"]),
        Some("_(x ---- \"é\") |> (".as_bytes()),
    )
    .refused("parse/general");
    dql(dir.path(), args(&["query"]), Some(b"_(x ---- \"a\0b\")")).refused("parse/general");
    dql(dir.path(), args(&["query"]), Some(b"_(x ---- 1)\0garbage"))
        .refused("parse/general")
        .says("garbage");
}

/// consult!, reconsult!, run! and consult_tree! read their files through
/// one admission. A malformed file refuses before its liminal space runs
/// (its `mount_new!` creates nothing), and reconsult! keeps what stood.
#[test]
fn a_consulted_file_that_is_not_utf8_refuses_before_its_liminal_space_runs() {
    let dir = tempfile::tempdir().unwrap();
    let here = dir.path().to_str().unwrap();
    let library = |made: &str, value: &[u8]| {
        with(
            format!("?- mount_new!(\"{here}/{made}.sqlite\", \"{made}\")(*)\nv(*) :- _(x ---- \"")
                .as_bytes(),
            value,
            b"\")\n",
        )
    };
    std::fs::write(dir.path().join("bad.dql"), library("made", b"a\xffb")).unwrap();
    std::fs::write(
        dir.path().join("good.dql"),
        library("made_good", "a\u{FFFD}b".as_bytes()),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("script.dql"),
        b"main!(*) :- _(x ---- \"a\xffb\")\n",
    )
    .unwrap();
    std::fs::create_dir(dir.path().join("tree")).unwrap();
    std::fs::write(
        dir.path().join("tree/one.dql"),
        b"w(*) :- _(x ---- \"\xc3\")\n",
    )
    .unwrap();

    dql(
        dir.path(),
        args(&["query", &format!("consult!(\"{here}/bad.dql\", \"rl\")(*)")]),
        None,
    )
    .refused(ENCODING)
    .says(&format!(
        "consult!() file '{here}/bad.dql' is not UTF-8: 0xFF at byte offset"
    ));
    assert!(
        !dir.path().join("made.sqlite").exists(),
        "the liminal space ran"
    );
    dql(
        dir.path(),
        args(&["query", &format!("run!(\"{here}/script.dql\")(*)")]),
        None,
    )
    .refused(ENCODING)
    .says(&format!(
        "'{here}/script.dql' is not UTF-8: 0xFF at byte offset 23 (line 1, column 24)"
    ));
    dql(
        dir.path(),
        args(&[
            "query",
            &format!("consult_tree!(\"{here}/tree\", \"t\")(*)"),
        ]),
        None,
    )
    .refused(ENCODING)
    .says(&format!(
        "'{here}/tree/one.dql' is not UTF-8: 0xC3 at byte offset 18 (line 1, column 19)"
    ));

    std::fs::write(dir.path().join("plain.dql"), "v(*) :- _(x ---- \"ok\")\n").unwrap();
    let reconsult = format!(
        "#!dql query-sequence\nconsult!(\"{here}/plain.dql\", \"rl\")(*)\n\
         reconsult!(\"rl\", \"{here}/bad.dql\")(*)\n"
    );
    std::fs::write(dir.path().join("re.dql"), &reconsult).unwrap();
    dql(dir.path(), args(&["query", "--file", "re.dql"]), None)
        .refused(ENCODING)
        .says(&format!("reconsult!() file '{here}/bad.dql' is not UTF-8"));
    assert!(
        !dir.path().join("made.sqlite").exists(),
        "the liminal space ran"
    );

    let admitted =
        format!("#!dql query-sequence\nconsult!(\"{here}/good.dql\", \"rl\")(*)\nrl.v(*)\n");
    std::fs::write(dir.path().join("admitted.dql"), admitted).unwrap();
    let ran = dql(
        dir.path(),
        args(&["query", "-f", "raw", "--file", "admitted.dql"]),
        None,
    );
    ran.ok();
    assert!(
        ran.stdout.ends_with("a\u{FFFD}b".as_bytes()),
        "{:?}",
        ran.stdout
    );
    assert!(
        dir.path().join("made_good.sqlite").exists(),
        "the admitted control ran"
    );
}

/// Fixture for the fed roads: stored TEXT whose bytes are not UTF-8, the
/// same program in valid UTF-8 with a written U+FFFD, and non-ASCII text.
fn fed_fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    rusqlite::Connection::open(dir.path().join("f.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE f_bad(stage, source);  INSERT INTO f_bad VALUES ('sql', CAST(x'5f2878202d2d2d2d2022ff2229' AS TEXT));
             CREATE TABLE f_fffd(stage, source); INSERT INTO f_fffd VALUES ('sql', CAST(x'5f2878202d2d2d2d2022efbfbd2229' AS TEXT));
             CREATE TABLE f_ok(stage, source);   INSERT INTO f_ok VALUES ('sql', '_(x ---- \"é\")');",
        )
        .unwrap();
    dir
}

fn compiled(dir: &Path, relation: &str) -> Ran {
    dql(
        dir,
        args(&[
            "query",
            "--db",
            "f.sqlite",
            "-f",
            "tsv",
            &format!("{relation} |> sys::execution.compile(*) |> (representation, error)"),
        ]),
        None,
    )
}

/// A fed `source` is admitted from the bytes the engine stored: TEXT that
/// is not UTF-8 refuses at the feed, naming the call, row and column,
/// stored or computed, and is never compiled as a replacement. Well-formed
/// text compiles as written, and the same stored bytes still cross a raw
/// read unchanged — a result payload need not be UTF-8.
#[test]
fn fed_source_that_is_not_utf8_refuses_at_the_feed() {
    let dir = fed_fixture();
    for relation in [
        "f_bad(*)",
        r#"_(stage, h ---- "sql", "5f28ff29") |> (stage, unhex:(h) ++ "" as source)"#,
    ] {
        compiled(dir.path(), relation).refused(BINDING).says(
            "sys::execution.compile received text that is not UTF-8 at row 1, column source of its fed relation",
        );
    }
    let ran = compiled(dir.path(), "f_fffd(*)");
    ran.ok();
    assert_eq!(
        String::from_utf8(ran.stdout.clone()).unwrap(),
        "representation\terror\nSELECT '\u{FFFD}' AS x\t\\N\n"
    );
    let ran = compiled(dir.path(), "f_ok(*)");
    ran.ok();
    assert!(String::from_utf8(ran.stdout.clone())
        .unwrap()
        .contains("SELECT 'é' AS x"));
    let raw = dql(
        dir.path(),
        args(&[
            "query",
            "--db",
            "f.sqlite",
            "-f",
            "raw",
            "f_bad(*) |> (source)",
        ]),
        None,
    );
    raw.ok();
    assert_eq!(raw.stdout, b"_(x ---- \"\xff\")");
}

/// A relation piped to a session act reaches it as its arguments: a cell
/// whose bytes are not UTF-8 refuses there and never names another file.
/// The file a replacement would name exists, and is not consulted.
#[test]
fn a_piped_argument_that_is_not_utf8_refuses_at_the_act() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a\u{FFFD}b.dql"), "v(*) :- _(x ---- 1)\n").unwrap();
    let piped = |hex: &str| {
        format!(r#"_(p, n ---- "x", "ns") |> (unhex:("{hex}") ++ "" as p, n) |> consult!(*)"#)
    };
    dql(dir.path(), args(&["query", &piped("61ff622e64716c")]), None)
        .refused(BINDING)
        .says("consult! received a value whose bytes are not UTF-8 at row 1, column p of its piped relation");
    dql(
        dir.path(),
        args(&["query", &piped("61efbfbd622e64716c")]),
        None,
    )
    .ok();
}

/// Companion constraint and default cells are companion-sigil source: a
/// stored cell that is not UTF-8 refuses under `parse/encoding`, naming the
/// companion, row and column, before imprint! creates anything. A NULL
/// default cell is the literal `null`, the same default the source text
/// `null` makes, never a spelling of itself; no literal spells a BLOB, so a
/// BLOB default refuses. Well-formed cells, a written U+FFFD included,
/// imprint as written.
#[test]
fn a_companion_cell_is_admitted_as_source() {
    let dir = tempfile::tempdir().unwrap();
    // Each cell is stored in `k`, so its class and bytes are the engine's.
    let imprint = |name: &str, constraint: &str, default: &str| -> (Ran, PathBuf) {
        let db = dir.path().join(format!("{name}.sqlite"));
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE k(c TEXT, h TEXT, d);
                 INSERT INTO k VALUES ('name', CAST(x'{constraint}' AS TEXT), {default});"
            ))
            .unwrap();
        let library = "(~~ddl:\"_internal\"\n\
             schema(entity, name, type, ordinal) :-\n  \
               _(entity, name, type, ordinal @ \"ok\", \"name\", \"TEXT\", 1; \"m\", \"name\", \"TEXT\", 1)\n\
             constraints(\"m\" as entity, column, constraint, constraint_name) :-\n  \
               k(c, h, d) |> (c as `column`, h as `constraint`, \"ck_name\" as constraint_name)\n\
             defaults(\"m\" as entity, column, default_val) :-\n  \
               k(c, h, d) |> (c as `column`, d as default_val)\n\
             ~~)\n";
        std::fs::write(dir.path().join(format!("{name}.dql")), library).unwrap();
        let program = format!(
            "#!dql query-sequence\nconsult!(\"{name}.dql\", \"lib::{name}\")(*)\nimprint!(\"lib::{name}\", \"main\")(*)\n"
        );
        std::fs::write(dir.path().join(format!("{name}-q.dql")), program).unwrap();
        let ran = dql(
            dir.path(),
            args(&[
                "query",
                "--db",
                db.to_str().unwrap(),
                "--file",
                &format!("{name}-q.dql"),
            ]),
            None,
        );
        (ran, db)
    };
    let tables = |db: &Path| -> Vec<String> {
        let conn = rusqlite::Connection::open(db).unwrap();
        let mut statement = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('ok', 'm') ORDER BY name")
            .unwrap();
        let names = statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        names
    };
    // `@ != "a"` and `@ != "a\u{FFFD}b"`, as stored bytes.
    let (valid, fffd) = ("4020213d20226122", "4020213d202261efbfbd6222");

    // `@ != "a\xffb"`
    let (ran, db) = imprint("constraint", "4020213d202261ff6222", "'0'");
    ran.refused(ENCODING).says(
        "companion rule 'lib::constraint::_internal.constraints', row 1, column 'constraint' is not UTF-8: \
         0xFF at byte offset 7 (line 1, column 8)",
    );
    assert!(tables(&db).is_empty(), "imprint! created {:?}", tables(&db));

    // `"a\xffb"`
    let (ran, db) = imprint("default", valid, "CAST(x'2261ff6222' AS TEXT)");
    ran.refused(ENCODING).says(
        "companion rule 'lib::default::_internal.defaults', row 1, column 'default_val' is not UTF-8: \
         0xFF at byte offset 2 (line 1, column 3)",
    );
    assert!(tables(&db).is_empty());

    let (ran, db) = imprint("blob", valid, "x'00ff'");
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    ran.says("'default_val' is a BLOB, which spells no default");
    assert!(!ran.stderr.contains("Blob("), "{}", ran.stderr);
    assert!(tables(&db).is_empty());

    // The default each cell imprints, and what a row inserted without the
    // column receives. A NULL cell and the source text `null` both make the
    // NULL default; the string literal `"null"` makes that text.
    let defaulted = |db: &Path| -> (String, String, String) {
        let conn = rusqlite::Connection::open(db).unwrap();
        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'm'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.execute("INSERT INTO m DEFAULT VALUES", []).unwrap();
        let (class, quoted) = conn
            .query_row("SELECT typeof(name), quote(name) FROM m", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        (sql, class, quoted)
    };
    for (name, default, clause, class, quoted) in [
        ("null", "NULL", "DEFAULT NULL", "null", "NULL"),
        ("null_source", "'null'", "DEFAULT NULL", "null", "NULL"),
        (
            "null_text",
            "'\"null\"'",
            "DEFAULT 'null'",
            "text",
            "'null'",
        ),
    ] {
        let (ran, db) = imprint(name, valid, default);
        ran.ok();
        let (sql, stored, value) = defaulted(&db);
        assert!(sql.contains(clause), "{name}: {sql}");
        assert!(!sql.contains("Null"), "{name}: {sql}");
        assert_eq!(
            (stored.as_str(), value.as_str()),
            (class, quoted),
            "{name}: {sql}"
        );
    }

    // `"é"`
    let (ran, db) = imprint("good", fffd, "CAST(x'22c3a922' AS TEXT)");
    ran.ok();
    assert_eq!(tables(&db), ["m", "ok"]);
    let sql: String = rusqlite::Connection::open(&db)
        .unwrap()
        .query_row(
            "SELECT sql FROM sqlite_master WHERE name = 'm'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        sql.contains("'a\u{FFFD}b'") && sql.contains("DEFAULT 'é'"),
        "{sql}"
    );
}

/// `dql server` admits each query term as source: a malformed sequence
/// refuses that term under `parse/encoding` and runs none of it, the
/// connection answers on, and a result's bytes — here TEXT that is not
/// UTF-8 — still cross the relay exactly.
#[test]
fn a_server_query_that_is_not_utf8_refuses_and_runs_nothing() {
    use delightql_protocol::socket::SocketTransport;
    use delightql_protocol::{
        Client, FetchResponse, Orientation, Projection, QueryResponse, VersionResult,
    };

    let dir = tempfile::tempdir().unwrap();
    let db = table(dir.path(), "s.sqlite");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE raw(b TEXT); INSERT INTO raw VALUES (CAST(x'00ff61' AS TEXT));",
        )
        .unwrap();
    let socket = dir.path().join("s.sock");
    let mut server = Command::new(env!("CARGO_BIN_EXE_dql"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "server",
            "--workers",
            "1",
            "--idle-timeout",
            "60",
            "--socket",
        ])
        .arg(&socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn dql server");
    struct Stop(Child);
    impl Drop for Stop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let stream = loop {
        if let Ok(stream) = std::os::unix::net::UnixStream::connect(&socket) {
            break stream;
        }
        if let Some(status) = server.try_wait().unwrap() {
            panic!("dql server exited before listening: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "dql server did not listen within 30 seconds"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    let server = Stop(server);
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut session = match Client::new(SocketTransport::new(stream))
        .version(
            1_000_000,
            delightql_protocol::PROTOCOL_VERSION.to_vec(),
            300_000,
            vec![Orientation::Rows],
        )
        .expect("version")
    {
        VersionResult::Accepted(session) => session,
        VersionResult::Rejected(error) => panic!("version rejected: {}", error.message_str()),
    };
    let rows = session.agreed_orientation(Orientation::Rows).unwrap();
    let mut run = |text: Vec<u8>| -> Result<Vec<Vec<Option<Vec<u8>>>>, (String, String)> {
        match session.query(text).expect("query") {
            QueryResponse::Error(error) => Err((
                String::from_utf8_lossy(error.identity()).into_owned(),
                String::from_utf8_lossy(error.message()).into_owned(),
            )),
            QueryResponse::Header { handle, .. } => {
                let mut all = Vec::new();
                loop {
                    match session
                        .fetch(&handle, Projection::All, 1000, rows)
                        .expect("fetch")
                    {
                        FetchResponse::Data { cells } => all.extend(cells),
                        FetchResponse::End => break,
                        FetchResponse::Error(error) => {
                            panic!("{}", String::from_utf8_lossy(error.message()))
                        }
                    }
                }
                let _ = session.close(handle);
                Ok(all)
            }
        }
    };
    let wrapped = delightql_cst::prompt_wrap("_(x @ \"aMARKb\") |> insert!(t(*))(*)")
        .into_owned()
        .into_bytes();
    let at = wrapped.windows(4).position(|w| w == b"MARK").unwrap();
    for malformed in [&b"\xff"[..], b"\xe2\x82", b"\x80"] {
        let text = with(&wrapped[..at], malformed, &wrapped[at + 4..]);
        let (identity, message) = run(text).expect_err("a malformed query must refuse");
        assert_eq!(identity, "delightql-error://parse/encoding", "{message}");
        assert!(
            message.contains(&format!(
                "the submitted query is not UTF-8: 0x{:02X}",
                malformed[0]
            )) && message.contains(&format!("byte offset {at}")),
            "{message}"
        );
    }
    let read = |text: &str| delightql_cst::prompt_wrap(text).into_owned().into_bytes();
    assert_eq!(
        run(read("t(*)")).unwrap(),
        Vec::<Vec<Option<Vec<u8>>>>::new(),
        "a refused term ran"
    );
    assert_eq!(
        run(read("raw(*)")).unwrap(),
        vec![vec![Some(vec![0x00, 0xff, 0x61])]]
    );
    run(with(
        &wrapped[..at],
        "\u{FFFD}".as_bytes(),
        &wrapped[at + 4..],
    ))
    .expect("a written U+FFFD is text");
    drop(server);
    assert_eq!(rows_of(&db), ["a\u{FFFD}b".as_bytes().to_vec()]);
}
