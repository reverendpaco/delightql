// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! DelightQL source admitted from bytes.
//!
//! One admission, shared by a file, a stream, a relay submission, a C
//! string and a companion cell, and applied before anything parses them.
//! Other readers decode strictly on their own: argv through clap, the line
//! editor, the formatter's reads and the `b64:` literal.

use crate::diagnostic::Parse;

/// `bytes` as DelightQL source text (top-grammar: SOURCE TEXT IS UTF-8).
///
/// Every byte must belong to a well-formed UTF-8 sequence, and nothing is
/// replaced: a malformed input is refused whole. The refusal names `input`
/// and where its first malformed sequence starts — byte offset, line and
/// column — and spells that sequence in hex, never as the bytes themselves.
pub fn text(bytes: Vec<u8>, input: &str) -> Result<String, Parse> {
    String::from_utf8(bytes).map_err(|refused| {
        let bytes = refused.as_bytes();
        let fault = refused.utf8_error();
        let at = fault.valid_up_to();
        let read = std::str::from_utf8(&bytes[..at]).expect("the bytes before the fault are UTF-8");
        let line = read.matches('\n').count() + 1;
        let column = read
            .rsplit('\n')
            .next()
            .map_or(0, |last| last.chars().count())
            + 1;
        let place = format!("byte offset {at} (line {line}, column {column})");
        let message = match fault.error_len() {
            Some(length) => format!(
                "{input} is not UTF-8: {} at {place} is not a UTF-8 sequence; \
                 nothing in it was parsed or run",
                hex(&bytes[at..at + length])
            ),
            None => format!(
                "{input} is not UTF-8: it ends inside the incomplete sequence {} \
                 begun at {place}; nothing in it was parsed or run",
                hex(&bytes[at..])
            ),
        };
        Parse::Encoding { message }
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|byte| format!("0x{byte:02X}"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::text;
    use crate::diagnostic::Parse;

    fn refused(bytes: &[u8]) -> String {
        match text(bytes.to_vec(), "the input") {
            Err(Parse::Encoding { message }) => message,
            other => panic!("{bytes:?} must refuse as an encoding error, got {other:?}"),
        }
    }

    /// Each malformed class refuses, naming the first malformed sequence
    /// and where it starts.
    #[test]
    fn every_malformed_class_refuses_where_it_starts() {
        let cases: [(&[u8], &str); 8] = [
            (b"\x80abc", "0x80 at byte offset 0 (line 1, column 1) is not a UTF-8 sequence"),
            (b"_(x)\xbf", "0xBF at byte offset 4 (line 1, column 5) is not a UTF-8 sequence"),
            (b"ab\xff", "0xFF at byte offset 2 (line 1, column 3) is not a UTF-8 sequence"),
            (b"\xc0\xafx", "0xC0 at byte offset 0 (line 1, column 1) is not a UTF-8 sequence"),
            (b"\xed\xa0\x80", "0xED at byte offset 0 (line 1, column 1) is not a UTF-8 sequence"),
            (b"\xe2\x28\xa1", "0xE2 at byte offset 0 (line 1, column 1) is not a UTF-8 sequence"),
            (
                b"_(x ---- 1)\n_(y ---- \"\xc3\xa9\xff\")",
                "0xFF at byte offset 24 (line 2, column 12) is not a UTF-8 sequence",
            ),
            (
                b"_(x)\n\xe2\x82",
                "it ends inside the incomplete sequence 0xE2 0x82 begun at byte offset 5 (line 2, column 1)",
            ),
        ];
        for (bytes, expected) in cases {
            let message = refused(bytes);
            assert!(message.starts_with("the input is not UTF-8: "), "{message}");
            assert!(message.contains(expected), "{bytes:?}: {message}");
            assert!(
                message.ends_with("nothing in it was parsed or run"),
                "{message}"
            );
        }
    }

    /// Well-formed text is admitted unchanged, whatever its characters: a
    /// written U+FFFD, a NUL and a CRLF are characters like any other.
    #[test]
    fn well_formed_text_is_admitted_unchanged() {
        for admitted in [
            "_(x ---- 1)",
            "_(x ---- \"héllo, 世界 🌍\")",
            "_(x ---- \"\u{FFFD}\")",
            "_(x ---- \"a\0b\")",
            "_(x ---- 1)\r\n",
            "",
        ] {
            assert_eq!(
                text(admitted.as_bytes().to_vec(), "the input").unwrap(),
                admitted
            );
        }
    }

    /// The column counts characters, not bytes: a multibyte character
    /// before the fault is one column.
    #[test]
    fn the_column_counts_characters() {
        let message = refused(
            "é€x"
                .as_bytes()
                .iter()
                .copied()
                .chain([0xfe])
                .collect::<Vec<_>>()
                .as_slice(),
        );
        assert!(
            message.contains("at byte offset 6 (line 1, column 4)"),
            "{message}"
        );
    }
}
