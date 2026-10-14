// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The notation of a replay script's `keys` block: what a person typed,
//! key by key, in Emacs `kbd` spelling. The driver is the one authority
//! for the bytes a token sends.
//!
//! Tokens are separated by spaces; the lines of a block are one sequence.
//!
//! | Token | Bytes |
//! |---|---|
//! | one character | that character, UTF-8 |
//! | `SPC` `RET` `TAB` `DEL` | space, CR, HT, DEL |
//! | `TAB^` | HT, declared to meta-ize: it ends the readline |
//! | `C-a` … `C-y` | the control character (`C-h` is backspace, `C-m` is CR) |
//! | `M-a` … `M-z`, `M-0` … `M-9` | ESC, then the character |
//! | `M-RET` | ESC CR: a line break inside the line |
//! | `LEFT` `RIGHT` `UP` `DOWN` `HOME` `END` | the xterm cursor sequences |
//! | `"…"` | the characters between the quotes, typed one by one; a `"`
//! always opens one, so a literal quote is `"\""` |
//! | `PASTE{…}` | a bracketed paste of the text between the braces |
//!
//! Inside `"…"` and `PASTE{…}` a backslash escapes `\\`, `\"` and `\}`;
//! a paste also takes `\n` (a line break) and `\t`. Anything else is a
//! parse error, never a guess: an unknown word, any other backslash, an
//! unterminated or empty run, a control character in a run, text glued
//! to a closing quote or brace.
//!
//! There is no bare `ESC`: the editor reads ESC together with the key
//! after it as one meta sequence, so `ESC RET` would send `M-RET` while
//! reading as two keys. `C-z` is refused because the editor answers it
//! by suspending the process under test, and `M-[`/`M-O` because they
//! open a cursor sequence.
//!
//! `RET`, `C-m`, `C-j` and `C-c` end a readline: the editor accepts or
//! abandons its line. So does a TAB that meta-izes the well-formed prefix
//! left of the cursor, which only the parser can tell from one that
//! completes: a trace says which it means, `TAB^` or `TAB`, and a wrong
//! word shows as a readline that never ends or a ledger that differs. A
//! block is cut after each of them, so the driver can wait for the next
//! prompt before typing on.

/// One stretch of typing: the bytes, and whether its last key ends the
/// readline it was typed into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySegment {
    pub bytes: Vec<u8>,
    pub ends_readline: bool,
}

const PASTE_OPEN: &str = "PASTE{";

/// Parse a block body into segments, cut after every readline-ending key.
pub fn parse_keys(body: &str) -> Result<Vec<KeySegment>, String> {
    let mut segments = Vec::new();
    let mut bytes = Vec::new();
    for (n, line) in body.lines().enumerate() {
        for key in tokens(line).map_err(|e| format!("keys line {}: {e}", n + 1))? {
            bytes.extend_from_slice(&key.bytes);
            if key.ends_readline {
                segments.push(KeySegment {
                    bytes: std::mem::take(&mut bytes),
                    ends_readline: true,
                });
            }
        }
    }
    if !bytes.is_empty() {
        segments.push(KeySegment {
            bytes,
            ends_readline: false,
        });
    }
    Ok(segments)
}

struct Key {
    bytes: Vec<u8>,
    ends_readline: bool,
}

impl Key {
    fn plain(bytes: impl Into<Vec<u8>>) -> Key {
        Key {
            bytes: bytes.into(),
            ends_readline: false,
        }
    }
}

fn tokens(line: &str) -> Result<Vec<Key>, String> {
    let mut keys = Vec::new();
    let mut rest = line;
    loop {
        rest = rest.trim_start_matches(' ');
        if rest.is_empty() {
            return Ok(keys);
        }
        let (key, after) = if let Some(inner) = rest.strip_prefix(PASTE_OPEN) {
            let (text, after) = delimited(inner, '}', true)?;
            let mut bytes = b"\x1b[200~".to_vec();
            bytes.extend_from_slice(text.as_bytes());
            bytes.extend_from_slice(b"\x1b[201~");
            (Key::plain(bytes), after)
        } else if let Some(inner) = rest.strip_prefix('"') {
            let (text, after) = delimited(inner, '"', false)?;
            (Key::plain(text.into_bytes()), after)
        } else {
            let end = rest.find(' ').unwrap_or(rest.len());
            (word(&rest[..end])?, &rest[end..])
        };
        if !after.is_empty() && !after.starts_with(' ') {
            return Err(format!("text glued to the end of a run: '{after}'"));
        }
        keys.push(key);
        rest = after;
    }
}

/// The text of a run up to its closing delimiter, unescaped, and what
/// follows the delimiter.
fn delimited(text: &str, close: char, paste: bool) -> Result<(String, &str), String> {
    let what = if paste { "paste" } else { "quoted run" };
    let mut out = String::new();
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next().map(|(_, e)| e) {
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('}') => out.push('}'),
                Some('n') if paste => out.push('\n'),
                Some('t') if paste => out.push('\t'),
                Some(e) => return Err(format!("unknown escape '\\{e}' in a {what}")),
                None => return Err(format!("unterminated {what}")),
            },
            c if c == close => {
                if out.is_empty() {
                    return Err(format!("empty {what}"));
                }
                return Ok((out, &text[i + c.len_utf8()..]));
            }
            c if c.is_control() => {
                return Err(format!(
                    "control character {c:?} in a {what}; spell it as a key"
                ))
            }
            c => out.push(c),
        }
    }
    Err(format!("unterminated {what}"))
}

fn word(word: &str) -> Result<Key, String> {
    let mut chars = word.chars();
    if let (Some(c), None) = (chars.next(), chars.next()) {
        if c.is_control() {
            return Err(format!("control character {c:?}; spell it as a key"));
        }
        return Ok(Key::plain(c.to_string().into_bytes()));
    }
    let named: Option<&[u8]> = match word {
        "SPC" => Some(b" "),
        "TAB" => Some(b"\t"),
        "DEL" => Some(b"\x7f"),
        "LEFT" => Some(b"\x1b[D"),
        "RIGHT" => Some(b"\x1b[C"),
        "UP" => Some(b"\x1b[A"),
        "DOWN" => Some(b"\x1b[B"),
        "HOME" => Some(b"\x1b[H"),
        "END" => Some(b"\x1b[F"),
        "M-RET" => Some(b"\x1b\r"),
        "RET" => {
            return Ok(Key {
                bytes: b"\r".to_vec(),
                ends_readline: true,
            })
        }
        "TAB^" => {
            return Ok(Key {
                bytes: b"\t".to_vec(),
                ends_readline: true,
            })
        }
        "ESC" => {
            return Err(
                "a bare ESC is read with the next key as one meta sequence; spell M-<key>"
                    .to_string(),
            )
        }
        _ => None,
    };
    if let Some(bytes) = named {
        return Ok(Key::plain(bytes));
    }
    if let Some(c) = single(word.strip_prefix("C-")) {
        if !c.is_ascii_lowercase() {
            return Err(format!("unknown key '{word}': C- takes a lowercase letter"));
        }
        if c == 'z' {
            return Err("C-z suspends the process under test".to_string());
        }
        return Ok(Key {
            bytes: vec![c as u8 & 0x1f],
            ends_readline: matches!(c, 'm' | 'j' | 'c'),
        });
    }
    if let Some(c) = single(word.strip_prefix("M-")) {
        if !(c.is_ascii_lowercase() || c.is_ascii_digit()) {
            return Err(format!(
                "unknown key '{word}': M- takes a lowercase letter or a digit"
            ));
        }
        return Ok(Key::plain(vec![0x1b, c as u8]));
    }
    Err(format!("unknown key '{word}'"))
}

fn single(text: Option<&str>) -> Option<char> {
    let mut chars = text?.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) => Some(c),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(body: &str) -> Vec<u8> {
        parse_keys(body)
            .unwrap()
            .into_iter()
            .flat_map(|s| s.bytes)
            .collect()
    }

    #[test]
    fn keys_spell_their_bytes() {
        assert_eq!(bytes("u s e r s ( * ) RET"), b"users(*)\r");
        assert_eq!(
            bytes("a SPC b C-a C-e C-h DEL C-k"),
            b"a b\x01\x05\x08\x7f\x0b"
        );
        assert_eq!(
            bytes("LEFT RIGHT HOME END UP DOWN"),
            b"\x1b[D\x1b[C\x1b[H\x1b[F\x1b[A\x1b[B"
        );
        assert_eq!(bytes("M-RET M-b M-1 TAB"), b"\x1b\r\x1bb\x1b1\t");
        assert_eq!(bytes("\"a b\" ∂"), "a b∂".as_bytes());
        assert_eq!(bytes("\"  |> x\""), b"  |> x", "a run may open with spaces");
        assert_eq!(
            bytes("\"\\\"\" \\"),
            b"\"\\",
            "a quote is escaped; a lone backslash is a character"
        );
        assert_eq!(
            bytes("PASTE{x(*)\\n  |> (a)\\}\\\\}"),
            b"\x1b[200~x(*)\n  |> (a)}\\\x1b[201~"
        );
    }

    #[test]
    fn a_block_is_cut_after_each_readline_ending_key() {
        let segments = parse_keys("a RET\nb C-c c C-m d C-j x TAB^ e").unwrap();
        let shape: Vec<(Vec<u8>, bool)> = segments
            .into_iter()
            .map(|s| (s.bytes, s.ends_readline))
            .collect();
        assert_eq!(
            shape,
            vec![
                (b"a\r".to_vec(), true),
                (b"b\x03".to_vec(), true),
                (b"c\r".to_vec(), true),
                (b"d\n".to_vec(), true),
                (b"x\t".to_vec(), true),
                (b"e".to_vec(), false),
            ]
        );
        assert!(parse_keys("M-RET")
            .unwrap()
            .iter()
            .all(|s| !s.ends_readline));
    }

    #[test]
    fn malformed_keys_are_refused() {
        for bad in [
            "users",
            "ESC",
            "C-z",
            "C-A",
            "M-[",
            "M-O",
            "\"unterminated",
            "\"",
            "\"\"",
            "PASTE{}",
            "PASTE{open",
            "\"ab\"c",
            "PASTE{a}b",
            "\"a\\nb\"",
            "\"a\\qb\"",
            "PASTE{a\\rb}",
            "a\tb",
        ] {
            assert!(parse_keys(bad).is_err(), "{bad:?} must be refused");
        }
    }
}
