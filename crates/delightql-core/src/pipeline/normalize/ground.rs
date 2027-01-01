// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! The self-denoting nullaries: literals and mentions.
//!
//! A ground term is semantically a nullary functor, which is why every ground
//! position is a future mention-grounding position and why literals MINT
//! rather than publish. One decoder serves every position that admits one — an
//! expression, a defining head, an anonymous-table cell, a fact datum, a match
//! arm — so `b64:`, triple quotes, digit separators, radix prefixes and the
//! symbol extent rule cannot mean one thing in a body and another in a head.

use super::Normalizer;
use crate::error::Result;
use crate::pipeline::asts::core::{
    AuthoredColumn, Comparison, DomainExpression, FunctionApplication, LiteralValue, NamedReference,
    NamespacePath, Reference, TruthExpression, Unresolved,
};
use crate::pipeline::asts::vocabulary::CmpOp;
use delightql_types::SqlIdentifier;
use crate::pipeline::syntax::cst;

impl<'t> Normalizer<'t> {
    /// `ground = literal | mention`.
    pub(crate) fn ground(&self, node: cst::Ground<'t>) -> Result<LiteralValue> {
        match node {
            cst::Ground::Literal(literal) => self.literal(literal),
            cst::Ground::Mention(mention) => self.mention(mention),
        }
    }

    /// A LITERAL IN A VALUE OR TRUTH HEAD IS ITS GUARD: the formal the
    /// position still is, and the test the literal stands for — the `n = 7`
    /// a guard would write, null-safe as that `=` is. The formal's name is
    /// the position's, so two literals in one head are two formals and no
    /// authored name can be mistaken for either.
    pub(crate) fn literal_formal(
        &self,
        node: cst::LiteralParam<'t>,
        position: usize,
    ) -> Result<(SqlIdentifier, TruthExpression<Unresolved>)> {
        let literal = self.require(node.child(), "a literal parameter has a literal")?;
        let value = self.literal(literal)?;
        let name = SqlIdentifier::new(format!("_literal_{position}"));
        let test = TruthExpression::Comparison(Comparison {
            operator: CmpOp::NullSafeEqual,
            left: Box::new(DomainExpression::Reference(Reference::Named(NamedReference(
                AuthoredColumn {
                    name: name.clone(),
                    qualifier: None,
                    namespace_path: NamespacePath::empty(),
                },
            )))),
            right: Box::new(DomainExpression::Application(FunctionApplication::Ground(value))),
        });
        Ok((name, test))
    }

    pub(crate) fn ground_expression(
        &self,
        node: cst::Ground<'t>,
    ) -> Result<DomainExpression<Unresolved>> {
        Ok(DomainExpression::Application(
            crate::pipeline::asts::core::FunctionApplication::Ground(self.ground(node)?),
        ))
    }

    pub(crate) fn literal(&self, node: cst::Literal<'t>) -> Result<LiteralValue> {
        match node {
            cst::Literal::Number(number) => self.number(self.text(number)),
            cst::Literal::StringNode(string) => Ok(LiteralValue::String(
                string_interior(self.text(string)).to_string(),
            )),
            cst::Literal::Blob(blob) => self.blob(self.text(blob)),
            cst::Literal::Boolean(boolean) => {
                Ok(LiteralValue::Boolean(self.text(boolean) == "true"))
            }
            cst::Literal::Null(_) => Ok(LiteralValue::Null),
        }
    }

    /// The two mention spellings. The light one is a strict prefix of the
    /// future type-term grammar; the delimited one subparses. Both
    /// canonicalize HERE — IDENTITY IS THE CANONICAL SPELLING, so two
    /// mentions of one term are equal as values by construction.
    pub(crate) fn mention(&self, node: cst::Mention<'t>) -> Result<LiteralValue> {
        match node {
            cst::Mention::Symbol(symbol) => {
                let name = self.text(symbol).trim_start_matches("::");
                // THE EXTENT RULE: a functor extent makes the light spelling
                // a MENTION of the term, so `::people(*)` and the delimited
                // `` :`people(*)` `` are two spellings of one thing.
                if name.contains('(') {
                    return Ok(LiteralValue::Mention(crate::term_spec::canonicalize_term(
                        name,
                    )?));
                }
                Ok(LiteralValue::Symbol(name.to_string()))
            }
            cst::Mention::DelimitedMention(mention) => Ok(LiteralValue::Mention(
                crate::term_spec::mention_interior_from_token(self.text(mention))?,
            )),
        }
    }

    fn number(&self, text: &str) -> Result<LiteralValue> {
        number(text)
    }

    /// `b64:"…"` — the encoding is transport, so it is spent here and the
    /// value travels as the bytes it names.
    fn blob(&self, text: &str) -> Result<LiteralValue> {
        use base64::Engine as _;
        let encoded = string_interior(text.strip_prefix("b64:").unwrap_or(text));
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|error| {
                crate::diagnostic::DelightQLError::from(crate::diagnostic::Parse::General {
                    message: format!("invalid base64 in b64:\"…\": {error}"),
                })
            })?;
        Ok(LiteralValue::String(String::from_utf8(bytes).map_err(
            |error| {
                crate::diagnostic::DelightQLError::from(crate::diagnostic::Parse::General {
                    message: format!("b64:\"…\" decoded to invalid UTF-8: {error}"),
                })
            },
        )?))
    }
}

/// One number token carries every radix the language spells, and every
/// position that takes a number reads it here. A radix prefix names a value,
/// not a rendering, so the stored digits are the decimal the prefix names.
/// domain-expressions-grammar FN.7
pub(crate) fn number(text: &str) -> Result<LiteralValue> {
    use crate::pipeline::asts::core::NumericLiteral;
    let (negative, magnitude) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let radix = match magnitude.get(..2) {
        Some("0x" | "0X") => Some((16, &magnitude[2..])),
        Some("0o" | "0O") => Some((8, &magnitude[2..])),
        _ => None,
    };
    let is_digit = |byte: u8| match radix {
        Some((16, _)) => byte.is_ascii_hexdigit(),
        _ => byte.is_ascii_digit(),
    };
    let bytes = magnitude.as_bytes();
    let separates = |at: usize| {
        at > 0 && is_digit(bytes[at - 1]) && bytes.get(at + 1).is_some_and(|next| is_digit(*next))
    };
    if (0..bytes.len()).any(|at| bytes[at] == b'_' && !separates(at)) {
        return Err(refused(format!(
            "an underscore in a number goes between two digits: `23_22`; `{text}` has one that \
             separates nothing"
        )));
    }
    let Some((radix, digits)) = radix else {
        // The one place a spelling becomes a category: integer, decimal, or
        // the exponent-bearing approximate form.
        return Ok(LiteralValue::Number(NumericLiteral::from_decimal_spelling(
            text.replace('_', ""),
        )));
    };
    // A radix spelling names an integer, and an integer is 64 bits signed on
    // every target: a wider value would be a real on one engine and a
    // wrapped negative on another.
    let limit = i128::from(i64::MAX) + i128::from(negative);
    let value = i128::from_str_radix(&digits.replace('_', ""), radix)
        .ok()
        .filter(|value| *value <= limit)
        .ok_or_else(|| {
            let bound = match (radix, negative) {
                (16, false) => "the largest is `0x7fffffffffffffff`",
                (16, true) => "the smallest is `-0x8000000000000000`",
                (_, false) => "the largest is `0o777777777777777777777`",
                (_, true) => "the smallest is `-0o1000000000000000000000`",
            };
            refused(format!("`{text}` does not fit in a 64-bit signed integer; {bound}"))
        })?;
    Ok(LiteralValue::integer(if negative { -value } else { value }))
}

/// The whole number written at a position that takes only one — a row
/// bound, a column ordinal, a span end, a target position. Every spelling of
/// an integer is one here, as it is in a value.
pub(crate) fn whole_number(text: &str, position: &str) -> Result<i64> {
    match number(text)? {
        LiteralValue::Number(literal) if literal.is_integer() => {
            literal.spelling().parse().map_err(|_| {
                refused(format!("`{text}` does not fit in a 64-bit signed integer"))
            })
        }
        _ => Err(refused(format!(
            "{position} takes a whole number; `{text}` is not one"
        ))),
    }
}

fn refused(message: String) -> crate::diagnostic::DelightQLError {
    crate::diagnostic::DelightQLError::from(crate::diagnostic::Parse::Number { message })
}

/// The characters between a string's delimiters, triple-quoted or not.
pub(crate) fn string_interior(text: &str) -> &str {
    if let Some(inner) = text
        .strip_prefix("\"\"\"")
        .and_then(|s| s.strip_suffix("\"\"\""))
    {
        return inner;
    }
    text.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(text)
}
