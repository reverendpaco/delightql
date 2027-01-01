// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund

//! THE NUMERIC CATEGORY IS DECIDED WHERE THE SPELLING IS READ. The normalizer
//! classifies a `number` token once — integer, decimal, or the exponent-bearing
//! approximate form — and the literal carries that fact; no later stage reads
//! the digits again to recover it.

use super::support::*;
use crate::pipeline::asts::core::operators::PipeOp;
use crate::pipeline::asts::core::*;

/// The published literals of a one-projection query, in order.
fn published_numbers(source: &str) -> Vec<NumericLiteral> {
    let chain = match query(source).into_bare_body() {
        Ok(chain) => chain,
        Err(other) => panic!("expected a relational query, got {other:?}"),
    };
    let items = chain
        .continuations()
        .iter()
        .find_map(|continuation| match continuation.form() {
            Continuation::Pipe {
                operator: PipeOp::Project(items),
                ..
            } => Some(items.clone()),
            _ => None,
        })
        .expect("one projection");
    items
        .iter()
        .map(|item| match item {
            OutItem::One(one) => match &one.expr {
                DomainExpression::Application(FunctionApplication::Ground(
                    LiteralValue::Number(number),
                )) => number.clone(),
                other => panic!("expected a number, got {other:?}"),
            },
            other => panic!("expected one published item, got {other:?}"),
        })
        .collect()
}

#[test]
fn integer_decimal_and_exponent_spellings_take_their_categories() {
    let numbers = published_numbers(
        "_(x @ 1) |> (42 as a, -7 as b, 42.5 as c, 1e3 as d, 1.25e-2 as e, 2E+3 as f, -4.5e-2 as g)",
    );
    let categories: Vec<_> = numbers.iter().map(NumericLiteral::category).collect();
    assert_eq!(
        categories,
        vec![
            NumericCategory::Integer,
            NumericCategory::Integer,
            NumericCategory::Decimal,
            NumericCategory::Approximate,
            NumericCategory::Approximate,
            NumericCategory::Approximate,
            NumericCategory::Approximate,
        ]
    );
    let spellings: Vec<_> = numbers.iter().map(NumericLiteral::spelling).collect();
    assert_eq!(
        spellings,
        vec!["42", "-7", "42.5", "1e3", "1.25e-2", "2E+3", "-4.5e-2"]
    );
}

/// A radix prefix names a value, not a rendering: the stored digits are
/// decimal and the category is integer. Interior `_` is spent.
#[test]
fn radix_and_underscore_spellings_are_integers_in_decimal_digits() {
    let numbers = published_numbers("_(x @ 1) |> (0x1F as a, 0o17 as b, 1_000 as c)");
    let seen: Vec<_> = numbers
        .iter()
        .map(|n| (n.spelling().to_string(), n.category()))
        .collect();
    assert_eq!(
        seen,
        vec![
            ("31".to_string(), NumericCategory::Integer),
            ("15".to_string(), NumericCategory::Integer),
            ("1000".to_string(), NumericCategory::Integer),
        ]
    );
}

/// Scientific notation inside a constructor is a numeric member, never text.
#[test]
fn an_exponent_inside_a_record_is_a_number_member() {
    let chain = match query(r#"_(x @ 1) |> ({"n": 1.25e2} as j)"#).into_bare_body() {
        Ok(chain) => chain,
        Err(other) => panic!("expected a relational query, got {other:?}"),
    };
    let record = chain
        .continuations()
        .iter()
        .find_map(|continuation| match continuation.form() {
            Continuation::Pipe {
                operator: PipeOp::Project(items),
                ..
            } => match items.first() {
                OutItem::One(one) => match &one.expr {
                    DomainExpression::Application(FunctionApplication::Enclyph(
                        Enclyph::Record(record),
                    )) => Some(record.clone()),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        })
        .expect("a record");
    let [RecordMember::Keyed { key, value }] = record.members.as_slice() else {
        panic!("one keyed member, got {:?}", record.members);
    };
    assert_eq!(key, "n");
    match value.as_ref() {
        DomainExpression::Application(FunctionApplication::Ground(LiteralValue::Number(n))) => {
            assert_eq!(n.category(), NumericCategory::Approximate);
            assert_eq!(n.spelling(), "1.25e2");
        }
        other => panic!("expected a number member, got {other:?}"),
    }
}

/// The decimal digits a number token names, or the refusal it draws.
fn read(text: &str) -> std::result::Result<String, String> {
    match crate::pipeline::normalize::ground::number(text) {
        Ok(LiteralValue::Number(number)) => Ok(number.spelling().to_string()),
        Ok(other) => panic!("expected a number, got {other:?}"),
        Err(refusal) => Err(refusal.to_string()),
    }
}

#[test]
fn every_radix_takes_a_sign_and_separators() {
    for (text, digits) in [
        ("1_000", "1000"),
        ("1_00_000.000_5", "100000.0005"),
        ("1e1_0", "1e10"),
        ("0xFF_FF", "65535"),
        ("-0x10", "-16"),
        ("-0o1_7", "-15"),
        ("0x7fffffffffffffff", "9223372036854775807"),
        ("-0x8000000000000000", "-9223372036854775808"),
        ("-0o1000000000000000000000", "-9223372036854775808"),
        ("017", "017"),
    ] {
        assert_eq!(read(text).as_deref(), Ok(digits), "{text}");
    }
}

#[test]
fn an_underscore_that_separates_nothing_refuses() {
    for text in ["23_22_", "1__0", "1_.5", "1_e3", "0xF_", "0o1__7", "1e1_", "-5_"] {
        let refusal = read(text).expect_err(text);
        assert!(refusal.contains("goes between two digits"), "{text}: {refusal}");
    }
}

#[test]
fn a_radix_number_fits_a_signed_64_bit_integer() {
    for (text, bound) in [
        ("0x8000000000000000", "the largest is `0x7fffffffffffffff`"),
        ("0xffffffffffffffffffffffffffffffffffff", "the largest is `0x7fffffffffffffff`"),
        ("-0x8000000000000001", "the smallest is `-0x8000000000000000`"),
        ("0o1000000000000000000000", "the largest is `0o777777777777777777777`"),
        ("-0o1000000000000000000001", "the smallest is `-0o1000000000000000000000`"),
    ] {
        let refusal = read(text).expect_err(text);
        assert!(refusal.contains(bound), "{text}: {refusal}");
    }
}

#[test]
fn a_whole_number_position_reads_every_integer_spelling() {
    use crate::pipeline::normalize::ground::whole_number;
    assert_eq!(whole_number("1_000", "a row bound").ok(), Some(1000));
    assert_eq!(whole_number("-0x10", "a column ordinal").ok(), Some(-16));
    for text in ["1e1", "2.5"] {
        let refusal = whole_number(text, "a row bound").expect_err(text).to_string();
        assert!(refusal.contains("a row bound takes a whole number"), "{refusal}");
    }
}
