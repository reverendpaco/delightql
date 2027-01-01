# Numbers {.dqlh}

A number is written in decimal, with an optional fraction and an optional
exponent, or as a whole number in hexadecimal or octal:

```delightql
_(decimal, fraction, exponent, hex, octal @ 42, 42.5, 1e3, 0xFF, 0o17)
```

A hexadecimal or octal number names a value, so the SQL carries its decimal
digits. A leading zero does not mean octal: `017` is 17. There is no binary
spelling, and a number starts and ends with a digit: `0.5` and `5.0`, never
`.5` or `5.`.

## Negative numbers {.dqlh}

A minus sign written against a number is part of it, in every spelling:

```delightql
_(a, b, c @ -5, -0x10, -0o17)
```

After a value the same sign subtracts, so `total -1` and `total-0x1` are
subtractions.

## Underscores {.dqlh}

An underscore may separate digits, in groups of any size. It has a digit on
both sides:

```delightql
_(a, b, c, d @ 1_000_000, 1_00_000, 1.000_5, 0xFF_FF)
```

An underscore that separates nothing refuses:

```{.delightql .bad error="parse/number"}
_(a @ 23_22_)
```

## Hexadecimal and octal limits {.dqlh}

A hexadecimal or octal number fits a 64-bit signed integer, on every
database. The largest is `0x7fffffffffffffff` and the smallest is
`-0x8000000000000000`.

```{.delightql .bad error="parse/number"}
_(mask @ 0xffffffffffffffff)
```

[SQLite reads `0xffffffffffffffff` as -1; as a decimal the same digits become
a real and lose their last places. Neither is the number
written.]{.sidenote}

## Bounds and ordinals {.dqlh}

A row bound, a column ordinal and a column span take a whole number, in any
of these spellings:

```delightql
track(*), #<1_000 |> (|0x1|)
```

A fraction or an exponent there refuses:

```{.delightql .bad error="parse/number"}
track(*), #<1e1
```

A numeric path step is the exception: it is written in plain decimal digits,
as in `card:.items.0`.
