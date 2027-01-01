
# Argumentative Parameter Functors {.dqlh}

An **argumentative paramter functor** `T(a, b)` is **positionally typed**:
the input must have exactly two columns, and they are renamed to `a` and
`b` inside the body.  The caller's original column names are overwritten.

```{.delightql .am}
foo(T(label, value))(*) :-
  T(*), value > 10 |> (label)
```

The names `label` and `value` are column aliases available in the body.
The definition simultaneously declares the arity (two columns) and
provides names for positional access.

The advantage of the argumentative functor is in the calling convention,
called *scalar lifting*.  Because the definition declares a positional
contract, a call site *may* pass bare scalars instead of a table:

```delightql
foo("first", 12)(*)
```

The scalars are positionally matched to the declared columns `label` and
`value` and lifted into a one-row table.  This cascades to stacked notation:

```delightql
foo("first", 2; "second", 20)(*)
```

which sugars explicit anonymous tables:

```delightql
foo(_("first", 2; "second", 20))(*)
```

but still allows pipe invocation:

```delightql
// genre_2025 is (name, genre_id): name binds label, genre_id binds value
genre_2025(*)
  |> foo(*)
```

Or explicit functor invocation:

```delightql
foo(genre_2025(*))(*)
```

Scalar lifting requires a positional contract -- a glob parameter functor
cannot accept inline scalars because there is no declared arity to match
against.


## Rows Beside Other Arguments {.dqlh}

Bare rows written with a `;` are everything in the parentheses: they are one
table, and nothing else can stand beside them there. When a call has other
arguments too, write the rows as a table of their own, or as a block:

```delightql
foo(_("first", 2; "second", 20), 10)(*)
bar(10){"first", 2; "second", 20}(*)
```

A block fills the last parameter, so the second form needs the table
declared last. A single row beside other arguments needs no wrapping:
`foo("first", 2, 10)(*)`{.delightql}.
