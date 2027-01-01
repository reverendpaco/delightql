
# Drill-Down {.dqlh}

Tree destructuring with `~=`{.delightql} requires the user to spell out the nested
schema -- every level of nesting must be declared in the pattern. When the
schema is statically known (tree groups from a view, CTE, or inline query),
`.column(*)` provides a shorter, self-documenting alternative.

**Syntax.** `.column_name(*)`{.delightql} as a suffix on any relation expression. The
`(*)`{.delightql} means "all columns of the nested table." Argumentative
access is also supported: `.entities(name, type)`{.delightql} binds the nested
table's columns positionally, with the arity of the nested table — the same
Prolog-style relation access as `employees(id, name)`{.delightql}. It is
relation access, never a projection list: to keep a subset of a wider
nested table, expand with `(*)`{.delightql} and project ordinarily, or use brace
narrowing. The operator is chainable: `.entities(*).columns(*)`{.delightql}.

**Placement.** A drill-down comes directly after a table, another drill-down,
or a pipe step. It does not follow a condition or a limit, where its dot would
read as part of what precedes it. Filter inside the table's parentheses, drill
first, or put a pipe step between:

```delightql
employee(*) |> %(city ~> {last_name, title} as staff) : by_city
=====
by_city(, city = "Calgary").staff(*)
```

```{.delightql .bad error="semantic/expansion/placement"}
employee(*) |> %(city ~> {last_name, title} as staff) : by_city
=====
by_city(*), city = "Calgary" .staff(*)
```

**Context carry-forward.** Outer columns remain available after a drill-down.
`.entities(*)`{.delightql} produces entity-level columns *plus* all columns from the
enclosing level, minus the exploded column itself. This is lateral-join
semantics -- each nested row inherits the context of its parent row.

**Cardinality.** Expansion is correlated: each parent row contributes one
output row per row of ITS nested table, so the total is the sum over parent
rows of `cardinality(r.t)`{.delightql}. Duplicate nested rows are preserved. A
NULL or empty nested table IS empty — it contributes ZERO rows, in every
expansion form; expansion is not an outer join, and a parent
with no children vanishes rather than surviving as a row of NULL
children. (This is the expansion half of the round-trip law: construction
elides all-NULL contributor rows to `[]`{.delightql}, and `[]`{.delightql} expands to
nothing.)

**Post-pipe narrowing.** The same parenthesized access in post-pipe
position performs the SAME correlated expansion and retains only the
nested heading:

```delightql
// expand staff; keep City beside each child
employee(*) |> %(city ~> {last_name, title} as staff).staff(*)
// the same expansion; keep only staff's columns
employee(*) |> %(city ~> {last_name, title} as staff) |> .staff(*)
// argumentative narrowing (positional bind)
employee(*) |> %(city ~> {last_name, title} as staff) |> .staff(name, title)
```

The two forms agree on row count, duplicate multiplicity, parent/child
correspondence, and empty/NULL nested tables; they differ only in retained
context — `… |> .staff(*)`{.delightql} is exactly `….staff(*) |> (staff.*)`{.delightql}.
Parenthesized access — postfix or post-pipe, glob or argumentative —
requires a statically known tree-group heading; over external JSON every
parenthesized form is refused, because the compiler cannot discover keys
at runtime and plan a heading from them. External JSON narrows with
braces, whose members are the programmer's static heading witness
(declared fields become the planned columns; extra runtime keys never do;
a missing declared key yields NULL without suppressing the row).

**Example -- CTE drill-down:**

```delightql
customer(*) |> %(country ~> {first_name, last_name} as people) : by_country
=====
by_country(*).people(*)
```

This produces one row per person, with `country` carried forward from the
grouping level.

**Example -- chained drill-down:**

```delightql
main::(*).entities(*).columns(*)
  , entities.name = "employee"
```

Each `.name(*)`{.delightql} step explodes one level of nesting. Columns from all prior
levels remain available for filtering.

**Equivalence with `~=`{.delightql}.** The same query written both ways:

```delightql
// Drill-down form:
main::(*) |> (entities) .entities(*)

// Equivalent ~= form:
main::(*)
  , entities ~= ~> {name, type, doc, "columns": ~> {col_name, col_type, col_pos}}
  |> -(entities)
```

The drill-down form does not require the user to know the nested schema.

