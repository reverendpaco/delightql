# Common Expressions {.dqlh}

Delightql has multiple forms of common expression:  the traditional *common table expression*,
 and multiple varieties of delightql-specific *common function expression* (higher and lower order).

## The givens preamble {.dqlh}

Everything written above the divider is a **given**: a definition the query
below it may use, and that lasts for that one query. The givens preamble holds
what a definition file holds, written the same way:

- rules: [common table expressions](common-table-expressions.md),
  [higher-order ones](common-ho-table-expressions.md),
  [sigma expressions](common-sigma-expressions.md) and
  [function expressions](common-function-expressions.md)
- facts
- constants

### Facts {.dqlh}

A fact is a name and a row of values. Facts of one name gather into one
relation, and rules may read them:

```delightql
father("terach", "abraham")
father("abraham", "isaac")
mother("sarah", "isaac")
parent(p, c) :- father(p, c)
parent(p, c) :- mother(p, c)
ancestor(a, d) :- parent(a, d)
ancestor(a, d) :- parent(a, z), ancestor(z, d)
=====
ancestor(*)
```

A heading may be written once, with a ruled line under it, and rows are
separated by `;`{.delightql .sigil}:

```delightql
father(parent, child
------
"terach", "abraham";
"abraham", "isaac")
=====
father(*)
```

A name with only values in its parentheses, standing alone, always states a
row. It never asks a question, so a line such as `father("terach", "abraham")`
with no query after it is refused. To ask whether a fact holds, give it
something to produce: `father("terach", "abraham") |> ("yes" as ok)` answers one
row or none. Joined into a larger query the same call reads the rows that
match: `father("terach", child)` lists Terach's children.

> Note: a given hides anything else of its name for the query. A fact named
> after a stored table does not add a row to that table: the query sees the
> fact's rows and nothing of the table.

### Constants {.dqlh}

A constant is a name, the neck and a value. It is read with a citation:

```delightql
vat :- 0.25
=====
_(net @ 100) |> (net, net * :vat as tax)
```

### Order {.dqlh}

Givens may be written in any order: a given may use one written below it.

```delightql
big_spenders(*) :- totals(*), spent > 40
totals(customer_id, spent) :- invoice(*) |> %(customer_id ~> sum:(total) as spent)
=====
big_spenders(*)
```

Order means something in two places only: the cases of one function
expression are tried first to last, and things that change data happen in the
order written. A recursive relation's clauses may be written in any order.
Two givens that each read the other are refused.

Every given is checked, used or not: one that names a table that does not
exist refuses the query even when nothing reads it. A definition file is
different. Its definitions are checked where they are used, because a file may
name tables that exist only once it is loaded beside some database.
