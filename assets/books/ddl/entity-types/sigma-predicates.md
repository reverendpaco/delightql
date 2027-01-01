# Sigma Rules {.dqlh}

Sigma rules encapsulate reusable boolean logic:

```{.delightql .am}
is_high_value(amount) :- amount > 1000
```

```delightql
track(*),
  +is_high_value(milliseconds / 1000),
  +like(name, "%Pt. 1")
```


**Disjunctive Clauses**

Multiple clauses with the same head are OR-ed together:

```{.delightql .numberLines .am}
no_data("NA"; "N/A"; "UNKNOWN")

empty(column) :- null = column
empty(column) :- trim:(column) = ""
empty(column) :- +no_data(upper:(column))
```

```delightql
customer(*),
  +empty(company),
  +empty(state)
```

```sql
SELECT *
FROM customer
WHERE (company IS NULL
       OR trim(company) = ''
       OR upper(company)
        IN ('NA', 'N/A', 'UNKNOWN'))
  AND (state IS NULL
       OR trim(state) = ''
       OR upper(state)
        IN ('NA', 'N/A', 'UNKNOWN'));
```

**Literals in the Head**

A literal in the head tests the argument for that value, together with the
body. `p(7) :- …` is `p(n) :- n = 7, …`:

```delightql
flagged("x", n) :- n > 2
flagged("y", n) :- n < 0
=====
_(kind, n @ "x", 3; "x", 1; "y", -1; "z", 9), +flagged(kind, n)
```

`null`, `true` and `false` are literals here too; write them in backticks to
use them as parameter names.


**Requirements**.

To create a sigma rule:

  - The head is a relational functor with arguments
  - The neck is `:-`{.delightql .sigil}
  - The body consists of conjoined sigma predicates
  - Each parameter must appear at least once in the body
  - In disjunctive form, each clause must reference at least one parameter

> Sigma predicates include:
>
> - Infix comparisons: `age < 20`, `last_name = 'Johnson'`
> - Functor predicates: `+like(description, 'ipod%')`, `+between(Salary, 50000, 100000)`
> - `in` statements: `state in ("MA"; "TX"; "CA")`
> - Existence tests: `+other_table(...)`, `\+other_table(...)`
