
# The `in` Predicate {.dqlh}

```delightql
customer(*), +_(state@"MA";"TX";"CA";"ON")
```

Syntactic sugar provides the familiar form:

```delightql
customer(*), state in ("MA";"TX";"CA";"ON")
```

Both ask whether the customer's state is one of the candidates. The
written list means `=`, repeated: `state = "MA" or state = "TX" or …`.
With these non-NULL constants, the filtering SQL can be written:

```sql
select
  *
from customer where state in ('MA','TX','CA','ON');
```


The unsugared form generalizes to multi-column comparisons:

```delightql
customer(*), +_( country, state @
                 "USA","CA";
                 "USA","TX";
                 "Canada","ON")
```

```sql
SELECT *
FROM customer
WHERE
  ('USA' = country
  AND 'CA' = state)
  OR ('USA' = country
  AND 'TX' = state)
  OR ('Canada' = country
  AND 'ON' = state);
```

The two spellings are one test, with no exception. Each candidate is
compared as `=` written out would be, and `=` against a constant counts
NULL as a value. So `x in (1; null)` and `+_(x @ 1; null)` both keep the
rows where `x` is 1 or NULL, exactly as `x = 1 or x = null` does, and
`x not in (1; null)` and `\+_(x @ 1; null)` keep every other row. A
candidate that names another table's column (`a.k in (b.j)`) is still a
match between two rows, as `a.k = b.j` is, and there NULL matches
nothing.

A candidate may name the tested column itself, which means any value:

```delightql
customer(*), (country, state) in ("USA", "CA"; "Canada", state)
```

keeps the customers of California and every customer of Canada, whatever
the state, a missing one included.

This holds for a test written in place. A table with a name is matched
as a join matches it, and a join never matches on NULL: with a fact
`served(country, state @ "France", null)`, `+served(country, state)`
finds no customer. To give such a list a name and keep its nulls
matching, name the test:

```delightql
served(c, s) :- (c, s) in ("USA", "CA"; "Canada", s; "France", null)
=====
customer(*), +served(country, state)
```
