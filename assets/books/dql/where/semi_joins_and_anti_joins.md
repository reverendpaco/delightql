
# Semi-Joins and Anti-Joins {.dqlh}

Semi-joins (∃ or ⋉) and anti-joins (∄ or ▷) test for existence without contributing
columns. They ask "can you prove this?" rather than "give me this data."

The **PROVE** sigil `+`{.delightql .sigil} prefixes a semi-join:

```{.delightql .numberLines}
employee(*) as e, +customer(, e.employee_id=support_rep_id)
```


```sql
SELECT *
FROM employee AS e
WHERE
  EXISTS (
    SELECT 1
    FROM customer
    WHERE
      support_rep_id = e.employee_id
  );
```


The DISPROVE sigil `\+`{.delightql .sigil} prefixes an anti-join: [This syntax comes directly from
Prolog's negation-as-failure.]{.sidenote}

```delightql
employee(*) as e, \+ customer(, e.employee_id=customer.support_rep_id)
```


```sql
select
  *
from employee e
  where not exists (select 1 from customer
                      where support_rep_id = e.employee_id);
```



The join condition(s) appears *inside* the parentheses -- this is called *interior notation*.
The relation is tested for provability, not joined for data.
The correlated row match still has join equality: two NULL keys do not
correspond. `+` and `\+` change how matching rows are observed, not how
they match. A comparison confined to one interior row, such as
`customer.support_rep_id = null`, remains a local null-safe test.

## Names inside the parentheses

Inside the parentheses a bare name belongs to the relation being tested.
To reach the row outside, write its prefix:

```delightql
employee(*) as e, \+employee(, reports_to = e.employee_id) |> (last_name)
```

This finds the employees nobody reports to: `reports_to` is the tested
row's own column and `e.employee_id` is the row outside.

Two spellings of that test would quietly compare the tested row with
itself, and both refuse.

The prefix is the name of both rows:

```{.delightql .bad error="semantic/scope/duplicate"}
employee(*), \+employee(, reports_to = employee.employee_id)
```

Alias one side with `as`, as in the first example.

The test never reads the row outside, though one of its names is a column
there too:

```{.delightql .bad error="semantic/resolution/ambiguous"}
employee(*), \+employee(, reports_to = employee_id)
```

Write the prefix on the side that was meant to look outside. If the
tested row's own column really is meant, write that row's prefix instead.

A filter against a value has nothing to confuse it with and needs no
prefix, even when both tables have the column:

```delightql
customer(*), +employee(, state = "AB") |> (last_name)
```

The same holds wherever a relation is written with a condition inside its
parentheses: a scalar subquery, a joined relation, and the relation after
`in`.
