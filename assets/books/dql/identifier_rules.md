# Case insensitivity {.dqlh}

Delightql is case-insensitive. [In contrast to Prolog, where capitalization
distinguishes variables from atoms.]{.sidenote} The following all refer to the
same identifier:

 - `employee_id`
 - `Employee_Id`
 - `EMPLOYEE_ID`


## Stropping {.dqlh}

Names containing characters outside the bare identifier shape (spaces, for
instance) are delimited with backticks: `` `employee Id` ``. Keyword spellings
do not require stropping in identifier positions: `from(*)` may name a table,
and `as:(x)` may name a function. Keywords still perform their grammatical
roles where an operator or literal is expected.

Backticks say nothing about case. A name written in backticks is reached in
any case, with or without them:

```delightql
_(`First Name`, `BoBby` @ "Ada", 1) |> (`first name`, bobby)
```

The column is still published as it was written: `First Name` and `BoBby`.
This holds for every kind of name, namespaces included, so `Main.customer(*)`
reads `main.customer(*)`.

Because case makes no second name, one heading cannot hold two spellings of
one name:

```{.delightql .bad error="semantic/constraint"}
_(`AbC`, `aBc` @ 1, 2)
```

[Only ASCII letters fold: `` `É` `` and `` `é` `` are two names. Data keeps
its case: the symbols `::BoBby` and `::bobby` are different values, and so
are the JSON keys `"BoBby"` and `"bobby"`.]{.sidenote}
