# Higher-Order Pipes {.dqlh}

The **R-PIPE** `|>`{.delightql .sigil} passes a relation into a unary operator:
```delightql
track(*), milliseconds > 600000
  |> ( name )
```

Delightql's built-in pipe unary operators -- projection, distinct, group by -- have
dedicated syntax:
```delightql
customer(*)  |>   ( last_name )
customer(*)  |>  -( first_name, last_name )
customer(*)  |>  +( length:(last_name) as length_last_name )
customer(*)  |>  %( first_name, last_name )
customer(*)  |>  %( country ~> count:(*) )
```

Higher-order predicats are programmer-defined rules
that can appear as the pipe target.
Given this example definition in assertion mode:
```{.delightql .am}
summarize(T(*))(*) :-
  T(*)
    |> %( ~>  count:(%composer)  as distinct_composer_count,
              count:(%genre_id)   as distinct_genre_count,
              count:(*)          as total_count,
              avg:(milliseconds) as average_milliseconds )
```

a pipe can target it:
```delightql
track(*)
  |> summarize(*)
```

The expression `track(*) |> summarize(*)`{.delightql} expands to:

```delightql
track(*)
    |> %( ~>  count:(%composer)  as distinct_composer_count,
              count:(%genre_id)   as distinct_genre_count,
              count:(*)          as total_count,
              avg:(milliseconds) as average_milliseconds )
```

## Piped vs. Direct Invocation {.dqlh}

Given this definition:
```{.delightql .am}
clean_employees(T(*))(*) :-
  T(*)
    |> $(trim:())(last_name, first_name)
    |> $(date:())(birth_date, hire_date)
```

Higher-order predicates can be invoked directly, passing full functor
expressions:
```delightql
clean_employees(main.employee(*))(*)
```

This is equivalent to:
```delightql
main.employee(*)
  |> clean_employees(*)
```

Direct invocation accepts any relation expression, including filters
and projections:
```delightql
clean_employees(main.employee(*, hire_date > "2003-01-01"))(*)
```


Higher-order parameters are passed by reference: their
invocation preserves the written relation without evaluation.


The piped form's advantage is composability with other pipe operators:
```delightql
main.employee(*), hire_date > "2003-01-01",
  title = "Sales Support Agent"
  |> clean_employees(*)
```

## Multi-Parameter Piped Invocation {.dqlh}

When the piped relation is not the last parameter, use `@` (the f-param
placeholder) to mark where it goes -- borrowing function-pipe syntax:

```delightql
// Definition: scalar second, table first
tagged(T(*),label)(*) :- T(*) |> +($.label as tag)
=====

// Piped with @:
customer(*) |> tagged(@,"vip")(*)
```


## Blocks {.dqlh}

A table argument can be written after the parentheses, in braces. This is a
**block**. `top(2){ T }(*)`{.delightql} means `top(2, T)(*)`{.delightql}:

```delightql
top(n, T(*))(*) :- T(*), #<$.n
=====
top(2){
  genre(*), name != "Rock"
  |> #(name)
}(*)
```

Inside the parentheses a comma separates arguments, so a query with a comma
or a pipe in it does not fit there. A block holds one argument, so its commas
and pipes belong to the query: a block can hold a join, a pipeline or a union.

The order is always the name, the parentheses, the blocks, and then the
access. The parentheses are written even when they are empty.

Several blocks fill several table parameters, in order:

```delightql
compare(Old(*), New(*))(*) :-
  Old(*) as o, New(*.(country)) as w
  |> (o.country, o.n as before, w.n as after)
=====
compare(){
  invoice(*), invoice_date < "2022-01"
  |> %(billing_country as country ~> count:(*) as n)
}{
  invoice(*), invoice_date > "2025-01"
  |> %(billing_country as country ~> count:(*) as n)
}(*)
```

A pipe has one left side and cannot say this.

Blocks fill the last parameters, and only table parameters. Plain values stay
in the parentheses, so a definition meant to be called with a block declares
its tables last.

A block is closed, as every table argument is. It can read tables and
definitions, and it cannot read a column of the query around it:

```delightql
top(n, T(*))(*) :- T(*), #<$.n
=====
// refused: the block reads a.artist_id from the calling row
artist(*) as a, top(1){ album(*), artist_id = a.artist_id }(*)
```

A value the block needs from the row is passed in the parentheses, as a
parameter of the definition.

When a relation is piped into a call that also has a block, `@` says where
the piped relation goes:

```delightql
compare(Old(*), New(*))(*) :-
  Old(*) as o, New(*.(country)) as w
  |> (o.country, o.n as before, w.n as after)
=====
invoice(*), invoice_date < "2022-01"
  |> %(billing_country as country ~> count:(*) as n)
  |> compare(@){
    invoice(*), invoice_date > "2025-01"
    |> %(billing_country as country ~> count:(*) as n)
  }(*)
```

A block may have definitions of its own, above a line of its own. They are
private to the block, so two blocks can each define the same name:

```delightql
compare(Old(*), New(*))(*) :-
  Old(*) as o, New(*.(country)) as w
  |> (o.country, o.n as before, w.n as after)
=====
compare(){
  mine(*) :- invoice(*), invoice_date < "2022-01"
  =====
  mine(*) |> %(billing_country as country ~> count:(*) as n)
}{
  mine(*) :- invoice(*), invoice_date > "2025-01"
  =====
  mine(*) |> %(billing_country as country ~> count:(*) as n)
}(*)
```

A block can also hold rows. The rows are a table, and the
definition's parameter names its columns:

```delightql
named(W(w))(*) :- genre(*) as g, W(*) as x, g.name = x.w |> (g.genre_id, g.name)
=====
named(){"Rock"; "Jazz"}(*)
```

A semicolon separates rows and a comma separates the values of one row. One
value alone, `{"Rock"}`, is a table of one row. A value may be anything a
value of `_( )` may be, a list or a record included, but it may not read the
row the call stands on.

## Computed Arguments {.dqlh}

A plain value passed to a definition is any expression: a number, a
calculation, a function call, a list or a record. It is worked out on the row
the call stands on, before the definition runs.

```delightql
longer(n)(*) :- track(*), milliseconds > $.n |> (name, milliseconds)
=====
longer(60000 * 20)(*)
```

A record is a convenient way to pass several named settings at once. The
definition reads one with `$.name:.key`, and a key the record lacks reads as
null:

```delightql
labelled(o, T(*))(*) :- T(*) |> (name, $.o:.title as title)
=====
labelled({"title": "Genres", "width": 40}){ genre(*) }(*)
```
