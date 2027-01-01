# Compound Data Pathing {.dqlh}

Once compound data has been constructed, access its contents
via  *pathing* syntax.


**Array access**. Name the column, followed by a colon, a dot, and a 0-indexed position:

```delightql
employee(*)
  |> (title , [last_name,first_name] as name )
  |> ( title, name:.0 as last_name)
```


**Record access**. Name the column, followed by a colon, a dot, and a key:

```delightql
employee(*)
  |> (title ,
      { "first_name": first_name ,
        "last_name" : last_name} as name  )
  |> ( title, name:.first_name)
```

**Nested access**. Chain steps with dots to descend into nested structures.
A path has no closing mark: it is written without spaces, and it ends where
its dots stop touching what precedes them. A key holding a hyphen or a space
is quoted: `card:."first-name"`.

```delightql
employee(*)
  |> ( {last_name, "hardcoded" : [ 1,"x"] } as packet)
  |> ( packet:.hardcoded.1)
// returns "x" for as many records as there are employees
```

```delightql
_(x @ [ 1 , 2 , {"hardcoded" : {"deeper": [ 2 , 3]}}]) as named_anon_table
  |> (x:.2.hardcoded.deeper.0)
```

**Uniform dot notation**. Unlike most languages, delightql does not alternate
between `.key` and `[index]` when pathing. All steps -- whether into a record or an
array -- use dot separation: `key.1.nested.0` rather than `key[1].nested[0]`.
