# The Neck and the Divider {.dqlh}


The **neck** `:-`{.delightql .sigil} separates a definition's head from its
body. There is one neck. Where a definition is written decides how long it
lasts.

| Written                                   | Lasts for     |
|-------------------------------------------|---------------|
| above a query's divider (`=====`)            | that query    |
| in a rules file or a `(~~ddl ~~)` block   | the session   |

: Where a definition is written

## Extent vs Scope {.dqlh}

There is a difference between when and where a rule definition is available.
The terminology is known by the names *extent* and *scope*.

**Scope** refers to the *spatial* visibility of a definition.
It asks *where* an abstraction -- a name -- is available for use.

**Extent** is *temporal* lifetime.  It asks *when* an abstraction
is available for use.  In contrast to regular programming languages,
extent matters more for databases where tables and views outlive
a process.


Definitions in delightql have one of these extents:

- Query-extent -- Exists only for the duration of one query. These are CTEs.  These also have a scope limited by a query.
- Session-extent -- Exists for the duration of the connection.  These are temporary views, tables or inlinable definitions.  Their scope is
  determined by namespacing -- the subject of a later chapter.
- Permanent-extent -- Persists after disconnection. These are tables and views.


## The Divider `=====` {.delightql .sigil .dqlh}

A definition written in front of a query lasts for that query alone. A line
of three or more `=`{.delightql .sigil}, the **divider**, stands between the
definitions and the query they serve:

```delightql
short(name) :- track(*), milliseconds < 60000
=====
short(*)
```

The divider is required whenever a definition precedes a query. Its length
carries no meaning.

A definition above the divider may shadow an existing table or view of the same
name for the duration of the query. Consulted definitions do not shadow this
way.

Definitions above a divider are not DDL -- they are reviewed here because they
are written exactly as rules are.

A rule's own body may open with definitions of its own, ended by a divider
in the same way:

```{.delightql .am}
short_names(*) :-
  short(name) :- track(*), milliseconds < 60000
  =====
  short(*) |> (name)
```

The same holds above a query's divider: a definition there is written as a
rule is, so its body may hold definitions too. Each divider ends the nearest
open block, and the indentation is for the reader.

```delightql
short_names(*) :-
  short(name) :- track(*), milliseconds < 60000
  =====
  short(*) |> (name)
=====
short_names(*)
```

A block has one divider, after the last of its definitions and labels. A
second `=====`{.delightql .sigil} among them is refused: only a body written
after `:-`{.delightql .sigil} opens a block of its own.

`short` belongs to `short_names`: the query below the outer divider cannot
name it.

# Rule Neck (`:-`{.delightql .sigil}) {.dqlh}


```{.delightql .am}
short_tracks(*) :- audio_tracks(*), milliseconds < 60000
audio_tracks(*) :- track(*), media_type_id != 3
```

The rule neck (`:-`{.delightql .sigil}) creates a definition that is equivalent to SQL's `CREATE TEMP VIEW`.
Delightql may choose to create temporary views to implement this abstraction, but may also
choose to do expression rewriting.
