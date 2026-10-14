# Namespaces {.dqlh}


Namespaces organize definitions and data. They provide isolation,
qualification, and a mechanism for code reuse across databases.

## What Namespaces Are {.dqlh}

A namespace is a container for entities -- tables, views, rules, functions.
Every entity lives in exactly one namespace.

Namespaces are hierarchical, separated by `::`:

```text
data::production
lib::analytics
scripts::etl
```

Entities within a namespace are accessed with  the period `.`{.delightql .sigil}:

```text
data::production.users(*)
lib::string.clean_name:(text)
scripts::etl.daily_load!(*)
```

The `::` separates namespace parts. The `.` separates namespace from entity.

## Namespace Types {.dqlh}

Namespaces fall into four categories based on what they contain and how they're used.

### Pure Rules Namespaces {.dqlh}

Contain functions, sigma predicates, transpilation rules, and higher-order
views with no external references. Portable -- they don't depend on any
database -- but may depend on other pure namespaces.

```{.delightql .am file=string.dql}
// In lib::string
clean_name:(text) :- text >> trim:() >> upper:()
format_email:(name, domain) :- (name ++ "@") ++ domain
```

Pure namespaces can be used anywhere. They have no data dependencies to resolve.

### Derived Rules Namespaces {.dqlh}

Contain rules that reference external tables. These namespaces come in two forms:

**Groundable**  --  has free variables (unqualified table references):

```{.delightql .am file=groundable.dql}
// In lib::analytics (groundable)
long_tracks(*) :- track(*), milliseconds > 600000   // 'track' is a free variable
```

The reference to `track` must be resolved before use. See [Grounding].

**Pre-grounded**  --  all references are qualified:
```{.delightql .am file=pre-grounded.dql}
// In lib::analytics (pre-grounded)
long_tracks(*) :- main.track(*), milliseconds > 600000
```

No free variables. Ready to use immediately, but tied to a specific data namespace.

### Data Namespaces {.dqlh}

Map to physical database connections. Contain tables and views introspected from the database.
```delightql
mount!("example.sqlite", "data::sales")(*)
// Now: data::sales.invoice(*), data::sales.customer(*)
```

Data namespaces are the ground truth -- they hold actual data.

When a qualified mount names missing ancestors, `mount!` creates those path
segments as structural `container` namespaces. For example, mounting
`data::sales` creates a queryable `data::(*)` parent and a `data::sales` data
leaf. The parent has no database source of its own; mount lifecycle operations
apply to the leaf.

## Namespace Classification {.dqlh}

A namespace's type is determined by its contents, not its path:

| If it contains...                               | It's classified as... |
|-------------------------------------------------|-----------------------|
| Only functions, sigma predicates, pure HO-views | Pure                  |
| Any rule referencing external tables            | Derived               |

: Namespace classification by contents


Data namespaces are separate -- they're created by `mount!` and contain database tables, not rules. They're the target of grounding, not the subject.

## Conventional Prefixes {.dqlh}

By convention, namespace paths indicate their type:

| Prefix | Intended for | Typically created by |
|--------|--------------|----------------------|
| `data::` | Database connections | `mount!` |
| `lib::` | Pure and derived rules | `consult!` |
| `main` | Default working namespace | Implicit |

: Conventional namespace path prefixes

These are conventions only, not constraints. The system determines namespace type by
analyzing contents, independent of path.

## Built-in Namespaces {.dqlh}

Several namespaces exist automatically.

## main {.dqlh}

The default working data namespace for the REPL. When you use the REPL
interactively, you're operating with the entities of `main` auto-enlisted:

```{.delightql .am}
usa_customers(*) :- customer(*), country = "USA"
// Equivalent to: main.usa_customers(*)
```

## home {.dqlh}

The `home` namespace is the user's default library namespace. Like `main`
its entities are auto-enlisted.  In-line DDL establishes its entities
into `home`.

```delightql
(~~ddl times_two:(x) :- x*2 ~~) _(a@2;3;5;7) |> +( times_two:(a) as twice)
```

When you `enlist!` a namespace in the REPL, you're making its entities
available in `home` without qualification.

More generally, every execution context has a working namespace. In the REPL,
it is `home`. During `consult!("file.dql", "lib::foo")(*)`, the working context is
`lib::foo` -- the definitions in that file go into `lib::foo`. During
`run!("file.dql")(*)`, the working context inherits from the caller.

### lib::std::prelude {.dqlh}

Core pseudo-predicates, universally available. This is a partial list; the catalog call `std::prelude::(*)` lists the complete set.

| Pseudo-predicate | Purpose |
|------------------|---------|
| `mount!` | Load database connection |
| `consult!` | Load DQL rules file |
| `enlist!` | Enable unqualified access |
| `delist!` | Remove enlisted namespace |
| `run!` | Execute query file |

: Core pseudo-predicates in lib::std::prelude

The DML directives (`insert!`, `update!`, `delete!`) are covered in [Data Manipulation Language (DML)](#data-manipulation-language-dml); multi-step effect programs in [Effects and Directives](#effects-and-directives).

No explicit enlist needed -- these are available everywhere.

[The pseudo-predicates that load and inspect namespaces are themselves defined in a namespace. This circularity is intentional -- the system is self-describing. You can query `sys::entities.entity(*)` to see all built-in entities, including these pseudo-predicates.]{.sidenote}

### lib::std::predicates {.dqlh}

Built-in sigma predicates, universally available:
```delightql
track(*), +like(name, "A%"), +between(milliseconds, 180000, 240000)
```

The catalog call `std::predicates::(*)` lists the complete set.

### sys::* (Introspection) {.dqlh}

Metadata namespaces for system introspection:

| Namespace | Contains |
|-----------|----------|
| `sys::ns` | Namespaces, enlisted relationships, activated entities |
| `sys::entities` | Entities, types, references |
| `sys::cartridges` | Cartridges, languages, source types |
| `sys::execution` | Compilations, recursion stack (diagnostics) |

: System introspection namespaces

Not auto-enlisted. Query explicitly when needed:
```delightql
sys::ns.namespace(*)
sys::entities.entity(*), type = 10   // database tables
sys::cartridges.cartridge(*)
```

## Pseudo-predicates and "attaching" context {.dqlh}

There are several functor forms ending with an exclamation
point that are used to bring rules, facts, and data
into scope and within a namespace.


### mount!  --  Database Connections {.dqlh}

Opens a database and introspects its tables:
```delightql
mount!("example.sqlite", "data::sales")(*)
```

Side effects:

1. Creates namespace `data::sales`
1. Introspects tables and views
1. Registers entities in namespace

After mounting, tables are accessible:
```delightql
mount!("example.sqlite", "data::sales")(*)
data::sales.invoice(*)
data::sales.customer(*)
```

### consult!  --  DQL Rules {.dqlh}

Loads a `.dql` file containing rules:

```delightql
consult!("analytics.dql", "lib::analytics")(*)
```

The file contains rule definitions. These are pre-grounded -- every table
they read is qualified -- so they can be used as soon as they are loaded:
```{.delightql .am file=analytics.dql}
// analytics.dql
long_tracks(*) :- main.track(*), milliseconds > 600000
big_invoices(*) :- main.invoice(*), total > 20
```

Side effects:

1. Creates namespace `lib::analytics`
2. Parses file
3. Creates session views/functions
4. Registers entities in namespace

Rules are now accessible (qualified or via enlist):
```delightql
consult!("analytics.dql", "lib::analytics")(*)
lib::analytics.long_tracks(*)
```

A groundable namespace is loaded the same way, but its rules refuse until
`ground!` binds their free names (see [Grounding]).

### enlist!  --  Unqualified Access {.dqlh}

Makes a namespace's entities available without qualification:
```delightql
consult!("analytics.dql", "lib::analytics")(*)
enlist!("lib::analytics")(*)

// Now can write:
long_tracks(*)
// Instead of:
lib::analytics.long_tracks(*)
```

Enlisting doesn't load anything -- the namespace must already exist.

### delist!  --  Remove Enlisted Namespace {.dqlh}

Removes a namespace from enlisted scope:
```delightql
consult!("analytics.dql", "lib::analytics")(*)
enlist!("lib::analytics")(*)
delist!("lib::analytics")(*)

lib::analytics.long_tracks(*)       // still works (qualified)
```

The bare name is gone:
```{.delightql .bad error=semantic/resolution/table}
consult!("analytics.dql", "lib::analytics")(*)
enlist!("lib::analytics")(*)
delist!("lib::analytics")(*)

long_tracks(*)                      // Error: not found
```


## Grounding {.dqlh}

Groundable namespaces have free variables -- references to tables that aren't defined in the namespace. Grounding binds those variables to a data namespace.


### The Problem Again {.dqlh}

```{.delightql .am file=tracks.dql}
// tracks.dql, consulted into lib::analytics (groundable)
long_tracks(*) :- track(*), milliseconds > 600000
```

`track` is referenced but not defined. This namespace can't be used until `track` is bound to an actual table.


### Grounding {.dqlh}

For a permanent binding, use `ground!`:
```delightql
mount!("example.sqlite", "data::production")(*)
consult!("tracks.dql", "lib::analytics")(*)
ground!("data::production", "lib::analytics", "lib::analytics_prod")(*)
lib::analytics_prod.long_tracks(*)
```

All three arguments are required. The first two are namespace paths; the
third is a string literal naming the new namespace.

This:

1. Validates **all** entities in `lib::analytics` against `data::production`
   (strict validation). If any entity has an unresolved table reference, the
   entire operation fails -- nothing is created.
2. Creates a new namespace `lib::analytics_prod`
3. Copies all entities with free variables bound to `data::production`

The result is a new namespace, not a mutation of the original.



### Constraints {.dqlh}

**No intersection.** The ground namespace and groundable namespace cannot share entity names. If both define `track`, grounding is ambiguous and fails.

**Same database technology.** Cross-database grounding (e.g., SQLite namespace against PostgreSQL namespace) is not supported.

## Imprinting {.dqlh}

Session-scoped entities (created with `:-`) disappear when the session ends. Imprinting makes them permanent.

More so than most of what we've discussed before:  **this is where actual SQL DDL will be generated**.


### Imprinting syntax {.dqlh}

`imprint!` creates exactly what the library's manifest lists. The manifest
is an `imprinting` rule in the library's `_internal` companion namespace,
naming each entity and whether it becomes a view or a table:

```{.delightql .am file=schema.dql}
// schema.dql
long_tracks(*) :- track(*), milliseconds > 600000

(~~ddl:"_internal"
  imprinting(*) :- _(entity, materialization, extent @ "long_tracks", "view", "permanent")
~~)
```

```delightql
mount!("example.sqlite", "data::production")(*)
consult!("schema.dql", "lib::schema")(*)
imprint!("lib::schema", "data::production")(*)
data::production.long_tracks(*)
```

Imprinting:

1. Validates that all entities can resolve against the target (strict validation)
2. Generates DDL (`CREATE VIEW`, `CREATE TABLE`)
3. Executes DDL on the target database
4. Entities now exist permanently in the data namespace
5. Consumes the source: `lib::schema` is vacated, and its definitions are
   archived beside the target as `data::production::_0_blueprint`

### Grounding and Imprinting {.dqlh}

Grounding and imprinting are highly related: where
grounding proves compatibility, imprinting makes it permanent.

If `data::production` grounded into `lib::analytics` is valid grounding, then `imprint!("lib::analytics", "data::production")(*)` is valid imprinting. The grounding operation proves that the derived namespace can bind against the data namespace. Imprinting persists that binding.
