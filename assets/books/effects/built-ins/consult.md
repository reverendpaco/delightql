# Consult {.dqlh}

## consult! {.dqlh}

`consult!(path, ns)` reads the definitions file at `path` into a new
namespace `ns` and executes the file's liminal space as it loads.
The definitions are addressable by their qualified names; `enlist!`
makes them available without qualification.

Consultation and name visibility are distinct from grounding: a groundable
library's free table references are bound by `ground!` (see [Grounding]).
The rule below instead names its data dependency explicitly as `main.track`.

A relative path resolves against the session's base directory, not the
directory of the file that names it.

```{.delightql .am file=mylib.dql}
// mylib.dql
long_tracks(*) :- main.track(*), milliseconds > 600000
```

```delightql
consult!("mylib.dql", "mylib")(*)
enlist!("mylib")(*)
long_tracks(*) |> (name, milliseconds)
```

One consulted source owns one namespace. Consulting into a name that
already holds a consulted namespace refuses rather than merging; reload
it with `reconsult!` or remove it with `unconsult!`.

## reconsult! {.dqlh}

`reconsult!(ns)` reads the namespace's file again and replaces the
namespace whole: the next statement sees the new definitions, while a
statement already running keeps the ones it began with.
`reconsult!(ns, path)` reads a different file into the same namespace.

```delightql
consult!("mylib.dql", "mylib")(*)
reconsult!("mylib")(*)
```

## unconsult! {.dqlh}

`unconsult!(ns)` removes a consulted namespace. It refuses, naming the
blockers, while a definition outside the namespace still depends on it
or another namespace stands beneath it.

```delightql
consult!("mylib.dql", "mylib")(*)
unconsult!("mylib")(*)
```

## consult_tree! {.dqlh}

`consult_tree!(path, ns)` consults every `.dql` file under the
directory `path`, one namespace per file beneath `ns`:
`consult_tree!("lib", "lib")(*)` makes `lib/top.dql` the namespace
`lib::top` and `lib/sub/speed.dql` the namespace `lib::sub::speed`. The
receipt's `returned` column lists each file with the namespace it
became.
