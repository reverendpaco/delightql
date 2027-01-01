# Release notes

## alpha.2

Changes since alpha.1 (2026-10-13). A line marked **breaking** means a query
that ran on alpha.1 now refuses or answers differently.

### Reworked syntax

- **One neck, and a divider.** A definition above a query is written with
  `:-`, as in a definition file, and a line of `=====` separates a query's
  definitions from the query. `:` is no longer a definition neck; the label
  shorthand `body : name` keeps it. **breaking**
- **A dashed separator stands on its own line.** Three or more dashes part a
  heading from its rows only on a line of their own. On one line the
  separator is `@`: `_(a, b @ 1, 2)`. **breaking**
- **Paths lose their braces.** `card:{.from.city}` is now `card:.from.city`.
  Patterns keep theirs: `payload ~= { .buyer.email }`. **breaking**
- **A dash touching a path refuses.** `c:.a-1` and `c:.first-name` refuse;
  write `c:."a-1"` for the key or `c:.a - 1` for the subtraction. **breaking**
- **`&` is removed from a call's parentheses.** Use a comma for one row, a
  table `_( )` or a block for several. `&` and `&&` along declared edges are
  unchanged. **breaking**
- **The reshape pivots take their values first and their data last**, so a
  piped call needs no `@`: `data(*) |> pivot("Maths"; "Music")(*)`.
  **breaking**
- **A drill-down follows a table or a pipe step.** `t(*), x > 3 .items(*)`
  refuses; write `t(, x > 3).items(*)` or `t(*).items(*), x > 3`.
  **breaking**
- **Write the `@` when piping into a database function.**
  `x >> max:(0)` and `$(coalesce:(0))(sal)` refuse; write `max:(0, @)` or
  `max:(@, 0)`. Functions defined in DelightQL are unaffected. Before,
  `price >> round:(2)` ran as `round(2, price)`. **breaking**
- **A served relation that takes arguments is called with two groups**, as
  every other relation with arguments is: `name(arguments)(*)`. **breaking**

### New syntax

- **Blocks for table arguments.** `f(a, b){T}(*)` is `f(a, b, T)(*)`. A
  block holds a whole query, or bare rows (`f(a){"x"; "y"}(*)`), and may
  open with definitions of its own above a divider.
- **A value argument is any expression.** `show([1, 2])(*)`,
  `show({"w": 40})(*)`, `show(1 + 1)(*)`, `show(upper:(name))(*)`.
- **Facts, parameterized facts, constants and fact functions above a
  query.** What stands above a divider is what stands in a definition file.
- **Definitions inside definitions.** A definition's body may open with
  definitions of its own, ended by a divider of its own, to any depth.
- **Literals in function and predicate heads.** `fizz:(7) :- "lucky"` is
  `fizz:(n | n = 7) :- "lucky"`; `p(7) :- body` holds where the argument is
  7 and the body holds. Literals and names mix: `rate:("gold", n) :- n * 0.8`.
- **Short sparse fills.** In a row under a heading, `name@value` is the fill
  `_(name @ value)`. A fill in an anonymous table takes any expression.
- **Numbers.** An underscore may separate digits in every radix, fraction
  and exponent (`0xFF_FF`, `1e1_0`); a leading `-` belongs to a hex or octal
  number (`-0x10`); row bounds and ordinals read any spelling (`#<1_000`).
- **`+T(x)` on a table parameter** tests that relation, as `+r(x)` does.
- **A pivot's columns from facts.** Facts written above a query's `=====`
  name a pivot's columns when its `in` reads them: `rates(5; 6)` then
  `k in rates(*) |> %(g ~> max:(v) of :"{k}%")`. Facts from another file or
  an earlier statement do not.

### Changed behaviour

- **Case never matters in a name**, in backticks or out. `` `BirthDate` ``
  and `birthdate` are one name; a name is published as written. Two names
  that differ only by case can no longer be declared side by side.
  Strings, symbols and tree keys keep their case. **breaking**
- **Definition order decides nothing.** A definition above a divider may
  read one written below it, and a recursive relation's clauses may come in
  any order: the base clause is found by its body.
- **`in` over a written list is `=`, repeated.** `x in (1; null)` finds a
  NULL `x`. **breaking**
- **`+_( … )` is the written list.** `+_(h @ rows)` and `\+_(h @ rows)`
  match exactly as `h in (rows)` and `h not in (rows)` do, so a `null` row
  is found. Named tables, joins and relational `in r(*)` are unchanged.
  **breaking**
- **A shared name inside an interior refuses.**
  `employee(*), \+employee(, reports_to = employee_id)` silently compared a
  row with itself; it now refuses and teaches the alias. **breaking**
- **A fact standing alone is a fact.** A line such as `parent("a", "b")` is
  a row, never a query. Facts with no query after them, or with no divider
  before the query, refuse.
- **`null`, `true` and `false` are the literals.** Unquoted, they are no
  longer offered as column or parameter names; backticks spell the name.
  **breaking**
- **Malformed numbers refuse.** `23_22_`, `1__0` and `1_.5` were accepted. A
  hex or octal number must fit a 64-bit signed integer. **breaking**
- **PostgreSQL keeps a name as written.** A name with a capital is quoted in
  the generated SQL, so `_(BoBby @ 1)` publishes `BoBby`, not `bobby`, and a
  table created as `"Emp"("BirthDate")` can be read. **breaking**

### Bug fixes

- A pivot whose `in` reads a table parameter works when every table
  parameter names its columns: `f(W(w))(*) :- …, k in W(*) |> %(g ~> v of k)`.
- A comment before `~>` no longer loses the name after it:
  `… // note` then `~> count:(*) as people` publishes `people`.
- Positional self-reference in a recursive rule works:
  `ancestor(X, Y) :- ancestor(Z, Y), parent(X, Z)`.
- A relation of more than 500 facts answers, and 500 or more facts may seed
  a recursion.
- A condition that reads a merged key from inside a nested relation now
  filters after a left or right outer join; it removed no rows.
- A merge key heading a definition's body matches the parameter of that
  name, or refuses; the match was dropped.
- `users()+` and `users()\+` directly over an empty-parentheses read probe
  the source.
- A call whose first bare row held `null` no longer fails to parse or reads
  a column named `null`.
- `f:(null) :- 1` answered 1 for every argument; it now selects null.
- On PostgreSQL, a table holding two columns that differ only by case
  refuses with a message naming both, instead of reporting a bug in dql.
- **breaking** A second `=====` among a query's definitions is refused. It
  was accepted when the text below it was piped into a directive, and the
  definitions on both sides were silently merged into one block.

### Error messages

- SQL habits are named at the parse error: single quotes, `<>`, `||`, `&&`,
  `like`, `/* */`, `SELECT … FROM`, a call without its colon, a trailing
  comma, a leading decimal point, a dangling `;`.
- A missing `=====`, an extra `=====`, definitions with no query, and the
  old `:` neck each have their own message.
- Old path braces, a spaced path step, a misplaced block, a misplaced
  drill-down and `&` in a call each show the spelling to write instead.
- `not (…)` points at `!(…)`; `cast:` suggests the lowercase symbol; set
  operations name the columns only one side publishes.
- Recursion, implicit-aggregation and ambiguous-column refusals drop
  internal terms and name what to change.

### Documentation

- The book calls data stored in a cell "nested" (nested record, nested
  tuple, drill-down). "Interior" means a query continued inside a relation's
  parentheses.
- New book page on how numbers are written; new sections on literals in
  heads and on names inside parentheses. Examples throughout follow the new
  spellings.
