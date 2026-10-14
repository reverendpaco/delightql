# delightql-duckdb

The DuckDB adapter for the [DelightQL](https://delightql.org) library:
install it beside `delightql` to open DuckDB databases from your own
program.

```python
import delightql, delightql_duckdb

with delightql.Database("lake.duckdb", adapter_dir=delightql_duckdb.adapter_dir()) as db:
    columns, rows = db.execute("orders(*) |> #(id)")
```

```js
const { Database } = require('delightql');
const { adapterDir } = require('delightql-duckdb');

const db = new Database('lake.duckdb', { adapterDir: adapterDir() });
const { columns, rows } = db.execute('orders(*) |> #(id)');
db.close();
```

The package holds one executable, `dql-fatboy-duckdb`, with DuckDB compiled
in; the library starts it when a handle's database is a DuckDB file and
ends it when the handle closes. Nothing is added to `PATH`. The library and
the adapter are installed and upgraded on their own; whether the two can
talk is settled by their protocol handshake when the adapter starts, and a
mismatch is a refusal that says so.

For the `dql` command line, which carries this adapter beside it, see
`delightql-cli`.

Source: https://github.com/reverendpaco/delightql
