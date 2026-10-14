# delightql

The library for [DelightQL](https://delightql.org), a query language that
transpiles to SQL: compile and run DelightQL queries from your own Node
program.

```js
const { Database } = require('delightql');

const db = new Database('app.sqlite');
const { columns, rows } = db.execute('users(*) |> (id, first_name)');
db.close();
```

npm installs only the `@delightql/lib-<platform>` package your machine needs.

A DuckDB database needs the adapter, installed beside the library as
[`delightql-duckdb`](https://www.npmjs.com/package/delightql-duckdb); the
library starts it when the handle opens and ends it when the handle closes:

```js
const { Database } = require('delightql');
const { adapterDir } = require('delightql-duckdb');

const db = new Database('lake.duckdb', { adapterDir: adapterDir() });
const { columns, rows } = db.execute('orders(*) |> #(id)');
db.close();
```

For the `dql` command line, see [`delightql-cli`](https://www.npmjs.com/package/delightql-cli).

Source: https://github.com/reverendpaco/delightql
