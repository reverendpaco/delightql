# delightql-cli

The `dql` command line for [DelightQL](https://delightql.org), a query
language that transpiles to SQL.

```sh
pip install delightql-cli        # or: npm install --global delightql-cli
dql query --db app.sqlite "users(*)"
dql query --db analytics.duckdb "orders(*)"    # DuckDB, through the adapter installed beside dql
dql --help
```

To use DelightQL from your own program, see `delightql`.

Source: https://github.com/reverendpaco/delightql
