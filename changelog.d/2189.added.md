**`explore lineage` traces columns.** `--column fct_orders.total` follows one
column back to its sources, and with `--downstream` to every model that reads it.
`--columns` adds the same detail to every edge: which columns feed each output,
which only decide the rows (a filter, a join, a grouping), and which the SQL names
with no use found. It is read from the SQL dbt compiled into the manifest, so it is
free and opens no connection. An edge is never guessed: what Dex cannot trace is
listed under `indeterminate` with a reason, and `completeness` reads `incomplete`.
The Python API takes `columns` and `column`.
