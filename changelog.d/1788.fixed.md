**Range, row and tuple column types no longer read as numeric.** A Postgres
`int4range`, a Trino `row(...)`, a ClickHouse `Tuple(...)` and a container
under a `Nullable(...)` or `LowCardinality(...)` wrapper were read as scalar
numbers because their element spellings carry a numeric hint, so
`maintain verify`, `explore profile`'s min/max and the column monitor
decision treated a container as a number. Those spellings now read
non-numeric, and the `dex_unit_range` test reads a number the same way
`is_numeric_type` does.
