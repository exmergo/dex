**A column monitor is no longer written on a numeric type Elementary does not
list.** Elementary 0.26.1 computes a column monitor only on the types its
per-adapter lists name as numeric, so on a DuckDB `VARINT`, a Snowflake
`DECFLOAT`, or a ClickHouse 128-bit or 256-bit integer or `BFloat16` column it
computed no metric. The plan now withholds the monitor as
`type_not_monitored`, and reports one Dex wrote earlier as stale.
