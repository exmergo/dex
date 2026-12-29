**`transform build` keeps the warehouse's own id for each statement dbt ran.**
dbt reports the BigQuery job id and the Snowflake, Databricks, Trino or
ClickHouse query id of every node, and Dex dropped them, so a build whose spend
was unknown or disputed had nothing to look up in the warehouse. Each node in
`data.nodes` and `data.evidence.nodes` now carries `provider_operation_id`, and
the row in `.dex/spend.jsonl` that settles the run lists them under a new key,
`operation_ids`, which is `null` on every other row. Where dbt reports no id
(Postgres and Redshift among them), the field is absent and a note says so
([#585](https://github.com/exmergo/dex/issues/585)).
