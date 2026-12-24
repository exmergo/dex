**A metric can declare the limit its value is held to, and `dex maintain verify`
checks it.** Write `limit` beside the metric with a `min`, a `max` or both and the
`period` it covers, such as the last complete month or the last 30 days, and
optionally `group_by` to hold every group to it. `maintain verify` computes the
metric through its own semantic layer. A value outside the limit is the new
finding `metric_out_of_bounds`, with the value, the limit and the period. A metric
that could not be computed is `unchecked` with a reason, never within its limit.

- It works for dbt, SLayer, Cube, Databricks Metric Views and Snowflake Semantic
  Views, with or without a dbt project. An Apache Ossie limit is read and reported
  as unchecked, since Ossie has no query runtime.
- Databricks and Snowflake view files accept no extra keys, so their limits go in a
  companion file beside the view (`orders.dex.yaml` beside `orders.yaml`).
- On a billed connector the queries are part of the one offer `maintain verify`
  makes, and nothing runs until it is confirmed. dbt Cloud runs its own queries,
  which Dex cannot cap, so they are sent only with the new `--api` flag; `--local`
  has Dex run them from the repository instead.
- `explore semantic list` shows each limit under `annotations`, and `maintain
  semantic` reports a changed limit as drift.
