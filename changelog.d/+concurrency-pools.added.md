**The Dex Dagster component puts its dbt assets in a concurrency pool derived from the connector.** The pool is `dex/<connector>`, or the `op.pool` in `defs.yaml`, or the new `orchestration.pool.name`. On DuckDB, whose file takes one writer, it is held to a limit of 1. Elsewhere the limit is `orchestration.pool.limit` where it is set, and none where it is not.

Dagster keeps a pool's limit on the instance, so the operator sets it with `dagster instance concurrency set <pool> <limit>`. Where a limit is required, a run refuses before dbt starts if the instance holds no limit for the pool, or a larger one. The refusal names that command.

`connect test` now reports `concurrent_writers: 1` among DuckDB's capabilities. The graph file records the pool. The pool adds to the store's spend lock and does not replace it.
