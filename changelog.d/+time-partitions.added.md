**An incremental model can declare time partitions, and the Dex component
builds it as its own partitioned assets.** A model-level declaration field,
`partitions: {grain: day | hour, start: <YYYY-MM-DD>, column?}`, says an
orchestrator builds the model in UTC day or hour partitions from `start`, cut
on its `role: time` column (`column` names it where the model has several).
`transform plan` refuses it, naming the field, on a model dbt does not
materialize `incremental` (read from its `config()`, its YAML `config` and
`dbt_project.yml`'s folder config) and on a model with no time column, or
several with none named. It renders to `config.meta.dex.partitions`, and with
orchestration on the derivation carries it onto the model's `dex_schedule.yml`
entry, which the schedule reader now reads (`grain`, `start`, `column`) instead
of refusing. The Dex component builds each such model apart from the rest of
the project, partitioned daily or hourly in UTC with a single-run backfill
policy, and passes each run's window to dbt as the vars `min_date` (inclusive)
and `max_date` (exclusive): a 90-day backfill is one dbt invocation, a one-day
materialization passes that day and the next. A `partitions` entry on a model
the manifest does not materialize incremental refuses to load, naming it. The
ejected module builds the same partitioned assets. `transform build` through
Dagster builds such a model unpartitioned, as plain `dbt build` does, and names
it under `data.completion.orchestration.partitions_not_exercised`. Declaring
partitions does not rewrite the model's SQL.
