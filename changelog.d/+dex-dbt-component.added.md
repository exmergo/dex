**A Dex dbt component for Dagster, which applies `dex_schedule.yml`.**
`exmergo_dex_core.dagster.DexDbtProjectComponent` (the `[dagster]` extra) is
`dagster_dbt.DbtProjectComponent` plus the schedule file: each model's entry
becomes its automation condition (`on_cron` in the entry's zone, with
`all_deps_blocking_checks_passed()`, or `any_downstream_conditions()`) and its
freshness policy (`FreshnessPolicy.cron` for `materialized_by`,
`FreshnessPolicy.time_window` for `materialized_within`), and a dbt test's
check blocks its children exactly when the test's severity is `error`. An `on_cron` condition ignores the dbt sources
no `observation` entry names, since nothing ever updates them and the model
reading one would otherwise never run; the keys it ignored are recorded. The
schedule file's version 1 schema, and what it refuses to load (naming the
entry), live in `exmergo_dex_core.orchestration_schedule`, which needs no
Dagster. At load the component writes the graph it built beside the schedule
file (`dex_schedule.graph.json`), refuses any template but
`{{ context.project_root }}` and a non-credential `{{ env.DEX_* }}` or
`{{ env.DBT_* }}` in `target`, `project` or `schedule` (and refuses
`post_processing` and `template_vars_module`), pins values-free mode and the committed daily ceiling for
the process, and builds its engine on the store its `store` attribute names. A
deployment load refuses Dex's dev target; only Dex's own build, in-process,
loads on it. `references/orchestration.md` describes the file and the
component.
