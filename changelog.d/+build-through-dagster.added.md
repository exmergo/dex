**`transform build` materializes an orchestration plan through Dagster on the
dev target.** With `orchestration.vendor` set, `transform build --for-plan`
(or `--for-plan-file`) on a plan that writes a file under `orchestration.path`
loads the code location in Dex's own process, in the Dex component's
`dev_build` mode, on an ephemeral Dagster instance, and materializes the models
the plan edits and those whose `dex_schedule.yml` entry it adds or changes,
narrowed by `--select` (a `--select` naming none of them is refused, never built
as everything). For that load only the component sets Dex's dev target, reads
the manifest Dex parsed on it into the build's artifact directory, writes its
run's artifacts there, and runs dbt `build` with the build's own flags and the
environment Dex's own dbt child gets, the variables Dex withholds left out. It
reads no defs state, writes no graph file, and leaves `DAGSTER_HOME` untouched.
`assert_dev_target` runs first, and `--cold-deps`, a missing `[dagster]` extra,
and an ejected, plain-dbt or component-less code location are refused before
anything is built or Dagster imported; the cost preflight prices the run as it
prices a dbt build. `data.completion.orchestration` says the build ran in
`dev_build` (read from the `dex/load_mode` metadata each materialization
carries) and holds each selected model as Dagster and dbt ran it (`built`,
`skipped`, `failed`, `not_run`, `not_an_asset`, `disagrees`) with the blocking
checks that failed; a disagreement between Dagster's events and dbt's run
results makes the build `built_unverified` (`orchestration_disagrees`), and so
does a selected model the run did not build (`orchestration_not_built`). Only
the selected dbt assets and their own dbt tests' checks run: a team's own asset
check on a dbt key, and the deployment's `include_metadata` queries, do not. A
dbt still running at the build's cap, or when the build is interrupted, is
stopped, and an interrupted build runs nothing after it. Every other build runs
as it always has.
