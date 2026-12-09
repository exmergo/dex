**Dagster's run history as an incident source.** `dex maintain incidents` reads
a third source, `dagster`, where `orchestration.instance.url` names an instance:
its newest runs (as many as `--invocations`), each check execution of a dbt test
an observation and each run's commit read from the `dagster/git-sha` and
`dex/git-sha` tags alone (`commit_basis: orchestrator`). No instance reports
`dagster: missing`, never an empty history. Where Elementary recorded the dbt
invocation a Dagster run executed, Elementary's row stands and Dagster supplies
the commit. The Dex Dagster component now tags each run it executes with
`dex/git-sha`, runs dbt with `ORCHESTRATOR=dagster` and `JOB_RUN_ID=<run id>`
so Elementary records the run, and names each check's dbt test in its graph
file.
