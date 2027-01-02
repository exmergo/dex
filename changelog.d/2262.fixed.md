**Dagster builds a scheduled model that reads a dbt seed or a snapshot, and runs
the snapshot with it.**

A model on a cron that read a seed or a snapshot, directly or through a
`downstream` or an ephemeral model, was never built: it waited for a parent that
nothing updates. Now no model waits for a seed. Load a seed once; until then, the
run of a model that reads it fails because its table does not exist. If a job of
yours reloads a seed, run it before the models that read it are due: they no
longer wait for the load, or for the seed's tests.

Snapshots now run with the models that read them, at each of those models'
ticks. You will see these runs in your warehouse and Dagster+ bills, and
`data.orchestration.credits` on a plan counts them. If you run your snapshots in
a job of your own, drop that job, or they run twice ("When seeds and snapshots
run" in `references/orchestration.md` says how to keep it). A snapshot that no
scheduled model reads still does not run.

An ejected Dagster project keeps the code it was ejected with. Only a project
ejected from this release on has the new behavior.
