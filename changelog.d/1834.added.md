**Dagster's runs are held to the schedule the project declared.** `maintain
incidents` lays the Dagster runs on the timeline's `orchestrator` heartbeat and
reads the cron and zone `dex_schedule.yml` states for each model, so a missed
run is a tick no run filled rather than a gap guessed from past runs, and runs
started by hand between ticks are not read as a schedule. Each model's missed
runs are a count and its on-time share a ratio, both `unchecked` with the
reason where the instance could not be read.
