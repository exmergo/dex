**Cadence tags split the checks between each materialization and a scheduled
job.** In a Dagster orchestration project, the Dex component leaves the
`dex_scheduled` tests and the monitors out of every materializing `dbt build`,
a `transform build` dev build through Dagster included, each excluded by a
selector that reaches that test alone, and builds a job of checks, with its
schedule, from each `jobs:` entry of `dex_schedule.yml`, named in Dagster
after the entry, the dbt project and a digest of the two
(`dex_scheduled_checks_<project>_<digest>`, and `_schedule` after it), so two
components in one code location load together. A job runs checks alone, so
it never materializes a model,
whatever its `select` reaches; one that reaches no held-out check is not built,
and the load says so. A held-out check (a monitor or a `dex_scheduled` test)
never blocks a child, since it runs only in the job; its failure is a failed
check in the job's run. `transform plan`
derives the `dex_scheduled_checks` job on `orchestration.scheduled_checks_cron`
in `orchestration.default_schedule.tz`, splices it into the schedule file with
the rest of the file kept byte for byte (a hand-edited job stands and is
reported), and shows its next ticks and its per-day price under
`data.orchestration.jobs`. A versioned model's tests are counted there as dbt
attaches them, once for each version that has the test, each priced over its
version's relation; a test over a model whose alias, schema or database the
plan changes is priced as unknown (`placement_changed`), so the job's price
is not complete. The schedule reader now refuses a job name beginning
with `__`, two job names differing only by case, an empty `select`, and a job
zone not written as the IANA database lists it. An ejected location holds the
same split.
