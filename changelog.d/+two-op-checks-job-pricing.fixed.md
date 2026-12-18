**A scheduled-checks job on two dbt ops is priced for each build that runs a
test.** dagster-dbt runs a job of checks alone as one `dbt build` per op, so a
job whose checks sit on the unpartitioned dbt assets and on a partitions group
runs two builds. The plan priced each test once: a test both builds run was
counted for one run, and a check of one op that the other op's build also runs
was not counted again at all, while the per-day price still read complete.

Each reached test in `data.orchestration.jobs[].price.by_test` now carries
`runs`, the number of the job's builds that run it, and `price.per_run` counts
its estimate that many times. A check of the job that another op's build runs
again is now listed under the job's `reached` with `own: true`, and in `by_test`
a second time beside its own entry, so `price.tests` counts it twice and
`price.reached` counts it; the load check's `job_reach` lists it among the
job's tests. The plan's warning and the load's log name it as an own check run
a second time. A job whose checks sit on one op reads and is priced as before.
