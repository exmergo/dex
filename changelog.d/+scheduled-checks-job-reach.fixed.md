**`transform plan` names and prices the other tests a scheduled-checks job
runs.** dagster-dbt selects each of a job's checks by its test's fully
qualified name, which dbt reads as a prefix, with its default eager selection:
another test of the same name, a test in a folder of that name, and every test
of a model a name reaches ran on the job's schedule too, outside its price. The
Dex component now reads those tests once per job and op with dbt's own
selection, records them per job in its graph file
(`scheduled_checks.jobs[].reached`) and logs them at load, an ejected location
included. The plan lists them under each job (`data.orchestration.jobs[].reached`,
and `data.orchestration.job_reach`), and the derived job's price counts them,
priced after the code-location load in one call (`price.reached`,
`by_test[].reached`). Where the plan cannot read them (`--no-parse`, an ejected
location, no Dex component, a graph file not written, unreadable or built from
another schedule, or a plan that stores nothing because every edit matches the
tree), the derived job's price is no longer `complete`, and
`price.reach.reason_code` says why. A plan that loads its code location and
whose job reaches nothing beyond its own checks prices it as before.
