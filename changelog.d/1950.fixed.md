**A scheduled-checks job no longer builds a model.** dagster-dbt selects a job's
tests by their bare names, which dbt also reads as the folder of any model under
them. A job of a test `review` in `models/staging/` therefore built the model in
`models/staging/review/`, then failed, since Dagster had not selected it. A run
that selects checks and no asset, a check launched by hand included, now passes
`--resource-type test` to `dbt build`, for the Dex component and for an ejected
location, so it builds nothing.

The component adds the flag where its `cli_args` begin with `build`, the default.
Another test such a name reaches still runs in the job, and `transform plan`
names and prices it.
