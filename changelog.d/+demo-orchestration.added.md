**`dex demo` writes a runnable orchestration project, so `dex demo` then
`dg dev` runs the demo's dbt project under Dagster, offline.** Beside the dbt
project the demo writes `demo_project/orchestration/`, a Dagster project whose
one component is Dex's dbt component, with the `dex_schedule.yml` that
`transform plan` derives for the same tree: one mart, `fct_landed_shipments`, with a
daily 07:00 `Europe/Rome` deadline on its capture time and no test, scheduled at
05:00 in that zone, and the `shipments` source observed through its
`loaded_at_field`. The component names a `prod` target of its own profile (a
schema of the same DuckDB file, never Dex's dev namespace), installs no package
at load, and leaves the seeded build in `target/` alone, and telemetry is off.
`demo_project/dagster_home/` is the `DAGSTER_HOME` the printed `dg dev` sets, so
its run history persists. `.dex/config.yml` names `orchestration.path` alone;
the next steps after `dg dev` name the two settings left to the user,
`dex config set orchestration.instance.url http://localhost:3000/graphql`, which
points `maintain incidents` at that history, and
`dex config set orchestration.vendor dagster`, without which a later
`transform plan` behaves as before. Every file is
a create diff in `diffs` and listed in `data.created`. Every connector extra
installs Dagster; where it is missing the demo writes the same files and names
its install before `dg dev`, and it imports no Dagster either way. A failure writing any file after the
dbt project removes everything the demo wrote, and an existing `demo_project/`
(a file, a link, an empty folder, or one holding only `orchestration/`) is
refused before anything is written.
