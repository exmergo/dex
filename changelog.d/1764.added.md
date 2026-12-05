**A `[dagster]` extra carries the Dagster runtime.** `pip install
"exmergo-dex-core[dagster]"` installs Dagster, dagster-dbt (with its dbt-core),
dagster-dg-cli and dagster-graphql, importable as `exmergo_dex_core.dagster`, the
first piece of running dex inside Dagster (#1716). `[all]` includes it. Without
the extra, importing that package refuses with `reason: prerequisite`, naming
the install, rather than failing with an ImportError, and no other part of the
engine imports Dagster, so every other install is unchanged.

The skill wrapper installs the extra wherever `.dex/config.yml` sets
`orchestration.vendor: dagster`, for every command and for `--warm`; without that
setting it resolves exactly the extras it did before.

Installing the extra holds dbt-core below 1.13 (dagster-dbt's cap) and typer
below 0.26 (dagster-dg-cli's).
