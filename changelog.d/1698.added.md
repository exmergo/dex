**`dex init` proposes `dbt_prod_target` from the profile when adopting a
project.** Where `dbt_prod_target` is not set and exactly one profile output
beside the dev target has a name `transform build` refuses as production
(`prod`, `production`, `prd`, `live`, `release`, `main`, any case),
`data.prod_target` is `proposed` with the
`dex config set dbt_prod_target ... --comment` that sets it, listed as a
non-blocking missing input. Several such
outputs are listed under `candidates` with none chosen. Init reads output names
only and never writes the setting: `config set` shows the diff and writes on
`--confirm`.
