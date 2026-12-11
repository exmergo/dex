**`dex transform init --orchestrator dagster` writes a Dagster code location
around the dbt project.** One command writes a Dagster Components project under
`orchestration.path` (`orchestration` by default), as create diffs: a `dg`
`pyproject.toml` depending on `exmergo-dex-core[dagster,<connector>]`, the
package `dg dev` loads, the Dex dbt component's `defs.yaml` over the dbt
project, and an empty `dex_schedule.yml`. With a name and `--connector` it
writes the dbt project too; the flag alone writes the orchestration project
around the dbt project the repository already has.

It never overwrites. An existing Dagster project at the path is refused,
naming the adoption route: commit its folder as `orchestration.path` and run it
again, and the component's `defs.yaml` is the one file written. A component
file already in the component's folder is refused, and a file of a partial
earlier scaffold is kept and named under `data.orchestration.found`. An
`orchestration.path` inside one of the dbt project's paths is refused, since
dbt reads any YAML there. It writes no orchestration setting:
`orchestration.vendor` and `orchestration.path` are proposed as one
`dex config set` under `data.orchestration.config.command`. The schedule
starts with no entries: the next `transform plan` that edits the dbt project
derives them from the declarations.

Nothing is half written either. A write that fails or is interrupted part way
removes what it made, and puts back a `.dex/config.yml` it replaced; that
holds for a plain `transform init` too, which used to leave the files written
before the failure, so that running it again was refused. A config the failed
write did not replace is left as it was, never rewritten, and a link it found
at `.dex/config.yml` is put back as a link. Where the config cannot be put
back, the error raised says so and names it. A link already at a
path the dbt project would be written to, dangling or not, is refused like any
other existing file.

The component names the committed `dbt_prod_target` as its dbt target, or
`{{ env.DBT_TARGET }}` where none is committed, so a deployment sets
`DBT_TARGET`. `dex init` now lists the command as an optional next step
(`data.orchestration`) and writes none of it.
