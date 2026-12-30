# Connector: MotherDuck

MotherDuck is DuckDB as a hosted service. Namespace: `database.schema.table`,
three parts, in DuckDB's dialect. Unlike the local DuckDB connector it bills
compute, so the cost paradigm is **compute time** in compute-seconds, priced by
the instance size the token runs on. Dex reads one database per project,
read-only, and dbt's dev builds run on MotherDuck too, into a dev schema of that
database, priced and confirmed like any other billed read.

Every command runs on MotherDuck, and the envelope's `connection` says so:

- **Reads.** The catalog (tables, views, columns, row counts and sizes) is
  free. Anything that reads rows (a profile, a query, a join or grain check)
  asks for confirmation with an estimate, runs inside the budget, and is
  settled in the spend ledger.
- **dbt builds.** `transform build --target dev` runs dbt on MotherDuck, into
  `motherduck.dev`. The build is priced before it runs, held to the confirmed
  budget, and settled from the time dbt reports. See [Builds](#builds).
- **The mirror is optional.** `dex mirror` keeps a free local copy of the
  database, which `explore` and `maintain` read only under
  `motherduck.read_from: mirror`. Nothing needs it. See
  [The mirror](#the-mirror).

## Authentication: one token, found like any other credential

One token serves Dex's reads and dbt's builds, as on every other warehouse. Dex
looks for it in this order:

1. `MOTHERDUCK_TOKEN`, then `motherduck_token`, in the environment;
2. a dbt profile output whose `path` is `md:` and which carries
   `motherduck_token` in its `settings` or in its path, as an `env_var`
   reference or a literal.

It never reads `.dex/config.yml`, a flag, or the MotherDuck CLI's saved login.
With no token found, every MotherDuck command refuses with
`reason: prerequisite` before anything opens. Without a token the MotherDuck
extension does not fail. It starts an interactive browser login instead, which
would block an agent.

The token never appears in an envelope, an error, the `.dex/` cache or a profile
Dex writes. `transform init` renders it as `{{ env_var('MOTHERDUCK_TOKEN') }}`,
and error text that quotes a JSON Web Token is redacted. `connect test` reports
under `auth` where the token came from and what it can do (`kind`:
`read_write`, `read_scaling` or `unknown`; `can_build`), never its value.

**Builds need a read/write token.** dbt writes the dev schema, and a
read-scaling token reads a replica that refuses every write. Dex reads the
token's kind from its own payload, unverified, and refuses a build with a
read-scaling token by name before dbt starts. A plan's compile only reads, so a
read-scaling token still serves it. A kind Dex cannot read is `unknown`, which
never refuses anything: dbt's own error stays the backstop.

**A read-scaling token still fits reads.** MotherDuck enforces it as read-only
on the server, and it runs on the separate read-scaling pool, so it never wakes
the read/write instance. A project that only explores and maintains can use one.
Read-scaling tokens come with MotherDuck's Business plan, so the read-scaling
checks above are covered by unit tests and have not been run on a live account.

A read-scaling token reads a **replica**, which lags the primary. A new table
took about 17 seconds to appear in testing, a new schema in an existing database
several minutes, and a brand-new database was refused for about a minute. A
writer can publish its changes at once with `CREATE SNAPSHOT OF <database>`, run
with a regular token; `dex mirror` then asks the replica for that snapshot
(`REFRESH DATABASE`) before it copies.

## Config

```yaml
# .dex/config.yml
connector: motherduck
motherduck:
  database: my_db          # one database, or the alias a share is attached under
  schemas: [main]          # the source allowlist; empty reads every schema
  dev: dbt_dev             # dbt's dev schema, in this database on MotherDuck
  prod: analytics          # where models build in production; catalog only
  instance: pulse          # pulse | standard | jumbo | mega | giga
  cooldown_seconds: null   # the billed cooldown, where it differs from the default
  compute_unit_price_usd: null
  read_from: live          # live | mirror: where explore and maintain read
  mirror: {path: .dex/mirror/my_db.duckdb}   # the default; only with dex mirror
budget:
  ceiling: 600
  session_ceiling: 3600  # cumulative seconds per UTC day
```

The validation rules:

- `database` is a plain identifier. A value carrying `md:`, a share URL, `?` or
  `=` is refused, so config cannot add a connection option.
- `instance` is the size of the instance **the token runs on**. For a
  read-scaling token that is the read-scaling size, not the read/write one. Dex
  cannot discover it with a read-scaling token, so it is declared here as a
  committed cost boundary.
- `cooldown_seconds` is refused on `pulse`, which has no cooldown. On every
  other size it ranges from 60 to 86400.
- `mirror.path` is relative to the repository root, resolves inside it
  (symlinks included), and is named `<database>.duckdb`.
- `read_from` is `live` or `mirror`. It moves `explore` and `maintain` only;
  dbt builds on MotherDuck under either, and a read of the dev schema
  (`--target dev`) is always live.
- `dev` is a schema of its own. `transform init` refuses one that is also in
  `schemas`, so dbt never builds into a source schema.

`--path` is refused for this connector.

Under `connector: duckdb`, a `--path` or `duckdb.path` that starts with `md:` or
`motherduck:` is refused. That spelling would open MotherDuck through the free
local adapter, with no cost guard.

## Scoping a command

`--scope <schema>` or `--scope <database>.<schema>` narrows `motherduck.schemas`
for one command. It never widens the allowlist, and naming another database is
refused. Inventory always filters to the configured database, and it hides
MotherDuck's `md_information_schema` and Dex's own `_dex_mirror` schema.

`--scope` narrows a billed read, so it is refused by name on a command that
reads the mirror, which is free and holds only the allowlisted schemas.

## Where a command runs

| Command | Runs on |
|---|---|
| `connect test`, `mirror` | MotherDuck |
| `explore ...`, `maintain ...` | MotherDuck, or the mirror under `read_from: mirror` |
| any command with `--target dev` | MotherDuck, reading `motherduck.dev` |
| `transform ...`, `semantic ...` | MotherDuck |

- **The dev schema is read with `--target dev`.** A query that names a
  relation in `motherduck.dev` without it is refused naming `--target dev`,
  since the dev schema is not a source. With it, the read is live and priced
  like any other.
- **Semantic layers.** The `semantic` authoring commands run on MotherDuck.
  A Cube or SLayer query is refused by name: MotherDuck speaks DuckDB's
  dialect, but no golden of the SQL either renders has been run on MotherDuck
  yet ([#1821](https://github.com/exmergo/dex/issues/1821)).
- **`read_from: mirror`** sends `explore` and `maintain` to the mirror, for
  free offline work. Such a command sees the project through the DuckDB
  connector: its envelope reports `connection.connector: duckdb`, the mirror's
  path, `mirror_of: <database>` and `cost.paradigm: free_local`. Before the
  mirror exists it refuses with `reason: prerequisite`, naming `dex mirror`.
- **A library caller** applies the same rule with
  `connect.served_from_mirror(config, group, subcommand, target_dev=...)` and
  `DexEngine.serve_from_mirror()`.

## Shares

A read-scaling token cannot `ATTACH` a share. Attach it to the workspace once,
outside Dex, with a regular token:

```sql
ATTACH 'md:_share/<name>/<uuid>' AS my_share;
```

The attachment persists in the workspace. Then set `database: my_share`. The
read-scaling token reads it like an owned database: inventory, a priced profile
and a priced query all run against the alias, and `dex mirror` copies it the
same way. Dex itself never runs `ATTACH` against the workspace. The replica can
take a moment to see a share that was just attached; a command run in that
window fails to open it and succeeds on the next try.

## Cost model

| Instance | Billed for | Minimum | Cooldown (billed) |
|---|---|---|---|
| `pulse` | per query, in Compute Units | 1 CU-second per query | none |
| `standard` | wall clock, per second | 1 minute | 60 s by default, 60 s to 24 h |
| `jumbo` | wall clock, per second | 1 minute | 60 s by default |
| `mega` | wall clock, per second | 1 minute | 300 s by default |
| `giga` | wall clock, per second | 1 minute | 600 s by default |

An estimate is in compute-seconds:

- **A statement** is priced from the compressed bytes of the tables it reads,
  at 200 MiB per second, and never under one second. A view stores nothing, so
  it is priced from the tables its definition reads.
- **A profile** is one such statement per 50 columns of each table.
- On `pulse` that is the whole estimate: each statement bills at least one
  CU-second, and there is no cooldown.
- On every other size, the instance stays up, billed, for its cooldown after
  the command's last statement. That tail belongs to the command, so it is
  added once, as a line of its own in the ask, and settled as the ledger line
  `(instance cooldown)`, on a failed command too. A command that scanned
  nothing owes none. The cooldown is at least 60 seconds, so the one-minute
  minimum is always covered by it.

On `pulse` the estimate can read low for a command that runs more statements
than it priced: each statement bills at least one CU-second, and a command's
smaller follow-up statements are not all in the estimate. Checked live, an
`explore map` priced at one second settled at two. The settlement is the
measured figure, and the ceiling still binds.

Dex counts one cooldown per command. Two commands inside one cooldown window
share an instance that is already up, so the ledger errs high there; a
read-scaling token cannot read the usage views that would show it.

The dollar translation uses `compute_unit_price_usd` when it is set, and the
us-east-1 list price for the size otherwise. `data.spend` carries it as
`usd_billed`.

**The budget binds on the server.** Each statement is charged against the
confirmed budget before it runs. A watchdog interrupts it when the budget runs
out, which cancels the work on MotherDuck, and the refusal says how long it
ran. The watchdog's cap is what the command booked, so a statement books up to
four times its estimate where the ceiling has room: a join priced at its
one-second floor is given four seconds, and only what it ran for is billed. A
statement that needs longer than that is refused rather than left to run; raise
`--budget` where the ceiling is what bound it, or narrow the statement.

A profile's follow-up scans (an exact distinct count for a near-unique column,
composite-key probes, value domains) are not in the estimate. They run only
while the confirmed ceiling has room, each at least one second on `pulse`, and
a scan the ceiling cannot cover is skipped with a note on the dataset. A
profile can therefore settle above its estimate and never above its ceiling.

Spend is settled from measured wall time, floored at one second per statement
on `pulse`. That is the time the client waited, which is at or above what the
instance executed. A read-scaling token cannot read MotherDuck's usage views,
so `estimate_quality` is `approximate`.

The catalog reads (`duckdb_tables()`, `duckdb_views()`, `duckdb_columns()`,
`pragma_storage_info`) never appear as billed instance queries, so inventory and
`connect test` are free. A table's size is its storage blocks times the 256 KiB
block size, which is exact for a large table and high for a small one. Its row
count is `estimated_size`, which is exact until rows are deleted: MotherDuck
keeps counting deleted rows until the table is compacted, so inventory can read
high after a delete. A profile's own scan counts the rows, and that exact count
replaces the estimate in the profile. A view has no catalog count at all: a
profile gives it one, and a command that reads only metadata (`maintain volume`)
names it as not compared.

## Builds

`transform init <name>` under `connector: motherduck` writes the project with
one dev output on MotherDuck itself:

```yaml
<name>:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "md:<database>"                    # motherduck.database
      schema: dbt_dev                          # motherduck.dev
      settings:
        motherduck_token: "{{ env_var('MOTHERDUCK_TOKEN') }}"
```

It needs `motherduck.database` in `.dex/config.yml` first
(`dex config set connector motherduck motherduck.database <name> --confirm`)
and takes no `--path`. The profile reads the token with `env_var` and never
holds it. Then build with `transform build --target dev`.

The dev-target preflight holds the profile to the config on every build and
compile, for free:

- the output's `path` has to be `md:<motherduck.database>`, and its `schema`
  `motherduck.dev`; a profile that drifted is refused with the output above
  spelled out, to write by hand or as a `profiles_yml` edit through
  `transform plan`;
- the token dbt will use has to exist, and for a build it has to be able to
  write (see [Authentication](#authentication-one-token-found-like-any-other-credential));
- the database has to open with the token: dbt creates the dev schema on the
  first build but never the database, so a database the token cannot open is
  refused by name, and a dev schema that does not exist yet is a note;
- an output pointing at the local mirror is refused: `dex mirror` replaces that
  file whole on every refresh, so a build in it would be lost.

Under any other connector, a profile output whose `path` starts with `md:` or
`motherduck:` is refused by name, since nothing would price a build there. A
prod target is refused as on every connector (`dbt_prod_target`).

**What a build costs.** A build is priced before it runs, by a free
`dbt compile` of each node, each node priced as a statement over what it reads
(see [Cost model](#cost-model)). On a wall-clock size the command's cooldown is
one more line. Unconfirmed, it returns `needs_confirmation`; confirmed, it runs
inside `--budget`.

**What binds it.** dbt-duckdb takes no statement timeout Dex can set, so Dex
holds dbt to the confirmed budget on the wall clock. dbt gets everything the
budget has left after the cooldown, not just the estimate, and the deadline
spans every dbt invocation the build makes. When it runs out, Dex first
interrupts dbt's running statement on MotherDuck
(`md_interrupt_server_connection`, found by the query comment dbt puts on each
statement, which names the profile and the target), then stops dbt and every
process under it. The build is refused, naming what it ran and what happened on
MotherDuck; models it finished stay built.

- **Threads.** With `threads` above one, dbt runs models at once and each is
  billed for its own time, so each thread gets its share of the clock and
  their sum stays inside the budget.
- **Through Dagster.** A build that runs through the Dex Dagster component is
  held to the same deadline, with the same interrupt, under Dagster's own
  watchdog.
- **The query comment.** The interrupt finds dbt's statements by the comment
  dbt puts at their start, so a `dbt_project.yml` that changes it
  (`query-comment` with a comment of its own, none, or `append: true`) is
  refused before dbt starts. `append: false` and `job-label` are fine.
- **One build per dev schema.** Two builds of the same profile and target
  write the same dev schema, so they would collide there before the interrupt
  could tell their statements apart.

Checked live on a `pulse` instance (2026-12): stopping dbt alone left its
statement running on MotherDuck for about 20 seconds, until MotherDuck noticed
the disconnect, billing all of it. With the interrupt first, the statement was
gone 0.1 seconds after the stop.

**What it settles at.** A finished build settles from the execution time dbt
reports for each node, floored at one CU-second per node on `pulse`, plus the
cooldown line on a wall-clock size. A stopped build settles at the larger of
the time each thread ran and the models dbt reported finished (each floored at
one CU-second on `pulse`) plus the one still running, and adds any time a
statement lingered after the stop. The 15-second budget in the live check
included dbt's own start-up, during which nothing runs on MotherDuck.

Verification after a build (`--verify`) gets only what dbt left of the budget.

Generated tests (`declarations.render_tests`) are priced per production run
against the token's database, as on every connector.

## The shape of a JSON column

`explore shape <relation> --column <column>` reads the live table with DuckDB's own
statement, priced in compute-seconds and confirmed
([Pricing the shape of a JSON column](cost-controls.md#pricing-the-shape-of-a-json-column)). Every row is read.
Under `read_from: mirror` it reads the local copy instead, and is free.

## The mirror

The mirror is optional. `dex mirror` copies the allowlisted **tables** of the
database into `.dex/mirror/<database>.duckdb`, or into
`motherduck.mirror.path`, as a free, offline copy that `explore` and `maintain`
read under `motherduck.read_from: mirror`. dbt never builds in it. Views are
listed under `data.skipped`.

The file's name makes `current_database()` the source database's name, so the
copy's three-part identifiers match the live ones, and a live read and a mirror
read share one `.dex/` cache:

- **One cache.** A profile taken on either side serves the other, and
  switching between them replaces nothing. A profile taken on the mirror is
  dated by the mirror's last refresh, not by the clock, since that is how old
  its data is: once the mirror is older than `profile_freshness_hours`, a live
  profile takes its own rather than reusing it.
- **As old as the last refresh.** What the mirror holds is as old as the last
  `dex mirror`, and views are not in it.

**Switching to the mirror.** `dex config set motherduck.read_from mirror
--confirm` sends `explore` and `maintain` there; `transform` still runs on
MotherDuck. An older project with `connector: duckdb` and `duckdb.path` set to
the mirror still reads the file as a plain local DuckDB, and `dex mirror` still
refreshes it.

How a run goes:

- **Unconfirmed**, it returns `needs_confirmation` with a line per table.
- **Confirmed**, it copies each table under the budget, then writes the
  manifest and swaps the finished file into place in one rename.
- **Run again**, it refreshes the copy in place.

The safeguards:

- **Ownership.** The file holds a `_dex_mirror.manifest` table, and a sidecar,
  `<database>.mirror.json`, sits beside it. A refresh replaces the file only
  when both name the same mirror. Any other file at the path is refused with
  `reason: guard`, and no flag overrides that. A file another process holds
  open (another dex command, or a client of your own) is refused the same way.
- **Atomicity.** The copy is written to a hidden partial file and swapped in
  only when complete. A failure or a budget overrun deletes the partial file
  and its `.wal`, and the previous mirror stays as it was.
- **Git.** The mirror writes `.dex/mirror/.gitignore` containing `*` before any
  copy exists. It never edits your own `.gitignore`. A `motherduck.mirror.path`
  outside `.dex/mirror/` is refused unless git already ignores the file, its
  partial copies (`.<database>.partial-*`) and its sidecar.
- **One run at a time.** A lock beside the file refuses a second `dex mirror` of
  the same database while one runs. Just before the swap, the file is checked
  again for a writer that opened it during the copy.
- **Personal data.** Values are copied as they are, since `explore` reads the
  columns. No value enters an envelope. `data.pii_columns` lists the flags
  the `.dex/` map holds for the copied tables, with a warning. The command is
  refused in values-free mode.
- **The source stays read-only.** The source is `ATTACH`ed `READ_ONLY` from a
  local connection, never opened on its own, so a write through it is refused
  by DuckDB. Each copy's `SELECT` is built from catalog identifiers and checked
  as SELECT-only.

**Timing.** A copy is bound by the download, not by compute. In testing, 3.25
million rows (84 MB of storage) took 157 seconds on the clock but 6 seconds of
Pulse execution, about 0.55 MB/s on the clock. The copy is therefore priced
from its storage bytes at a conservative 512 KiB/s, plus 2 seconds per table
for the round trip, and settled from measured wall time. The watchdog's cap is
bounded by what the command booked, so each copy books up to four times its
line where the ceiling has room, and a copy slower than its estimate still
finishes inside the budget.

- On `pulse`, the wall time is well above what MotherDuck bills, so the ledger
  errs high.
- On a wall-clock size, wall time is what bills.

A watchdog interrupts a copy when the budget runs out, which cancels the work
on the server.

**The replica.** On a read-scaling token the copy reads the replica, so
`refreshed_at` is when the copy ran, not a promise that it matches the primary.

A refresh followed by `dex maintain check` makes drift in a fast-moving source a
cheap loop: snapshot once, then refresh and check.

## Versions

Install `exmergo-dex-core[motherduck]`. It pins `duckdb>=1.5,<2.1`, because
MotherDuck supports a bounded window of client releases. The extension installs
itself into `~/.duckdb/extensions/` the first time `md:` opens, which needs the
network once. `connect test` reports the extension's version.

## Testing

The unit tests stand a local DuckDB file in for `md:<database>`, through the
adapter's injectable connect and the mirror's injectable attach target, so they
need no network. The live tests carry the `motherduck` marker and are skipped
unless `DEX_TEST_MOTHERDUCK_TOKEN` (a read-scaling token) is set, with
`DEX_TEST_MOTHERDUCK_DATABASE` naming a small database. A build needs a
read/write token, so the live tests cover reads. They bill a few
compute-seconds on a `pulse` instance. The `motherduck` job of the integration
workflow runs them once the repository variable `DEX_MOTHERDUCK_CI` is set;
`scripts/setup_motherduck_ci.sh` does the one-time setup (`CONTRIBUTING.md`).
