# Connector: MotherDuck

MotherDuck is DuckDB as a hosted service. Namespace: `database.schema.table`,
three parts, in DuckDB's dialect. Unlike the local DuckDB connector it bills
compute, so the cost paradigm is **compute time** in compute-seconds, priced by
the instance size the token runs on. Dex reads one database per project,
read-only, and never writes to MotherDuck: dbt builds into a local copy that
`dex mirror` keeps.

Each command runs in one of two places, and the envelope's `connection` says
which:

- **On MotherDuck, live and priced.** `connect test`, and by default every
  `explore` and `maintain` command. The catalog (tables, views, columns, row
  counts and sizes) is free. Anything that reads rows (a profile, a query, a
  join or grain check) asks for confirmation with an estimate, runs inside the
  budget, and is settled in the spend ledger.
- **On the local mirror, free.** Every `transform` command but `init`, the
  `semantic` authoring commands, and any command given `--target dev`. dbt
  never builds on MotherDuck: it builds into a copy of the database that
  `dex mirror` writes. See [Where a command runs](#where-a-command-runs).

## Authentication: a token in the environment, nothing else

Dex reads the token from `MOTHERDUCK_TOKEN`, or `motherduck_token`, in the
environment, and from nowhere else: never `.dex/config.yml`, never a flag, and
never the MotherDuck CLI's saved login.

With neither variable set, every MotherDuck command refuses with
`reason: prerequisite` before anything opens. Without a token the MotherDuck
extension does not fail. It starts an interactive browser login instead, which
would block an agent. The token never appears in an envelope, an error or the
`.dex/` cache. Error text that quotes a JSON Web Token is redacted, and dbt
children started by Dex never inherit either variable.

**Use a read-scaling token.** MotherDuck enforces it as read-only on the server:
even a writable open attaches databases read-only. It also runs on the separate
read-scaling pool, so it never wakes the read/write instance. A regular token
works too, since Dex always opens read-only, but then only Dex's own guard
stands between the session and a write.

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
  dev: dbt_dev             # dbt's dev schema, inside the local mirror
  prod: analytics          # where models build in production; catalog only
  instance: pulse          # pulse | standard | jumbo | mega | giga
  cooldown_seconds: null   # the billed cooldown, where it differs from the default
  compute_unit_price_usd: null
  read_from: live          # live | mirror: where explore and maintain read
  mirror: {path: .dex/mirror/my_db.duckdb}   # the default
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
  dbt runs on the mirror under either.
- `dev` is a schema of its own. `transform init` refuses one that is also in
  `schemas`, since a refresh of the mirror would replace it.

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
runs on the mirror, which is free and holds only the allowlisted schemas.

## Where a command runs

| Command | Runs on |
|---|---|
| `connect test`, `mirror` | MotherDuck |
| `explore ...`, `maintain ...` | MotherDuck, or the mirror under `read_from: mirror` |
| any command with `--target dev` | the mirror |
| `transform init` | neither: it writes the profile |
| every other `transform ...`, `semantic ...` | the mirror |

A command that runs on the mirror sees the project through the DuckDB
connector: its envelope reports `connection.connector: duckdb`, the mirror's
path, `mirror_of: <database>` and `cost.paradigm: free_local`. Nothing is
written to `.dex/config.yml`, which keeps saying `connector: motherduck`.

- **One cache.** The mirror's file is named after the database, so a table has
  the same three-part name in both places. A profile taken on either side
  serves the other, and switching between them replaces nothing. A profile
  taken on the mirror is dated by the mirror's last refresh, not by the clock,
  since that is how old its data is: once the mirror is older than
  `profile_freshness_hours`, a live profile takes its own rather than reusing
  it.
- **The dev schema is only in the mirror.** A live query that names a relation
  in `motherduck.dev` is refused naming `--target dev`, which reads it from the
  mirror. `maintain snapshot` leaves those relations out of the baseline and
  says how many, so a later live `maintain check` does not report dbt's own
  models as dropped tables.
- **Before the mirror exists**, a command that needs it (a plan, a build, a
  compare, a test, anything with `--target dev`) refuses with
  `reason: prerequisite`, naming `dex mirror`. Repository-only commands
  (`transform plans`, `references`, `export`, semantic authoring) run without
  one.
- **`read_from: mirror`** sends `explore` and `maintain` to the mirror too, for
  free offline work. What they read is as old as the last `dex mirror`, and
  views are not in it, since the mirror copies tables only.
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

## The mirror

`dex mirror` copies the allowlisted **tables** of the database into
`.dex/mirror/<database>.duckdb`, or into `motherduck.mirror.path`. Views are
listed under `data.skipped`.

The file's name makes `current_database()` the source database's name, so the
copy's three-part identifiers match the live ones. That makes it:

- **the dbt dev target.** dbt builds inside the mirror, locally and free, into
  `motherduck.dev`, and never writes to MotherDuck.
- **a free, offline copy** for `explore` and `maintain`, under
  `motherduck.read_from: mirror`.

**Pointing dbt at the mirror.** `transform init <name>` under
`connector: motherduck` writes the project with one dev output:

```yaml
<name>:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ../.dex/mirror/<database>.duckdb   # relative to the dbt project
      schema: dbt_dev                          # motherduck.dev
```

It needs `motherduck.database` in `.dex/config.yml` first
(`dex config set connector motherduck motherduck.database <name> --confirm`),
takes no `--path`, and names no `md:` target and no token. Then run
`dex mirror`, and build with `transform build --target dev`.

The dev-target preflight holds the profile to the config on every build and
compile:

- the output's `path` has to be the mirror, and its `schema` `motherduck.dev`;
- an output whose `path` starts with `md:` or `motherduck:` is refused by name,
  whatever the target is called, so a hand-edited profile gives dbt no route to
  MotherDuck;
- a mirror that does not exist yet is refused naming `dex mirror`, since dbt
  would otherwise create an empty file there that `dex mirror` then refuses to
  replace.

A prod target is refused as on every connector (`dbt_prod_target`), and Dex
withholds the token from every dbt process it starts.

An existing project keeps working the older way too: with
`connector: duckdb` and `duckdb.path` set to the mirror, every command reads the
file as a plain local DuckDB, and `dex mirror` still refreshes it.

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
  open (a running dbt build, say) is refused the same way.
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
- **The dev schema.** A refresh replaces the file, which drops what dbt built.
  `data.dropped_dev_relations` counts those relations, and a warning names the
  rebuild.
- **Personal data.** Values are copied as they are, since the dbt models need
  the columns. No value enters an envelope. `data.pii_columns` lists the flags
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
`DEX_TEST_MOTHERDUCK_DATABASE` naming a small database. They bill a few
compute-seconds on a `pulse` instance. The `motherduck` job of the integration
workflow runs them once the repository variable `DEX_MOTHERDUCK_CI` is set;
`scripts/setup_motherduck_ci.sh` does the one-time setup (`CONTRIBUTING.md`).
