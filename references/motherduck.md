# Connector: MotherDuck

MotherDuck is DuckDB as a hosted service. Namespace: `database.schema.table`,
three parts, in DuckDB's dialect. Unlike the local DuckDB connector it bills
compute, so the cost paradigm is **compute time** in compute-seconds, priced by
the instance size the token runs on. Dex reads one database per project,
read-only, and never writes to MotherDuck: dbt builds into a local copy that
`dex mirror` keeps.

Two things are available today:

- **Live catalog reads.** `connect test` and `explore inventory` read the
  catalog (tables, views, columns, row counts and sizes), which MotherDuck
  serves from synced metadata and does not bill.
- **`dex mirror`.** It copies the allowlisted tables into a local DuckDB file
  Dex owns. Pointing `duckdb.path` at that file runs every other command
  locally and free.

Anything that reads rows on MotherDuck itself (a profile, a query) is refused
by name for now, and the refusal points at `dex mirror`.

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

`--path` is refused for this connector.

Under `connector: duckdb`, a `--path` or `duckdb.path` that starts with `md:` or
`motherduck:` is refused. That spelling would open MotherDuck through the free
local adapter, with no cost guard.

## Scoping a command

`--scope <schema>` or `--scope <database>.<schema>` narrows `motherduck.schemas`
for one command. It never widens the allowlist, and naming another database is
refused. Inventory always filters to the configured database, and it hides
MotherDuck's `md_information_schema` and Dex's own `_dex_mirror` schema.

## Shares

A read-scaling token cannot `ATTACH` a share. Attach it to the workspace once,
outside Dex, with a regular token:

```sql
ATTACH 'md:_share/<name>/<uuid>' AS my_share;
```

The attachment persists in the workspace. Then set `database: my_share`. The
read-scaling token reads it like an owned database, and `dex mirror` copies it
the same way. Dex itself never runs `ATTACH` against the workspace.

## Cost model

| Instance | Billed for | Minimum | Cooldown (billed) |
|---|---|---|---|
| `pulse` | per query, in Compute Units | 1 CU-second per query | none |
| `standard` | wall clock, per second | 1 minute | 60 s by default, 60 s to 24 h |
| `jumbo` | wall clock, per second | 1 minute | 60 s by default |
| `mega` | wall clock, per second | 1 minute | 300 s by default |
| `giga` | wall clock, per second | 1 minute | 600 s by default |

An estimate is in compute-seconds:

- On `pulse`, each statement is priced separately, at least one second each,
  with no cooldown line.
- On every other size, the statements are summed, the cooldown is added as a
  line of its own, and the command is topped up to the one-minute minimum as
  another line. The idle tail is always stated, never hidden.

The dollar translation uses `compute_unit_price_usd` when it is set, and the
us-east-1 list price for the size otherwise.

The catalog reads (`duckdb_tables()`, `duckdb_views()`, `duckdb_columns()`,
`pragma_storage_info`) never appear as billed instance queries, so inventory and
`connect test` are free. A table's size is its storage blocks times the 256 KiB
block size, which is exact for a large table and high for a small one. Its row
count is `estimated_size`, which is exact until rows are deleted: MotherDuck
keeps counting deleted rows until the table is compacted, so inventory can read
high after a delete. The mirror reports the rows it actually copied.

`estimate_quality` is `approximate`. A read-scaling token cannot read
MotherDuck's usage views, so spend is settled from measured wall time.

## The mirror

`dex mirror` copies the allowlisted **tables** of the database into
`.dex/mirror/<database>.duckdb`, or into `motherduck.mirror.path`. Views are
listed under `data.skipped`.

The file's name makes `current_database()` the source database's name, so the
copy's three-part identifiers match the live ones. That makes it:

- **the dbt dev target.** dbt builds inside the mirror, locally and free, into
  the schema its dev output names (set it to `motherduck.dev`; see below), and
  never writes to MotherDuck.
- **a free, offline copy.** After
  `dex config set connector duckdb duckdb.path .dex/mirror/<database>.duckdb --confirm`,
  every command reads it like any local DuckDB file. `dex mirror` still
  refreshes it from that config.

**Pointing dbt at the mirror.** `dex mirror` does not write a dbt profile, and
`transform init --connector motherduck` is not available yet. Set it up once:

1. Point Dex at the mirror:
   `dex config set connector duckdb duckdb.path .dex/mirror/<database>.duckdb --confirm`.
   The dev-target preflight refuses a DuckDB profile while the connector is
   `motherduck`.
2. Give the dbt project a `type: duckdb` dev output whose `path` is the same
   file, and set its `schema` to the dev schema you want (for example
   `dbt_dev`). `transform init --connector duckdb` writes the output with the
   path but no schema, so dbt builds into `main`. A profile's `path` resolves
   from the dbt project's folder, unlike `duckdb.path`, which resolves from the
   repository root: from `shop/`, it is `../.dex/mirror/<database>.duckdb`.

`motherduck.dev` names the dev schema, but nothing renders it into the profile
yet.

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
`DEX_TEST_MOTHERDUCK_DATABASE` naming a small database.
