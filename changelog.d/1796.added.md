**`dex mirror` copies a MotherDuck database into a local DuckDB file Dex
owns.** The allowlisted tables of `motherduck.database` are copied into
`.dex/mirror/<database>.duckdb`, whose three-part identifiers match the live
database's, so the file is the free dbt dev target for MotherDuck and an offline
copy every command reads once `duckdb.path` points at it; running it again
refreshes the copy, so a refresh then `maintain check` makes drift a cheap loop.
The copy is priced from free catalog metadata and asks before it spends, runs
under a watchdog that stops it when the budget runs out, is settled per table in
the spend ledger, and is swapped into place only when complete. A file at the
path that Dex did not create, or one another process holds open, is refused with
no flag to override it, and `.dex/mirror/` gets a `.gitignore` of `*`. Views are
skipped, flagged personal data is named, and the command is refused in
values-free mode.
