**A `motherduck` connector reads one MotherDuck database's catalog, priced by
instance size.** `connector: motherduck` with a `motherduck` block (`database`,
a `schemas` allowlist, and the `instance` the token runs on) makes
`connect test` and `explore inventory` read tables, columns, row counts and
sizes from free catalog metadata, and prices compute per query on `pulse` and as
wall clock plus a stated cooldown and a one-minute minimum on every other size.
The token comes from `MOTHERDUCK_TOKEN` or `motherduck_token` alone; with
neither set every command refuses before anything opens, so the extension never
starts a browser login. dbt never builds on MotherDuck, and reading rows live is
refused for now, naming `dex mirror`. Install the `[motherduck]` extra.
