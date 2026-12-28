**A source table can be declared an append-only raw log.** `meta.dex.raw_log` on a
dbt source table states what identifies a record, which version is newest, what a
deletion looks like and which loads were complete, with every column name an argument.
`transform plan` refuses one it cannot read with the path of the key and a
`reason_code`. `explore profile` and `explore map` with `--use-project` report the log
with its key, order, delete rule and the age of its latest complete load, and no longer
call its repeating record key broken. `maintain verify` reports a declared column that
does not exist (`raw_log_column_missing`), a row with no key (`raw_log_key_null`) and a
latest complete load older than the declared limit, or none (`raw_log_load_stale`),
reading only the relation that records loads. `maintain semantic` reports a change to
the declaration, and `maintain grain` no longer reports a log's keys as lost. A host
runs the checks in values-free mode through `DexEngine.verify_codes` with the claims
`raw_log_claims` lists, and `DexEngine.settled_spend()` now returns what that call
billed.
