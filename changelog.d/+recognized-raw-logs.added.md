**`explore` recognizes a raw log by its column names, before any project declares
it.** `explore inventory`, `explore profile` and `explore map` report a table with
one seven-column layout as an append-only raw log, with its record key, order,
delete rule and latest complete load, read from the ledger beside it. `raw_log`
says `status: recognized` or `declared`, and a declaration always wins.
`transform plan --scaffold` writes the declaration and the staging model in one
plan. On a connector that bills, `explore inventory` stays free and may now carry
a priced `data.offer` for the ledger's read. The layout may change; the
declaration is the stable way to describe a log.
