**Naming one BigQuery table no longer fetches the metadata of every table in scope.**
`explore profile <table>` resolved its argument from the full inventory, which on
BigQuery calls `tables.get` once per table, so a command naming one table of 419
waited about 95 seconds before its first query. Names now resolve from the table
listing alone, and only the tables named are fetched. Exact identifiers,
`dataset.table` suffixes and bare names resolve as before, with the same messages
for an unknown or ambiguous name.
