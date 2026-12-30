**Column lineage no longer loses a column read by an arrow inside a function.** On DuckDB
and Postgres, `coalesce(payload -> 'a', ...)` was taken for a lambda: `payload` was
missing and the answer still read complete. A list unnested in a DuckDB select list now
counts as deciding the rows.
