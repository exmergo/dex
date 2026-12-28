**`explore query` follows a PII flag through every way of renaming or choosing a
column.** A column list on a subquery, CTE or table alias, `UNION BY NAME`, a star's
`REPLACE` or `EXCLUDE`, `COLUMNS(...)` and a column chosen by position could return a
flagged column's values. These queries are now refused when a flagged column may
reach the output, and still run over unflagged ones. A quoted CTE name that could
also mean a cached table is refused with the fix. Reported by @davehasacat.
