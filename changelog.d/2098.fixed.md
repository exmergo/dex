**Missing-parent detection now handles ClickHouse 24.3+ analyzer errors and dbt
message headers.** ClickHouse's `Unknown table expression identifier '<name>'`
error now names the missing parent without claiming other tables echoed in the
`in scope` clause, and dbt's leading `Error in <kind> <name> (<path>)` header
is stripped before scanning so a parent-named folder in the model path is not
mistaken for a missing relation.
