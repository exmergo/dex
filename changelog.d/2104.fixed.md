**Renaming a column now renames a nested semantic `expr` that reads it.** In
dbt's latest semantic-layer spec, `transform rename column` left a simple
metric's or a `derived_semantics` dimension's or entity's bare `expr` on the
old column name and reported success, so the metric read a column the model no
longer had. The bare `expr` is now renamed with its column, as a measure's is
in the older spelling. A computed `expr` naming the column, and a simple
metric with no `expr` whose name is the column, are refused with each line
named instead of being left behind.
