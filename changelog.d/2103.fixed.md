**Renaming a column keeps the name of a semantic dimension or entity built on
it.** `transform rename column` renamed a dimension or entity that had no `expr`
along with its column, so `agg_time_dimension` and metric filters pointed at a
name that was gone and dbt could fail to parse the project. The rename now keeps
the name and adds `expr` with the new column.
