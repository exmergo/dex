**Partition plans and incremental replay ignore a dependency's window vars.**
Setting `min_date` or `max_date` only for another package in `dbt_project.yml`
could trigger a misleading plan warning and make a watermark test count as
a window test or neither. Only global vars and the root project's own vars
now count.
