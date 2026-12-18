**`transform plan` loads the code location when only `dex` is on `PATH`.** A
`uv tool install` links only `dex`, so the plan's load check found no `dbt` and
refused every orchestration plan with a withheld message (#1973). The load now
puts the `dbt` and `dg` beside Dex's interpreter first on its `PATH`.
