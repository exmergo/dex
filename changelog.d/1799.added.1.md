**dbt under `connector: motherduck` builds into the local mirror, with no
config switch.** `transform init` writes a `type: duckdb` dev output on the file
`dex mirror` keeps, building into `motherduck.dev`. Every `transform` command
but `init`, the `semantic` authoring commands and any command given
`--target dev` then run on that mirror, free, while `explore` and `maintain`
keep reading MotherDuck; `motherduck.read_from: mirror` sends those to the
mirror too. Both reads share one `.dex/` cache. A profile whose path names
`md:`, or whose schema is not `motherduck.dev`, is refused, and so is a build
before the mirror exists, naming `dex mirror`. dbt has no route to MotherDuck.
