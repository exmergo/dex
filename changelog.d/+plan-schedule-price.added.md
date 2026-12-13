**`transform plan` shows the derived schedule's changed rows first, its
orphans, a trigger outside its window and what its probes cost.** With
`orchestration.vendor` set, the rows of `data.orchestration` put every row the
plan changes first. A model no trigger reaches, which a hand edit can leave,
is listed under `data.orchestration.orphans` with a warning naming the
declaration that would schedule it. An `on_cron` entry kept as a hand edit
whose ticks miss its own freshness window on some day of the coming year, the
clocks' changes included, is listed as a divergence with `reason:
outside_window`. Each observed source's probe is priced from the read its rung
makes, defined once in `exmergo_dex_core.orchestration_probe` for the
observation sensor to import: a `metadata` probe at the connector's own
declaration (free on DuckDB and BigQuery, the billing minimum on Redshift
Serverless, unknown where a connector declares nothing), a `scan` from the
relation's size in production's catalog, read from metadata alone, and a
`pruned` probe as unknown. `data.orchestration.probe_cost.per_day` multiplies
each per-tick estimate by the most ticks one day holds at
`orchestration.observation.minimum_interval`, and is `complete` only where
every source was priced; with `<connector>.prod` unset, nothing is priced.
