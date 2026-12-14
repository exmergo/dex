**The Dex Dagster component observes its sources, so a chain runs because its
data arrived.** For each source whose `dex_schedule.yml` entry is
`trigger: observation`, the component defines an observable source asset and
registers a sensor, `dex_observe_<dbt project>`, that probes it no more often
than `orchestration.observation.minimum_interval`. The probe is the statement
the plan already prices, now counts only, since the component pins values-free
mode: the rows whose `loaded_at_field` falls in a window from a UTC midnight,
and the sum of their seconds after it. A window whose count or sum changed
since the last tick gives the source a new data version, which a consumer's
`on_cron` or `downstream` condition reads as new data; a tick that reads the
same window changes nothing and nothing runs. A `metadata` probe reads
BigQuery's free last-modified time and books no ledger row; DuckDB, which keeps
none and bills nothing, reads the scan instead, and a billed connector with no
free last-modified time records the tick `unchecked: metadata_unavailable`.
Every statement goes through the query firewall and the cost gate, and on a
billed connector runs only under the committed `budget.ceiling`. A tick that
could not read is recorded `unchecked` with its reason (`no_committed_budget`,
`over_ceiling`, `refused`, ...), never as no new data, and spends nothing. Each
tick writes one `dex_observation` entry (`dex.dagster.observation` version 1,
with its JSON schema) of codes and counts. `orchestration.observation.enabled:
false` turns every observation off, and consumers keep their cron.
`DexEngine.observe_codes` is the library entry the sensor calls, admitted in
values-free mode.
