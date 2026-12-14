**Dex verify runs as non-blocking asset checks on each dbt model's asset.** The
Dex Dagster component reads, from the manifest, one claim per fact `maintain
verify` can judge on a model and gives each its own check. The free classes
(the relation exists, the columns against `schema.yml`, the catalog row count
against the driving parent) run after every materialization, in
`dex_verify_<dbt project>`. The paid ones (declared grain, units, additivity,
population filters and parent, history, freshness and deadlines, and join
coverage on a model reading two or more relations) run in the
`dex_scheduled_checks` job, in `dex_verify_scheduled_<dbt project>`, and get no
result in a run that materializes. On a connector that bills, they run only
under the committed `budget.ceiling`; with none each is `unchecked:
no_committed_budget` and nothing opens, an unreadable ledger is `unchecked:
ledger_unreachable`, and a project that never answered the one-time
cumulative-ceiling question is `unchecked: session_ceiling_undecided`. Each check is named and keyed by a hash of the claim it
checks, so moving a file keeps it and changing the fact starts a new one. A
claim verify did not measure is `unchecked` with its reason, never a pass. A
`high` finding is an `ERROR`, every other a `WARN`, and no check blocks. Each
result carries one `dex_verify` entry (`dex.dagster.verify` version 1, with its
JSON schema) of codes, counts and manifest identifiers. `DexEngine.verify_codes`
is the library entry the checks call, admitted in values-free mode. The Dagster run-history reader counts these checks apart
(`data.sources.dagster.dex_checks`) rather than as unmapped dbt tests.
