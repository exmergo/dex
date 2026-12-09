**A read-only reader of Dagster's run history.** `exmergo_dex_core.maintain.dagster_runs`
reads the newest runs of the Dagster or Dagster+ instance
`orchestration.instance.url` names, with the token from the variable
`orchestration.instance.token_env` names, through a field allowlist that never
requests event messages, error text, run config or tags, and bounded by a run
count (20 by default, at most 2,000, a larger ask cut and counted). An
unreachable instance, a refused token or an unrecognised answer is a reason code,
never an empty history. Counts and shares are typed (`exmergo_dex_core.readings`:
`Count` and `Ratio`). No command calls the reader yet. The `[dagster]` extra now
also installs `dagster-webserver`.
