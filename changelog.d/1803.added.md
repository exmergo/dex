**`dex transform orchestration eject` writes the Dex Dagster component out as
Python.** One plan, applied with `dex transform apply`, replaces the
component's `defs.yaml` with `dex_dbt_assets.py`, a `@dbt_assets` module the
team owns whose translator reads `dex_schedule.yml`, and marks the
orchestration project ejected in `dex_ejected.yml`. The module loads the same
assets, conditions, freshness policies and blocking checks as the component.
What it does not carry (the diagnosis sensor, the graph file) is named in the
plan and the marker, and a second eject is refused.
