**Dex no longer takes Python modules or `uv` settings from the repository it runs
in.** The skill wrappers and the plan-time dbt compile start Python with the working
directory off the import path, and the wrappers no longer read a `uv.toml` or
`pyproject.toml` found there. Your own `uv` configuration still applies. A custom
`project.format`, `cache.backend` or `semantic.vendor` kept as a loose file at the
repository root stops resolving: install it, or put its directory on `PYTHONPATH`.
Agents that start the engine by hand should run `python -P -m exmergo_dex_core`.
