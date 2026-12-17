**The schedule a plan derives describes the project as the plan leaves it,
not as the last compiled manifest saw it.** Where the plan restated something
the manifest also records, the manifest used to win, so the written
`dex_schedule.yml` could name a model the project no longer builds, and the Dex
component refused to load it.

- A `dbt_project.yml` edit that drops a folder from `model-paths` takes its
  models out of the schedule, and one that adds a folder brings its models in.
- A model whose SQL or YAML entry the plan edits (or every model, where the plan
  changes the `models:` config or a path of `dbt_project.yml`) is read from the
  files as the plan leaves them: a model the plan enables, or turns from
  `ephemeral` into a table, gets its entry. An unedited model keeps the
  manifest's answer.
- A source's relation is the manifest's only where it agrees with the source's
  YAML. A source that keeps its name but changes its `identifier`, schema or
  database is read from the YAML, or is unknown where the YAML names no
  database, never the old table's.
- A hand-kept entry under a model's bare name stands for the version that name
  builds once the plan versions the model, so no second entry is derived for the
  same model. The divergence names the version under `stands_for`.
