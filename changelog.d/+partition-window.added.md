**The plan that declares `partitions` writes the partition window into the
model's incremental branch, with the watermark kept as its fallback.** A
partitioned run passes dbt the vars `min_date` and `max_date`, and a model that
read neither ran its own watermark on every partition. Now the model's one
`{% if is_incremental() %}` branch becomes two arms: where both vars are passed,
the branch's watermark comparison is replaced by `>= min_date` and
`< max_date` on its column, every other predicate kept; where none is passed
(a plain `dbt build`, a run with no partition), the branch runs exactly as it
was written.

- `transform compare` compiles the model with `is_incremental()` false and never
  sees this branch, so the plan holds the rewrite itself: the fallback must be
  the original branch verbatim and the full build byte-unchanged. A rewrite that
  fails either check, Dex's or one written by hand in the same plan, is refused,
  naming the model, and no comparison is offered or owed for it.
- `partitions` is refused, naming why, where the window cannot be written: no
  single flat `{% if is_incremental() %}` branch, other jinja statements beside
  it, a `{{ this }}` outside it, no single watermark comparison in it, or one
  under an `OR`, a `NOT` or a `CASE`, or one on another clock than the
  partitions' column. A model that already reads both vars is accepted as
  written. The rewrite is jinja control flow, so a `--no-parse` plan refuses
  it.
- A window is selected whole on every run, so a partition run again loads it
  again. The rewrite is refused, naming `incremental_strategy` and
  `unique_key`, where that would add its rows twice: `append` (set, or the
  adapter's default, as on Postgres and Trino with no key) or `merge` or
  `delete+insert` with no `unique_key`. A strategy jinja decides is a warning,
  and so is `insert_overwrite` where it overwrites the whole table. Rows
  deleted upstream inside a window stay in the model.
- `partitions` at an `hour` grain is refused on a time column known to be a
  date (its YAML `data_type`, a cast in its SQL, or its profile): an hour's
  window compared with a date selects no row. Where the type cannot be read,
  the plan warns.
- `transform test --scaffold` reads the three programs the rewrite leaves and
  writes a third test, `test_<model>_window`, with `overrides: vars:` passing a
  window and rows on both of its edges.
- `obligations.incremental_replay` on a model declaring `partitions` is
  `satisfied` only where a window test and a watermark test both passed,
  otherwise `unchecked` with `no_window_test` or `no_watermark_test`. A test
  that does not override the vars inherits the project's. Other models read
  as before.
- `transform test --mutate` still compiles each mutant with the project's own
  vars, so it plants defects in the watermark arm only; the window test is the
  only check of the window arm.
