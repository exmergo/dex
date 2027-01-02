**A Python host can import and catch what `DexEngine`'s transform and semantic
methods refuse with.** `BuildFailedError`, `DbtParseError`, `DbtRunError`,
`EditValidationError`, `DevTargetError` and `DbtProjectError` are importable from
`exmergo_dex_core`, and two kinds of builtin exception no longer escape:

- A semantic payload whose `metrics:` or `semantic_models:` is present and not a
  list (`metrics: 3`) is refused with `EditValidationError`, naming the file and
  the key, and so is a `models:` that is not one on `semantic define`, `update`
  and `plan`. It raised `TypeError`, and the CLI reported `reason: internal`;
  the reason is now `request`. An empty key still reads as an absent one. A section
  written as `{}`, `0`, `false` or `''` is refused too, where it was read as
  absent: delete the key, or write `[]`. dbt refuses each of these as well.
- `apply`, `ground`, `export_plan`, `classify` and `compare`, called with no plan
  id and nothing pending, raise `PlanNotFoundError`. It is now a `ValueError` as
  well, so code that catches the bare `ValueError` they raised before keeps
  working.

A `metrics:` or `semantic_models:` that is not a list in a file already in the
project no longer fails every semantic plan with a `TypeError` that names no file.
`semantic define`, `update` and `plan` now pass over the file and name it in a
warning, as they do for a file that is not valid YAML, which they passed over
without saying so.
