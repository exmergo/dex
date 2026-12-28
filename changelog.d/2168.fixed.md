**`transform remove column` now works when the column is the only one listed.** It leaves `columns: []` instead of an empty `columns:` key, which dbt refused to parse.
