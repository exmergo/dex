**Cron ranges whose start and end are equal are now refused.** Dagster's vendored
`croniter` expands an equal-end range such as `5-5` (or `5-5/2`) to the field's
whole cycle, while Dex read it as a single value. `valid_cron` now refuses any
equal-end range in any field, naming the field and the single value to write
instead.
