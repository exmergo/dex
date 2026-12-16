**A job's ticks are read in order and once, and whether it fires is read at
its first tick.** In a zone whose clocks go back, the plan's `next_ticks` for a
job could list a later tick before an earlier one and miss one: `0,30 * * * *`
in `Europe/Rome` after `2027-10-31T00:00:00Z` read `01:00Z, 00:30Z, 01:30Z`,
where Dagster ticks `00:30Z, 01:00Z, 01:30Z`. On the day the clocks go
forward, two skipped times that Dagster fires once, at the instant the gap
ends, were read as two ticks: `0,30 2 * * *` in `Europe/Rome` listed
`2027-03-28T01:00Z` twice, and the coming year's count, and so
`runs_per_day_average` and the job's price, read one run too many on each
spring-forward day. The ticks are now Dagster's, in order and each instant once,
for the job's `next_ticks`, `runs_per_day` and `runs_per_day_average`, and for
the deadlines `maintain` reads a trigger against.

The Dex component and an ejected location read whether a job never fires by
whether the coming year holds a first tick, rather than by counting every tick
of it on each load, over half a million for a `* * * * *` job. A cron with no
tick in the coming year (`0 3 29 2 *` from a year with no 29 February) is still
built and logged as never firing.
