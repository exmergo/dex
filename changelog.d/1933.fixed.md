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

A plan whose payload writes `dex_schedule.yml` itself is no longer refused for
an `orchestration.scheduled_checks_cron` naming no day that exists
(`0 3 31 2 *`), which that plan does not apply. It is made, with the setting's error under
`data.orchestration.notes`, and its jobs are read as written: Dex's job as
`not_compared`, a new `status` on `data.orchestration.jobs`, with no
`settings`, and any other as `hand_added`. A plan that derives the job from the
setting is still refused, naming it.
