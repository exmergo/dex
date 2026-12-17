**A cron's two day fields combine as Dagster combines them.** A schedule
whose day of month or day of week is stepped from `*` was read as firing only
where both fields match, so `maintain incidents` missed most of the runs
Dagster fires for `0 0 */2 * 1`, which it fires on odd days and on Mondays,
and for `0 0 1 * */2`. The plan's schedule view read `0 0 */2 * 0-6` as every
day, where Dagster fires it on odd days only. Both now read the fields as
Dagster's iterator does: a day field restricts nothing where one of its items
is a bare `*`, or where it names every day and the other day field holds a
`*`, and where both fields restrict the days, a day fires where either
matches. This holds for the missed runs and deadlines `maintain` reads, and for
the plan's `next_ticks`, `runs_per_day` and the window checks of a hand-edited
trigger.
