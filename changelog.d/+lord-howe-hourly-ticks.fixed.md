**An hourly schedule in `Australia/Lord_Howe` now ticks where Dagster ticks
it.** An unrestricted cron firing every hour (`0 * * * *`) is placed at its
minute past each UTC hour, as Dagster's iterator places it, instead of on the
local clock. Across the half-hour clock changes the maintain heartbeat
therefore holds 192 ticks in each of the eight-day windows from 2026-04-02
and 2026-10-01, where it held 191 and 193, and the plan's schedule view reads
the same ticks. A cron naming a fixed local hour keeps its local meaning, and
UTC and whole-hour zones such as `Europe/Rome` tick as before, both passes of
a repeated hour included.
