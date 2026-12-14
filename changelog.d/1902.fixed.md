**Hand-edited `materialized_within` schedules no longer report an `outside_window`
divergence when their `fail_window` expires at the exact end of the judged year.**
Previously, a window ending on the one-year boundary was treated as passing
within the coming year, flagging a false miss for the gap before the next tick or
after the year's last tick. It is now treated as passing outside the year, with
no miss reported.
