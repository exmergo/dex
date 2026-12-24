**A maintain finding that is by design can be acknowledged, with a reason.** List it
under `maintain.acknowledged_findings` in `.dex/config.yml` and it moves from
`findings` to `data.acknowledged` in `maintain check`, `maintain verify` and
`transform build --verify`, and a scheduled Dagster check passes with the reason
`acknowledged`. The finding returns when its measured share moves by more than
`maintain.acknowledged_tolerance` (five points by default, or the entry's own
`tolerance`). Only findings with such a share qualify: sparse joins, mostly NULL
columns, lost rows and multiplied rows.
