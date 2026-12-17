**The schedule derivation keeps a reliable record of what Dex last wrote, so
a hand edit is never overwritten and a generated entry is never kept as a hand
edit.**

- The plan is pinned to `dex_schedule.yml` as the derivation read it, an absent
  file included. A save between that read and the plan's storage now refuses
  the plan, naming the file, instead of being overwritten on apply with no
  conflict.
- The derivation is stored in the same write as the plan. A store that cannot
  write it stores no plan, where a plan used to be stored without its record.
- A plan document carries the derivation inside its digest, and
  `transform apply --plan-file` records it in the checkout's plan store where
  there is one. A 07:00, then 08:00 through `--plan-file`, then 09:00 sequence
  now ends at 09:00, with no divergence.
- An entry removed by hand is recorded apart from the derivation, so it stays
  removed, and reported, across a plan where nothing derives it.
