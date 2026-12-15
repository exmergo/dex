**Partition replay ignores window vars scoped to dependencies.** Plan warnings
and replay now count inherited `min_date` and `max_date` only from global vars
and the root project's own package vars, so a watermark test is no longer
mistaken for a window test because a dependency sets those vars.
