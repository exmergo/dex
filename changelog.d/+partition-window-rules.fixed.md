**The partition window's checks now reach every model that carries a window,
and read the window itself.**

- A model whose SQL already reads `min_date` and `max_date` is still accepted
  as written, but it is held to the replay rule the rewrite is: under
  `append`, or `merge` or `delete+insert` with no `unique_key`, it is refused,
  naming both fields. It is refused too where it reads the vars only outside
  its `{% if is_incremental() %}` branch, whose incremental run would keep its
  own filter, so a backfill of an old window skipped that window's rows.
- An edit to a model that already carries the window is held to the same
  checks as the rewrite, against the branch as it read before the window: it
  may change the window arm, never drop the fallback or change the full build.
  The window arm is read too: its `WHERE` has to AND `>= min_date` and
  `< max_date` on the partitions' column, so `where 1=1` or a closed `<=` is
  refused, naming the model.
- The partition column is followed along its whole path, through every CTE,
  subquery and `*` modifier, and the watermark's column is read in the SELECT
  that compares it. A CTE that shifts the clock under its own name, or a
  `* replace` of it, is now refused instead of windowing the unshifted clock,
  and a join that also outputs the other relation's clock under another name
  now rewrites instead of being refused as ambiguous.
