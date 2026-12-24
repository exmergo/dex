**`maintain reconcile` plans the repair of selected findings.**
`--finding <finding_id>` and `--relation <name>`, or
`DexEngine.reconcile(findings=..., relations=...)`, return a plan that holds only
those findings' edits, so one drift finding can be one reviewable change. Plans
that write no file in common apply in any order. `data.selection` names the
findings left out that the plan repairs too, because they need the same edit, and
the files they still need edited. A name that matches no finding is refused. Every
result that stores a plan now lists the findings each plan answers under
`data.answers`, and each proposal carries its `finding_ids`.
