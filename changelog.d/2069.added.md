**Every maintain finding carries a stable `finding_id`.** Findings from
`maintain check`, `schema`, `volume`, `grain`, `semantic` and `verify`, and from
`transform build --verify`, name themselves the same way on every run while the
divergence lasts, whatever happens to their size, severity or wording, and no two
in a report share one. A host can report a finding once and close it when it is
gone. The command contract lists what each code's identity is computed from, also
as `DriftCode.<CODE>.identity`. `join_orphans_increased` now carries its
`from_columns` and `to_columns`, and build-status findings carry the node's `unique_id`.
