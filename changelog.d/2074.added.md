**A maintain baseline records the commit and configuration it was taken at.**
`maintain snapshot` records the commit checked out, the project files that commit
did not hold, and a digest of the settings that decide what a check reads, such as
the source allowlist. `maintain check`, `schema`, `volume`, `grain` and `semantic`
report both under `data.baseline`, compare them with the current ones, and warn when
the configuration differs. A baseline from an earlier release still loads and reads
`not_recorded`.
