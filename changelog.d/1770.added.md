**`dex explore lineage` returns the project graph, and what a plan reached in it.**
It reads the dbt manifest on disk: sources, models, seeds, snapshots, semantic
models and metrics, with typed edges, each node's declared grain, population
shape, PII flags and attached tests. `--select` takes dbt selection syntax with
`--upstream`/`--downstream` depth, and refuses a method only dbt evaluates.
`--for-plan` marks each node edited, reached or outside, with the comparison and
build evidence for each, and `unchecked` with a reason code where nothing checked
it. Free, connectionless and values-free; the payload is versioned and validates
against a JSON schema shipped in the package. `DexEngine.lineage()` returns the
same payload.
