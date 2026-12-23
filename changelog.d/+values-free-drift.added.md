**Schema and volume drift run in values-free mode.** `maintain snapshot`,
`maintain schema` and `maintain volume` accept `--values-free`, and
`DexEngine.snapshot`, `schema_drift` and `volume_drift` accept
`result_mode="values_free"`, with the same payload. A baseline pinned in the mode
holds no minimum, maximum or value domain, and an enum type's labels only as a
digest, so it can be committed where values may not be public. A baseline that
does hold values is read without them, and `data.baseline.values` says so.
