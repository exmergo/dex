**A changed freshness lag or continuity grain now replaces its old test.**
Changing `max_lag`, or a continuity `grain` or `by`, used to render the new
test beside the old one, which kept running and failing the build on the old
lag. The plan's `schema_yml` diff now removes the superseded `dex_freshness` or
`dex_continuity` where it is exactly as Dex rendered it and its replacement is
listed. The row reads `status: retired`, with `replaced_by` naming the new
claim. A test someone configured, one with nothing to replace it, and one shared
through a YAML alias stay listed as `stale`, with `kept` saying why. A version
that overrides a shared declaration no longer carries the shared entry's old
test into its own entry, and `transform declare` proposes the retirement for a
model an earlier plan left with both tests.
