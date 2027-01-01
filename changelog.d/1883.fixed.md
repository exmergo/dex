**`explore semantic list` and `query` find the manifest a Dex build wrote.**
Readers now check every per-runtime directory under the project's target
path, not only the current runtime's, so a build that wrote to
`target/dex/dbt-1.12.8/` is read back even when the reading install has no
dbt-core (or a different version) to name that directory from. When no
compiled semantic manifest exists anywhere, the refusal names every path it
looked in.
