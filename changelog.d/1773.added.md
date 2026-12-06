**`dex transform graph-check` compares the project graph Dex reads from the files with the graph that runs.**
The reference index answers for a plan not yet applied; the dbt manifest answers
for what runs; a plan that depends on both runs this check. It names every node
with its node id (`<name>`, or `<name>.v<N>` for a version) and reports each edge
found on one side only, each built node one side lacks, and each endpoint that
names no node, such as a versioned model's bare name, as identifiers and codes.
It reads the manifest on disk, or with `--graph-file` a `dex.project_graph` file an
orchestrator writes. A model there may be named by its label, unique id, file
stem or warehouse relation. A model disabled through a var reads as
`reason: disabled`. An ephemeral model the orchestrator does not list is
contracted out of the comparison. Free on every connector: it opens no
connection and runs no dbt. `exmergo_dex_core.graph_check` writes and reads the
graph file and runs the check on a project held in memory. `references/project.md`
states the rule under "Which graph answers what".
