**The project index holds sources, seeds, snapshots, semantic models and metrics as
nodes, with the edges dbt writes.** Every node carries its kind, and a semantic
model or metric is named `semantic_model:<name>` or `metric:<name>`. Each `source()`
a model, seed or snapshot reads, each semantic model's `model:`, and each metric's
inputs (the semantic model owning a simple, cumulative or conversion metric's
measures, a ratio or derived metric's input metrics) is an edge, so a walk up from a
model reaches the sources above it and a walk down reaches the semantic models and
metrics on it. `transform references --kind semantic_model` reports a semantic
model's definition. `transform graph-check` compares the semantic layer's edges with
the manifest's `depends_on` too, and names a metric input nothing declares
(`undeclared_input`) and a metric type whose inputs Dex does not read
(`unread_metric_type`). A YAML snapshot's `relation: ref(...)` is now an edge as well,
so a plan's `change_scope.downstream` lists a YAML snapshot that reads an edited
model; every other downstream answer is unchanged.
