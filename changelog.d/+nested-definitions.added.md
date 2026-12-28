**`semantic define`, `update` and `plan` write single definitions in dbt's latest YAML spec.** The spec dbt 1.12 introduced nests a semantic model and its metrics in their model's own entry, where `--definitions-file` could not reach. A definition now names that model in a new `model` field beside its content, and the content, written in the latest spec, is placed as sent:

```json
{"kind": "metric", "model": "orders",
 "content": "name: max_order\ntype: simple\nagg: max\nexpr: amount\n"}
```

A simple metric needs `model`. Any other type can leave it out and goes in the top-level `metrics:`. A `semantic_model` holds only the semantic keys of the model's entry and its columns; an update replaces those as a set and leaves the entry's descriptions, tests and other keys alone. An update or removal of a metric finds it by name.

Dex refuses what dbt would accept and then ignore: a metric under a model with no `semantic_model`, and semantics on a versioned model. Payloads in the older spelling work as before in files that use it, with one exception: an entry in that spelling that also carries a `model` field, which dex used to ignore, is now refused. With no `path`, only files in a definition's own spelling are candidates, so a project that holds both no longer needs a path for that reason.
