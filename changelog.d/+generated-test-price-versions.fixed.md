**A moved version of a versioned model is no longer priced from where it
built before.** The per-run price `transform plan` gives each generated test
(`data.generated_tests`) reads as unknown (`placement_changed`) where the plan
changes where the tested model builds. That now covers a version of a
versioned model too: a change to its own `versions[].config` alias, schema or
database, to the `config()` of the file that builds it (named by its
`defined_in` or its `<name>_v<N>` stem, or deleted), or to its `defined_in`.
Before, only the model's own `config` and a file named like the model were
read, so such a test was priced over the relation the compiled manifest still
named. A plan that moves no model reads as before.
