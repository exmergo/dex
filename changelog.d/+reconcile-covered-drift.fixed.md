**`maintain reconcile` names the applied plan that already absorbed a schema
drift.** Where the project already reflects a drift, the advisory carries a
`covered` object with the model, the file and, for each finding, the plan that
made the change. A plan is named only when its own edit made the change. Drift is
now also recognised as covered in a model that is not called `stg_<table>` when it
is the only one reading the source, on a relation the project rebuilt, for a
`not_null` that is already declared, and for a rename the model already absorbed.
