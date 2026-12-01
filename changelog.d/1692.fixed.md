**`transform plan` names an edit path written from the repository root.** Edit
paths are relative to the dbt project directory. Where the project sits below the
repository root (the demo's `demo_project/dbt`, or a `dbt_project_dir` pin), an
edit addressed from the root, such as
`demo_project/dbt/models/staging/stg_orders.sql`, was refused as outside the
project's authored paths or, with a declaration, as a model whose SELECT list
did not produce the declared columns, which sent an agent to rewrite the SQL
rather than the path. Where the path, with the project directory removed, names
an existing project file, the plan now refuses naming the path, the project
directory it should be relative to, and the path to write instead.
