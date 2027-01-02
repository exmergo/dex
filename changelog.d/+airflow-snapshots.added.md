**Airflow DAGs run the dbt snapshots that their models read.**

With `orchestration.vendor: airflow`, a snapshot gets a task in each DAG with a
model that reads it, directly or through a `downstream` or an ephemeral model. It
runs after the models it reads and before the models that read it. Without this,
a scheduled model kept succeeding on history that nothing updated.

If you run your snapshots in a DAG of your own, drop that DAG, or they run twice.
No DAG loads a seed: run `dbt seed` once, and again when its CSV changes.
