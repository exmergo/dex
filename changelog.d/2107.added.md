**Render Dex schedules as Airflow DAGs with Cosmos.**

Set `orchestration.vendor: airflow` and install `exmergo-dex-core[airflow]`.
The DAG loader reads `dex_schedule.yml` and a dbt manifest, grouping models
by cron and time zone and preserving their dependencies within each DAG.
