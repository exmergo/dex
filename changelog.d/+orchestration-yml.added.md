**An `orchestration_yml` edit kind, confined to `orchestration.path`.** A plan
can now carry the orchestration project's `dex_schedule.yml` and a component's
`defs.yaml` (under `src/<name>/defs/`), beside model edits or alone, with the
same diffs, hash pinning, stale-file protection and portability as every other
kind. The path is written from the repository root. Any other path, a Python
file, a path through a symbolic link, and the kind with `orchestration.vendor`
unset are refused, and a `{{` in `dex_schedule.yml` refuses the plan.
`transform classify` reads a component file by allowlist: a `type:` other than
Dex's component or Dagster's dbt component, a `post_processing` or
`template_vars_module`, and any template but `{{ context.project_root }}` and a
non-credential `{{ env.DEX_* }}` or `{{ env.DBT_* }}` in `target`, `project` or
`schedule` is `executable`. The rule lives in
`exmergo_dex_core.orchestration_templates`, with no Dagster import, so the Dex
component and the classifier read a component file the same way.
`transform apply` and `apply --plan-file` write orchestration files where the
applying checkout's configuration says, and a conflict on either side of a
mixed plan writes neither.
