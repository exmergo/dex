**Each Dex Dagster asset links to its model's file in the repository.** The
component's code references now name the file under the dbt project the
`defs.yaml` names, rather than Dagster's state copy of it, which is not in git.
They stay on by default, `translation_settings: {enable_code_references:
false}` turns them off, and `transform orchestration eject` carries that
setting.
