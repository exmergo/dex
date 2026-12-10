**The Dex Dagster component sets owners and groups from the dbt project.**
Each asset gets the owners its dbt `meta.owner` declares (an email or
`team:<name>`, or a list), and with `group_by_folder: true` each model, seed and
snapshot is grouped by its folder (`staging`, `marts`). An owner or folder
Dagster cannot take is logged and left out, never a refusal, and
`transform orchestration eject` carries both.
