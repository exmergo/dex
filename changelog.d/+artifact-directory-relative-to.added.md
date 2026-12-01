**`transform build` says what `data.artifact_directory` is relative to.** The
label was already a path under the dbt project directory, not the repository
root or the working directory, but the envelope did not say so. A script that
joined it with the repository root after a build run from there therefore
looked for `run_results.json` at a path that does not exist when the project
sits in a subdirectory. The envelope now carries
`data.artifact_directory_relative_to: dbt_project`, and the commands reference
names that base.
