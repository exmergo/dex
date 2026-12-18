**`dex demo` builds dev before a plan's build through Dagster.** Its next steps
end with `dex transform build --target dev`: a `--for-plan` build reads its
parents from dev, which the demo left unbuilt, so the first one failed on a
missing parent and named the model's SQL as the defect (#1974). The transform
skill says so too.
