**`transform apply --plan-file` refuses a plan document whose project directory is
outside the repository.** An absolute path, a `..` that walks out, or a symlink that
points out is refused before anything is read or written. A plan made for a
`dbt_project_dir` outside the repository can still be applied by its id, and no
longer as a document. Reported by Sthenos Security, found with Reachable.
