**A build through Dagster leaves no bytecode in the orchestration project.**
`transform build --for-plan` on an orchestration plan imports the code location
in-process, and that import used to write a `__pycache__` folder beside each of
its modules. It now writes none, so the build changes nothing in the repository
but its artifact directory.
