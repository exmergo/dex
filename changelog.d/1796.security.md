**The duckdb connector refuses an `md:` or `motherduck:` path.** `--path md:<db>`
or `duckdb.path: md:<db>` opened MotherDuck, which bills compute, through the
free local adapter with no cost guard. Both are now refused, naming the
`motherduck` connector. MotherDuck tokens are also withheld from every dbt child
Dex starts, and a JSON Web Token in any message is redacted.
