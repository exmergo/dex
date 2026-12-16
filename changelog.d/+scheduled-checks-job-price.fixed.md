**The scheduled-checks job is priced from every test it runs and every
relation it reads.** Two gaps in the price `transform plan` shows under
`data.orchestration.jobs` are closed:

- A versioned model's held-out tests are now counted as dbt attaches them:
  once for each version that has the test (the version's own tests, else the
  model's shared ones, and the tests of the columns it admits). Before, a
  version's own tests were left out, a shared test was counted once, and one
  every version overrides was counted anyway, so a job could read
  `tests: 0` and a complete zero price while Dagster still ran its tests. Each
  is named in `price.by_test` by the version's label, `<name>.v<N>`, and
  priced over that version's relation rather than the latest one.
- A plan that changes where a tested model builds (its alias, schema or
  database) no longer prices the job from the relation the manifest still
  names. That test's price is unknown (`placement_changed`) and the job's is
  not `complete`, as the generated tests' price already read. A version's own
  `versions[].config` and the `config()` of the file that builds a version
  now count as such a change too, for the generated tests' price as well.

An unversioned model's tests, and a plan that moves no model, read as before.
