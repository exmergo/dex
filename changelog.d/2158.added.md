**Every test entry in `maintain coverage` carries a `test_id`.** It says which test the
entry is, so two `accepted_values` tests on one column are told apart and a caller
can recognise a test it saw on an earlier run. It is a digest of the resource's
label, the test as the YAML names it, its column and its definition: it stays the
same across runs, checkouts and a moved YAML file, changes when an argument, the
column or a `where` changes but not a description, and holds no value, so it is
allowed in values-free mode. `dbt_tests.test_id(manifest, test)` returns it for a
test node, and a source's `freshness` entry carries one on the same rule.
