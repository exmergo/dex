**A materialization over 200 dbt resources keeps the held-out tests
excluded.** In a subsetted run selecting more than 200 resources, dagster-dbt
folds the runtime `--exclude` into a generated YAML selector, where dbt reads
the per-test selector's comma as part of one value. The selector matched
nothing, so every `dex_scheduled` test and monitor ran inside the
materialization, without an error. The Dex component now excludes them by
`tag:dex_scheduled tag:dex_monitor`, one criterion each, which reads the same
on the command line and in the generated selector, on the component's path and
in an ejected location. Two tests that share a fully qualified name, one held
out and one not, are now told apart by the tag, so the held-out one is
excluded alone.

A tag exclude also drops a node carrying the tag, and that node's tests with
it. So where a model, seed or snapshot the component materializes carries
`dex_scheduled` or `dex_monitor`, or a source or model one of its tests reads
does, the component keeps one selector per test. That form still fails above
200 resources, as before. A plan that puts such a tag on a model, seed or
snapshot is refused, naming it. One that already carries the tag is
noted on every plan and logged at load. The fix is to remove the tag, which
never reaches the node's tests.

`transform plan` now reads, from the component's graph file, each test where
dbt's tag selection and Dex's held-out rule disagree, and refuses one the
project did not have before the plan, naming its unique id: it reads the
cases before the plan from a second load of the code location as it stood.
One that
already stands is a note under `data.orchestration.held_out_check`, and the
load logs it. Each case
that already stands changes once held-out tests are excluded by tag:

- a test carrying both `dex_scheduled` and `dex_every_run` is excluded from
  the materialization, where it ran before;
- a test that is not an asset check (a unit test, a singular test reading more
  than one model with no `meta.dagster.ref`, a source's test) and carries a
  held-out tag is excluded from the `dbt build` that ran it before;
- a monitor carrying the `meta.dex.monitor` marker without the `dex_monitor`
  tag runs in the materialization, from which it was excluded before.

On Windows, where dbt matches tags without regard to case, a test tagged
`DEX_SCHEDULED` is noted, never refused.
