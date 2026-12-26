# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
The engine version is derived from the git tag and follows
[PEP 440](https://peps.python.org/pep-0440/); the plugin follows semver. A single
tag releases both in lockstep, so entries below are keyed by the engine version.

Changes merged since the latest release are not listed here yet. Each one is a
fragment in [`changelog.d/`](changelog.d/), and preparing a release collects the
pending fragments into a new section below. See
[Changelog fragments](CONTRIBUTING.md#changelog-fragments) to add one.

<!-- towncrier release notes start -->

## [1.20.3] - 2026-12-24

### Added

- **Hosts can require guarded builds on DuckDB, BigQuery and Snowflake.**
  Set `guards.guarded_subset` to check compiled statements and hooks before
  pricing and execution. `transform preflight` reports coverage and enforcement. ([#2044](https://github.com/exmergo/dex/pull/2044))
- Hosts can route built-in `maintain` findings using the published `DriftCode`
  vocabulary. The command contract describes each existing code and guarantees
  at least two full minor releases of deprecation before a rename or removal
  in a subsequent major release. ([#2058](https://github.com/exmergo/dex/pull/2058))
- **Schema and volume drift run in values-free mode.** `maintain snapshot`,
  `maintain schema` and `maintain volume` accept `--values-free`, and
  `DexEngine.snapshot`, `schema_drift` and `volume_drift` accept
  `result_mode="values_free"`, with the same payload. A baseline pinned in the mode
  holds no minimum, maximum or value domain, and an enum type's labels only as a
  digest, so it can be committed where values may not be public. A baseline that
  does hold values is read without them, and `data.baseline.values` says so. ([#2063](https://github.com/exmergo/dex/pull/2063))
- **Every maintain finding carries a stable `finding_id`.** Findings from
  `maintain check`, `schema`, `volume`, `grain`, `semantic` and `verify`, and from
  `transform build --verify`, name themselves the same way on every run while the
  divergence lasts, whatever happens to their size, severity or wording, and no two
  in a report share one. A host can report a finding once and close it when it is
  gone. The command contract lists what each code's identity is computed from, also
  as `DriftCode.<CODE>.identity`. `join_orphans_increased` now carries its
  `from_columns` and `to_columns`, and build-status findings carry the node's `unique_id`. ([#2069](https://github.com/exmergo/dex/pull/2069))
- **`maintain reconcile` plans the repair of selected findings.**
  `--finding <finding_id>` and `--relation <name>`, or
  `DexEngine.reconcile(findings=..., relations=...)`, return a plan that holds only
  those findings' edits, so one drift finding can be one reviewable change. Plans
  that write no file in common apply in any order. `data.selection` names the
  findings left out that the plan answers too, because they need the same edit, and
  the files they still need edited. A name that matches no finding is refused. Every
  result that stores a plan now lists the findings each plan answers under
  `data.answers`, and each proposal carries its `finding_ids`. ([#2071](https://github.com/exmergo/dex/pull/2071))
- **`maintain snapshot --finding <finding_id>` and `--relation <name>` advance part of
  the baseline and carry the rest forward.** After one repair is merged, the baseline can
  accept it while every other finding is still reported. A table advances as a whole, so
  `--finding` is refused when the same table holds drift you did not name, and `--relation`
  accepts and lists all of it. `data.advance` names what advanced, what was carried forward
  with its age, the findings accepted, and those the next check will still report. The
  drift report keeps the findings left, and `maintain diagnose` places each table by its
  own time. Also in Python: `DexEngine.snapshot(findings=[...], relations=[...])`. ([#2072](https://github.com/exmergo/dex/pull/2072))
- Declare numeric and date ranges on model columns. The optional `dex_range` test and `maintain verify` count violating rows, and `maintain coverage` identifies matching tests. Dagster verification schema v2 accepts new claim kinds and fields. ([#2073](https://github.com/exmergo/dex/pull/2073))
- **A maintain baseline records the commit and configuration it was taken at.**
  `maintain snapshot` records the commit checked out, the project files that commit
  did not hold, and a digest of the settings that decide what a check reads, such as
  the source allowlist. `maintain check`, `schema`, `volume`, `grain` and `semantic`
  report both under `data.baseline`, compare them with the current ones, and warn when
  the configuration differs. A baseline from an earlier release still loads and reads
  `not_recorded`. ([#2074](https://github.com/exmergo/dex/pull/2074))
- **A declaration can state that a time column does not lie in the future.** `not_future: true`, or `{timezone: Europe/Rome, tolerance: 5m}`, holds a `role: time` column to the warehouse's clock. The generated `dex_not_future` test and the `maintain verify` finding `future_values` count the same rows and never return a value, and `maintain coverage` and the Dagster checks see the declared fact. A date column must name its time zone. ([#2075](https://github.com/exmergo/dex/pull/2075))
- **`maintain reconcile` plans a rename you confirmed.**
  `--rename raw.orders.state=status`, or `DexEngine.reconcile(renames=[...])`, answers a
  `possible_rename` finding. The plan renames the column in the source's YAML, the
  staging model and everything that reads it, in place of the drop and the add. A
  rename the drift report does not hold is refused and nothing is stored, and one Dex
  cannot write whole is not written at all. Every advisory proposal now carries a
  published `reason_code`, and `needs`, which separates a decision for a person from an
  edit Dex cannot place. ([#2076](https://github.com/exmergo/dex/pull/2076))
- **A text column can declare the date format its values are written in.** Set `date_format` on a column, such as `YYYY-MM-DD` or `YYYY-MM-DDTHH:MI:SS.FF3Z`. `maintain verify` reports `date_format_mismatch` with the number of values that do not match, the optional `dex_date_format` test fails on the same rows, and `maintain coverage` credits it. Impossible dates such as `2026-02-30` fail the same way on every warehouse. ([#2077](https://github.com/exmergo/dex/pull/2077))
- **A maintain finding that is by design can be acknowledged, with a reason.** List it
  under `maintain.acknowledged_findings` in `.dex/config.yml` and it moves from
  `findings` to `data.acknowledged` in `maintain check`, `maintain verify` and
  `transform build --verify`, and a scheduled Dagster check passes with the reason
  `acknowledged`. The finding returns when its measured share moves by more than
  `maintain.acknowledged_tolerance` (five points by default, or the entry's own
  `tolerance`). Only findings with such a share qualify: sparse joins, mostly NULL
  columns, lost rows and multiplied rows. ([#2080](https://github.com/exmergo/dex/pull/2080))
- **A metric can declare the limit its value is held to, and `dex maintain verify`
  checks it.** Write `limit` beside the metric with a `min`, a `max` or both and the
  `period` it covers, such as the last complete month or the last 30 days, and
  optionally `group_by` to hold every group to it. `maintain verify` computes the
  metric through its own semantic layer. A value outside the limit is the new
  finding `metric_out_of_bounds`, with the value, the limit and the period. A metric
  that could not be computed is `unchecked` with a reason, never within its limit.

  - It works for dbt, SLayer, Cube, Databricks Metric Views and Snowflake Semantic
    Views, with or without a dbt project. An Apache Ossie limit is read and reported
    as unchecked, since Ossie has no query runtime.
  - Databricks and Snowflake view files accept no extra keys, so their limits go in a
    companion file beside the view (`orders.dex.yaml` beside `orders.yaml`).
  - On a billed connector the queries are part of the one offer `maintain verify`
    makes, and nothing runs until it is confirmed. dbt Cloud runs its own queries,
    which Dex cannot cap, so they are sent only with the new `--api` flag; `--local`
    has Dex run them from the repository instead. On Cube, `--api` has Cube run the
    queries, and no ceiling applies there either.
  - `explore semantic list` shows each limit under `annotations`, and `maintain
    semantic` reports a changed limit as drift.

  ([#2081](https://github.com/exmergo/dex/pull/2081))

### Changed

- **`explore lineage` reports structured warnings.** Each entry in
  `data.warning_codes` gives a stable code, the count when stated and a
  `leaves_out` flag so publishers can detect incomplete graphs without parsing prose. ([#2036](https://github.com/exmergo/dex/pull/2036))
- **`explore lineage` shows when test severity depends on custom thresholds.**
  Generic and singular tests list applicable non-default settings in `thresholds`
  without exposing expressions. Unit and freshness checks use `null`. ([#2043](https://github.com/exmergo/dex/pull/2043))
- Connector extras once again omit Dagster, as in 1.19. Use `uv tool install "exmergo-dex-core[duckdb]"` for DuckDB alone. When upgrading an orchestrated project or running the full `dex demo` tour, include Dagster explicitly with `uv tool install "exmergo-dex-core[duckdb,dagster]"`. Keep your existing connector and other extras. The `[all]` extra still includes Dagster. ([#2045](https://github.com/exmergo/dex/pull/2045))
- Verification names the warehouse relation behind each measured claim. Hosts reading Dagster metadata should accept `dex.dagster.verify` version 2 and use `schema(1)` for archived version 1 results. `maintain verify` reports model relations even for clean models. ([#2057](https://github.com/exmergo/dex/pull/2057))

### Fixed

- **Two ways a team's code location could still write into a build through
  Dagster's refusal or its JSON output are closed.** An asset, op, job, group,
  owner or tag spelled like a duplicate-key refusal is quoted in the error Dagster
  raises for the bad name, and `transform build --for-plan` reported the key in it
  as a duplicate; that error is now reported by its type, file and line, with its
  message withheld. Output of a process a defs module starts, or of native code it
  calls, still landed on stdout ahead of the JSON envelope; what they write while
  the code location loads now goes to stderr. ([#1892](https://github.com/exmergo/dex/pull/1892))
- **`transform plan` notes `case_variant` model, seed, and snapshot tags as kept via per-test exclude selectors where possible.** Previously, the plan warning stated that the node itself was excluded and omitted the per-test selector fallback and tag-removal fix. ([#1899](https://github.com/exmergo/dex/pull/1899))
- **Hourly partitions over a `source()` declared with `identifier:` now read the profiled column type.** The hour-grain date check looked the exploration cache up by the table name the model writes, so a source stored under a different identifier was not found and the plan warned that the type could not be read instead of refusing a date column. It now resolves the source through its YAML declaration first: an hour grain over a profiled `DATE` column is refused, and the same over a profiled `TIMESTAMP` plans with no warning. ([#1918](https://github.com/exmergo/dex/pull/1918))
- **A cron range whose two ends are equal is refused.** Dex read `5-5` as that one value and Dagster reads it as the whole field, so a schedule Dex counted as firing once a day could fire every minute of an hour in Dagster. `valid_cron` now refuses an equal-ended range in any field, stepped or in a list, naming the field and the single value to write instead. A derivation an earlier plan recorded with such a range is still read as history, so an entry or job removed by hand stays removed instead of being added back. ([#1990](https://github.com/exmergo/dex/pull/1990))
- **A plan's `change_scope.downstream` now lists the models that read a versioned model, and says when the list may be incomplete.** It walked `ref()` calls by name, so `ref('dim_customers')` landed on the bare name, which builds nothing, and every model reading a version (and everything below it) dropped out of the list. The project graph now has one walk in each direction, `above` and `below`, that follows a `ref()` to the version it resolves to (the latest, or the one `v=` pins) and names each version by its label. The result carries `completeness`: `incomplete` where a `ref()` Dex could not read, such as `ref(var('x'))`, could add a model, each listed under `indeterminate` with its path and line, and a plan warning says so. The same walk now reads a versioned model's lineage when drafting a population parent, checking a declared parent against its drivers, reading a model's snapshot history and placing a shared column, where it used to stop at the bare name. ([#2023](https://github.com/exmergo/dex/pull/2023))
- **A BigQuery statement that times out, is interrupted or loses its connection is no longer recorded as free.** Once the job had been inserted, the adapter stopped waiting without booking anything, and settlement then released the whole reservation, so the ledger and the day's total read as though the statement had cost nothing. The adapter now books the job's spend before requesting cancellation on any of those exits: what BigQuery reports billed when it is positive, otherwise the dry-run estimate floored at the 10 MB-per-table minimum, with the job id on the settlement row so the bill can be looked up later. A ledger write that fails is attached to the original timeout, interrupt, connection or refusal as a note instead of replacing it, and the reservation stands so the day still holds the estimated spend. A statement refused before a job is inserted still books nothing. ([#2061](https://github.com/exmergo/dex/pull/2061))
- **`maintain reconcile` names the applied plan that already absorbed a schema
  drift.** Where the project already reflects a drift, the advisory carries a
  `covered` object with the model, the file and, for each finding, the plan that
  made the change. A plan is named only when its own edit made the change. Drift is
  now also recognised as covered in a model that is not called `stg_<table>` when it
  is the only one reading the source, on a relation the project rebuilt, for a
  `not_null` that is already declared, and for a rename the model already absorbed. ([#2068](https://github.com/exmergo/dex/pull/2068))
- **Tables saved before a budget refusal keep their keys and grain.** On a billed connector, `explore map`, `explore relationships` and `explore profile` save each profile as it completes, but saved it before working out its candidate keys, grain, key evidence, findings and data-quality notes. The re-run the refusal asks for took those tables from the cache as they were, and reported no grain for them until the freshness window passed or `--refresh` was given. Each profile is now saved with them. A profile saved without them by an earlier version is still reused as it is until then. ([#2070](https://github.com/exmergo/dex/pull/2070))
- **`transform rename column` no longer renames another input's column.** Where a model
  joined a second input with a column of the same name, both were renamed. Dex now
  traces each use, and refuses the rename where one is not shown to be the renamed
  column, or where the new name is already taken. The rename also stops at a model that
  gives the column another name, and follows the column into relationship tests, unit
  test rows and `meta.dex` declarations. ([#2076](https://github.com/exmergo/dex/pull/2076))


## [1.20.2] - 2026-12-20

### Added

- **The project index holds sources, seeds, snapshots, semantic models and metrics as
  nodes, with the edges dbt writes.** Every node carries its kind, and a semantic
  model or metric is named `semantic_model:<name>` or `metric:<name>`. Each `source()`
  a model, seed or snapshot reads, each semantic model's `model:`, and each metric's
  inputs (the semantic model owning a simple, cumulative or conversion metric's
  measures, a ratio or derived metric's input metrics) is an edge, so a walk up from a
  model reaches the sources above it and a walk down reaches the semantic models and
  metrics on it. `transform references --kind semantic_model` reports a semantic
  model's definition. `transform graph-check` compares the semantic layer's edges with
  the manifest's `depends_on` too, and names a metric input nothing declares
  (`undeclared_input`) and a metric type whose inputs Dex does not read
  (`unread_metric_type`). A YAML snapshot's `relation: ref(...)` is now an edge as well,
  so a plan's `change_scope.downstream` lists a YAML snapshot that reads an edited
  model; every other downstream answer is unchanged. ([#1808](https://github.com/exmergo/dex/pull/1808))
- **`explore lineage` states each metric's type and what it reads in which role.** Every node now carries `metric`, `null` on any kind but a metric. On a metric it holds dbt's type code (`simple`, `ratio`, `derived`, `cumulative`, `conversion`) and `inputs`, one `{role, kind, name, node}` per authored input: a ratio's `numerator` and `denominator` are told apart, a simple metric's `measure` is named with the semantic model holding it, a derived metric's inputs keep their order, a conversion metric's `base` and `conversion` sides are named, and a dbt 1.12 simple metric with no measure reads as an `aggregation` over its semantic model. Each `node` is resolved among the metric's own manifest parents, so it is always the source of a `metric_input` edge in the manifest's graph (the payload draws the edge when the selection keeps both ends); an input that does not resolve is listed with `node: null` and a `reason_code` and counted in a warning, never left out. Names and codes only: a metric's expression, filters, aliases, label and description stay out. The published JSON schema covers the field. ([#2000](https://github.com/exmergo/dex/pull/2000))
- Follow a metric upstream with `dex explore lineage` or `DexEngine.lineage()`
  to see each semantic model's entities, dimensions and measures with their dbt
  types or aggregations. Use `--full` to see more than 12 entries per list. ([#2004](https://github.com/exmergo/dex/pull/2004))

### Changed

- **Lineage reads build evidence for exported plans.** After a build with
  `--for-plan-file`, pass the same document to `explore lineage` to see which
  nodes built, failed or were skipped. A run Dex cannot link to the document
  stays unchecked. ([#1999](https://github.com/exmergo/dex/pull/1999))
- **`explore lineage` payloads are `schema_version: 2`, and version 2 grows only by addition.** The payload gained fields in this release (each metric's type and inputs, each semantic model's entities, dimensions and measures), and the version 1 schema refused any field it did not list, so a consumer validating against a copy of it would have rejected every new payload while the payload still claimed version 1. The new schema, `exmergo_dex_core/schemas/explore-lineage.v2.json`, accepts keys and codes it does not list: a later release can add a field at any level or a new value of any code without a new version, and a consumer ignores what it does not know. A removal, a rename or a change of meaning moves the version. If you validate lineage JSON, move to `explore.lineage.schema()` (version 2); `schema(1)` returns version 1 unchanged, as released, for payloads from earlier releases. The rule is written down for every payload Dex versions, under "Versioned payloads" in the command contract. ([#2000](https://github.com/exmergo/dex/pull/2000))
- Lineage now lists declared column names on sources, seeds, snapshots and models, and reports the severity of each attached test. Use `--full` for more than 12 names or tests per node. ([#2013](https://github.com/exmergo/dex/pull/2013))

### Fixed

- **`maintain diagnose` reports a combined cost estimate.** The first confirmation quotes the incident read and explains when Dex will price the checks. After confirmation, `cost.estimate` includes the checks that ran. Checks offered for a later run stay under `data.price.checks`. ([#1699](https://github.com/exmergo/dex/pull/1699))
- **Hand-edited `materialized_within` schedules no longer report an `outside_window`
  divergence when their `fail_window` expires at the exact end of the judged year.**
  Previously, a window ending on the one-year boundary was treated as passing
  within the coming year, flagging a false miss for the gap before the next tick or
  after the year's last tick. It is now treated as passing outside the year, with
  no miss reported. ([#1902](https://github.com/exmergo/dex/pull/1902))
- **Partition plans and incremental replay ignore a dependency's window vars.**
  Setting `min_date` or `max_date` only for another package in `dbt_project.yml`
  could trigger a misleading plan warning and make a watermark test count as
  a window test or neither. Only global vars and the root project's own vars
  now count. ([#1949](https://github.com/exmergo/dex/pull/1949))
- **A scheduled-checks job on two dbt ops is priced for each build that runs a
  test.** dagster-dbt runs a job of checks alone as one `dbt build` per op, so a
  job whose checks sit on the unpartitioned dbt assets and on a partitions group
  runs two builds. The plan priced each test once: a test both builds run was
  counted for one run, and a check of one op that the other op's build also runs
  was not counted again at all, while the per-day price still read complete.

  Each reached test in `data.orchestration.jobs[].price.by_test` now carries
  `runs`, the number of the job's builds that run it, and `price.per_run` counts
  its estimate that many times. A check of the job that another op's build runs
  again is now listed under the job's `reached` with `own: true`, and in `by_test`
  a second time beside its own entry, so `price.tests` counts it twice and
  `price.reached` counts it; the load check's `job_reach` lists it among the
  job's tests. The plan's warning and the load's log name it as an own check run
  a second time. A job whose checks sit on one op reads and is priced as before. ([#1977](https://github.com/exmergo/dex/pull/1977))
- **A model schedule entry now refuses a time zone not written as the IANA
  database lists it, as a job entry already did.** `tz: utc` on a model loaded
  where `zoneinfo` finds it and refused where it does not, while the same
  spelling on a job was refused everywhere. Both entries now share the one
  listed-spelling check, so a schedule file reads the same on every host; write
  the zone as the IANA database lists it (`UTC`, `Europe/Rome`). ([#1984](https://github.com/exmergo/dex/pull/1984))
- **A schedule on February 30th or 31st alone is refused whatever its day of the week.** Dagster refuses that schedule when the code location loads, but the reader only refused it with a bare `*` day of the week, so `0 3 31 2 MON` passed the schedule file and the plan and the location then failed to load. The refusal now matches Dagster's check. A cron naming no day that exists which Dagster accepts (`0 3 31 4 *`, `0 3 30-31 2 *`) is still refused, now saying it never fires rather than that Dagster refuses it. ([#1989](https://github.com/exmergo/dex/pull/1989))


## [1.20.1] - 2026-12-18

### Fixed

- **`dex demo` builds dev before a plan's build through Dagster.** Its next steps
  end with `dex transform build --target dev`: a `--for-plan` build reads its
  parents from dev, which the demo left unbuilt, so the first one failed on a
  missing parent and named the model's SQL as the defect (#1974). The transform
  skill says so too.
- **`transform plan` loads the code location when only `dex` is on `PATH`.** A
  `uv tool install` links only `dex`, so the plan's load check found no `dbt` and
  refused every orchestration plan with a withheld message (#1973). The load now
  puts the `dbt` and `dg` beside Dex's interpreter first on its `PATH`.


## [1.20.0] - 2026-12-17

### Added

- **An `orchestration_yml` edit kind, confined to `orchestration.path`.** A plan
  can now carry the orchestration project's `dex_schedule.yml` and a component's
  `defs.yaml` (under `src/<name>/defs/`), beside model edits or alone, with the
  same diffs, hash pinning, stale-file protection and portability as every other
  kind. The path is written from the repository root. Any other path, a Python
  file, a path through a symbolic link, a folder Windows reads as a device or
  cannot hold (`CON`, `nul`, `com1.d`, a name ending in a dot), and the kind
  with `orchestration.vendor` unset are refused, and a `{{` in
  `dex_schedule.yml` refuses the plan. `transform classify` reads every
  document of a component file, as Dagster's loader does, by allowlist: a
  `type:` other than
  Dex's component or Dagster's dbt component, a `post_processing` or
  `template_vars_module`, and any template but `{{ context.project_root }}` and a
  non-credential `{{ env.DEX_* }}` or `{{ env.DBT_* }}` in `target`, `project` or
  `schedule` is `executable`. The rule lives in
  `exmergo_dex_core.orchestration_templates`, with no Dagster import, so the Dex
  component and the classifier read a component file the same way.
  `transform apply` and `apply --plan-file` write orchestration files where the
  applying checkout's configuration says, refuse one that checkout's dbt paths
  cover, and a conflict on either side of a mixed plan writes neither. ([#1787](https://github.com/exmergo/dex/pull/1787))
- **`dex transform orchestration eject` writes the Dex Dagster component out as
  Python.** One plan, applied with `dex transform apply`, replaces the
  component's `defs.yaml` with `dex_dbt_assets.py`, a `@dbt_assets` module the
  team owns whose translator reads `dex_schedule.yml`, and marks the
  orchestration project ejected in `dex_ejected.yml`. The module loads the same
  assets, conditions, freshness policies and blocking checks as the component.
  What it does not carry (the diagnosis sensor, the graph file) is named in the
  plan and the marker, and a second eject is refused. ([#1803](https://github.com/exmergo/dex/pull/1803))
- **The Dex Dagster component sets owners and groups from the dbt project.**
  Each asset gets the owners its dbt `meta.owner` declares (an email or
  `team:<name>`, or a list), and with `group_by_folder: true` each model, seed and
  snapshot is grouped by its folder (`staging`, `marts`). An owner or folder
  Dagster cannot take is logged and left out, never a refusal, and
  `transform orchestration eject` carries both. ([#1804](https://github.com/exmergo/dex/pull/1804))
- **Each Dex Dagster asset links to its model's file in the repository.** The
  component's code references now name the file under the dbt project the
  `defs.yaml` names, rather than Dagster's state copy of it, which is not in git.
  They stay on by default, `translation_settings: {enable_code_references:
  false}` turns them off, and `transform orchestration eject` carries that
  setting. ([#1805](https://github.com/exmergo/dex/pull/1805))
- **Dagster's runs are held to the schedule the project declared.** `maintain
  incidents` lays the Dagster runs on the timeline's `orchestrator` heartbeat and
  reads the cron and zone `dex_schedule.yml` states for each model, so a missed
  run is a tick no run filled rather than a gap guessed from past runs, and runs
  started by hand between ticks are not read as a schedule. Each model's missed
  runs are a count and its on-time share a ratio, both `unchecked` with the
  reason where the instance could not be read. ([#1834](https://github.com/exmergo/dex/pull/1834))
- **The orchestration layer drifts like any other.** `maintain snapshot`
  fingerprints `dex_schedule.yml` and each `defs.yaml` as a third project layer.
  `maintain check` reports `orchestration_stale` where the declarations or the
  catalog would now derive an entry differently (naming the fields, and the probe
  rung a repartitioned source would now take) and `schedule_hand_edited` where a
  person edited one. `maintain reconcile orchestration` re-derives the stale
  entries as a plan and keeps every hand edit. ([#1835](https://github.com/exmergo/dex/pull/1835))
- `maintain check` holds each declared deadline to the model's observed run durations: `deadline_at_risk` names a model whose runs' 95th percentile, from trigger to end, exceeds the lead its schedule leaves (high where a run already missed the deadline), and `maintain reconcile orchestration` proposes a longer lead as the deadline's own `freshness.lead`, never past the deadline's interval. Fewer than five runs is `deadline_unchecked`, never clean (#1734). ([#1836](https://github.com/exmergo/dex/pull/1836))
- **`maintain diagnose` hands a schedule repair to transform.** Where the project
  has an orchestration project whose `dex_schedule.yml` loads, the two causes
  whose repair is the schedule name the `transform plan` that makes it, with the
  `--edits-file -` payload under the step's `edits`: one `orchestration_yml` edit
  rewriting the one entry the repair moves, every other byte of the file kept. A
  confirmed `built_before_parent` names `schedule_parent_downstream`, which makes
  the parent's entry `downstream` so the child's run builds it first (where the
  parent has no entry, is `none`, or runs on a cron no declaration set). A
  confirmed `source_arrived_late` names `observe_late_source`, an `observation`
  entry with a `scan` probe on the capture column, so a run on a cron waits for
  the source to update; a source already observed gets `schedule_after_arrival`,
  naming the consumer's entry, a later cron and a declared `freshness.deadline`,
  with the time left to the person. Diagnose still writes nothing, and without a
  schedule file the steps keep their wording. ([#1893](https://github.com/exmergo/dex/pull/1893))
- `maintain verify` checks the orchestration contract (#1737): where `orchestration.vendor` is set, it reports `deadline_unreachable` (a declared deadline, carried or `not_carried`, that no trigger in `dex_schedule.yml` reaches in its window, or an `on_cron` entry whose ticks miss its own window), `root_untriggered`, `schedule_entry_dangling` and `orchestration_unloadable`, from the repository alone; `data.suppressed` names `orchestration` when no orchestration project is configured. ([#1894](https://github.com/exmergo/dex/pull/1894))
- `maintain coverage` lists the models no schedule reaches (#1755): where `orchestration.vendor` is set, a `schedule` section gives each enabled project model its trigger from `dex_schedule.yml` (`on_cron`, `downstream`, `none` or `no_entry`) and the evidence for it, orphans first with the declaration that wanted them run, and `summary.models.scheduled` is the share of enabled models a trigger reaches, marked `complete` when every one is. With orchestration off, no schedule file, or one that does not load, the section is `not_read` with its reason, never clean. ([#1919](https://github.com/exmergo/dex/pull/1919))
- `orchestration.source_keys` aligns a dbt source's Dagster asset key with its ingestion asset (#1747), so a Fivetran, Airbyte, dlt or Sling asset shows upstream of the models that read the source. The Dex component applies the mapped key to dependencies, conditions, observations and the graph file, and honours a source's own `meta.dagster.asset_key`, refusing the load where the two disagree. An observed mapped source is still probed, with its observations written on the mapped key and no observable asset of Dex's own. `transform orchestration eject` carries the mapping. ([#1920](https://github.com/exmergo/dex/pull/1920))
- **A partitioned model's first full refresh runs on the Dex component's run config, and a never-built model's partitioned run is refused before dbt.** dbt's first run of an incremental model loads its whole history while Dagster records only the partitions selected, so each partitioned model's dbt assets now take a run config, `full_refresh` (default `false`), which adds `--full-refresh` to the run's `dbt build` and is honoured only over the partitions definition's first through latest partition; a narrower range with it fails before dbt, naming the range to select. Before dbt builds, every run that materializes a partition reads whether its models' relations exist with one `dbt run-operation dex_relations_exist`, a shipped macro over `adapter.get_relation` that reads catalog metadata only; a model never built fails the run without the flag, naming it and the whole range. A failure inside that read, an answer that is not a boolean per model, or a manifest with no macro of the name fails the run before dbt builds. The plan that writes a `partitions` entry into `dex_schedule.yml` writes the macro into the project's macro paths where the project defines none, and `dex transform macro dex_relations_exist` writes it alone; a plan that also edits other model SQL leaves it out with a warning naming that command, so its downstream impact check still runs. A job of checks, with no partition, is unchanged, and so is `transform build` through Dagster. The ejected module applies the same rule. No partition mapping is written for an unpartitioned child of a partitioned model: under the component's conditions Dagster requests it at the first tick after any parent partition was materialized, and a contract test now pins that on Dagster's own evaluator.
- **An incremental model can declare time partitions, and the Dex component
  builds it as its own partitioned assets.** A model-level declaration field,
  `partitions: {grain: day | hour, start: <YYYY-MM-DD>, column?}`, says an
  orchestrator builds the model in UTC day or hour partitions from `start`, cut
  on its `role: time` column (`column` names it where the model has several).
  `transform plan` refuses it, naming the field, on a model dbt does not
  materialize `incremental` (read from its `config()`, its YAML `config` and
  `dbt_project.yml`'s folder config) and on a model with no time column, or
  several with none named. It renders to `config.meta.dex.partitions`, and with
  orchestration on the derivation carries it onto the model's `dex_schedule.yml`
  entry, which the schedule reader now reads (`grain`, `start`, `column`) instead
  of refusing. The Dex component builds each such model apart from the rest of
  the project, partitioned daily or hourly in UTC with a single-run backfill
  policy, and passes each run's window to dbt as the vars `min_date` (inclusive)
  and `max_date` (exclusive): a 90-day backfill is one dbt invocation, a one-day
  materialization passes that day and the next. A `partitions` entry on a model
  the manifest does not materialize incremental refuses to load, naming it. The
  ejected module builds the same partitioned assets. `transform build` through
  Dagster builds such a model unpartitioned, as plain `dbt build` does, and names
  it under `data.completion.orchestration.partitions_not_exercised`.
- **Cadence tags split the checks between each materialization and a scheduled
  job.** In a Dagster orchestration project, the Dex component leaves the
  `dex_scheduled` tests and the monitors out of every materializing `dbt build`,
  a `transform build` dev build through Dagster included, each excluded by a
  selector that reaches that test alone, and builds a job of checks, with its
  schedule, from each `jobs:` entry of `dex_schedule.yml`, named in Dagster
  after the entry, the dbt project and a digest of the two
  (`dex_scheduled_checks_<project>_<digest>`, and `_schedule` after it), so two
  components in one code location load together. A job runs checks alone, so
  it never materializes a model,
  whatever its `select` reaches; one that reaches no held-out check is not built,
  and the load says so. A held-out check (a monitor or a `dex_scheduled` test)
  never blocks a child, since it runs only in the job; its failure is a failed
  check in the job's run. `transform plan`
  derives the `dex_scheduled_checks` job on `orchestration.scheduled_checks_cron`
  in `orchestration.default_schedule.tz`, splices it into the schedule file with
  the rest of the file kept byte for byte (a hand-edited job stands and is
  reported), and shows its next ticks and its per-day price under
  `data.orchestration.jobs`. A versioned model's tests are counted there as dbt
  attaches them, once for each version that has the test, each priced over its
  version's relation; a test over a model whose alias, schema or database the
  plan changes is priced as unknown (`placement_changed`), so the job's price
  is not complete. The schedule reader now refuses a job name beginning
  with `__`, two job names differing only by case, an empty `select`, and a job
  zone not written as the IANA database lists it. An ejected location holds the
  same split.
- **Dex verify runs as non-blocking asset checks on each dbt model's asset.** The
  Dex Dagster component reads, from the manifest, one claim per fact `maintain
  verify` can judge on a model and gives each its own check. The free classes
  (the relation exists, the columns against `schema.yml`, the catalog row count
  against the driving parent) run after every materialization, in
  `dex_verify_<dbt project>`. The paid ones (declared grain, units, additivity,
  population filters and parent, history, freshness and deadlines, and join
  coverage on a model reading two or more relations) run in the
  `dex_scheduled_checks` job, in `dex_verify_scheduled_<dbt project>`, and get no
  result in a run that materializes. On a connector that bills, they run only
  under the committed `budget.ceiling`; with none each is `unchecked:
  no_committed_budget` and nothing opens, an unreadable ledger is `unchecked:
  ledger_unreachable`, and a project that never answered the one-time
  cumulative-ceiling question is `unchecked: session_ceiling_undecided`. Each check is named and keyed by a hash of the claim it
  checks, so moving a file keeps it and changing the fact starts a new one. A
  claim verify did not measure is `unchecked` with its reason, never a pass. A
  `high` finding is an `ERROR`, every other a `WARN`, and no check blocks. Each
  result carries one `dex_verify` entry (`dex.dagster.verify` version 1, with its
  JSON schema) of codes, counts and manifest identifiers. `DexEngine.verify_codes`
  is the library entry the checks call, admitted in values-free mode. The Dagster run-history reader counts these checks apart
  (`data.sources.dagster.dex_checks`) rather than as unmapped dbt tests.
- **The Dex Dagster component observes its sources, so a chain runs because its
  data arrived.** For each source whose `dex_schedule.yml` entry is
  `trigger: observation`, the component defines an observable source asset and
  registers a sensor, `dex_observe_<dbt project>`, that probes it no more often
  than `orchestration.observation.minimum_interval`. The probe is the statement
  the plan already prices, now counts only, since the component pins values-free
  mode: the rows whose `loaded_at_field` falls in a window from a UTC midnight,
  and the sum of their seconds after it. A window whose count or sum changed
  since the last tick gives the source a new data version, which a consumer's
  `on_cron` or `downstream` condition reads as new data; a tick that reads the
  same window changes nothing and nothing runs. A `metadata` probe reads
  BigQuery's free last-modified time and books no ledger row; DuckDB, which keeps
  none and bills nothing, reads the scan instead, and a billed connector with no
  free last-modified time records the tick `unchecked: metadata_unavailable`.
  Every statement goes through the query firewall and the cost gate, and on a
  billed connector runs only under the committed `budget.ceiling`. A tick that
  could not read is recorded `unchecked` with its reason (`no_committed_budget`,
  `over_ceiling`, `refused`, ...), never as no new data, and spends nothing. Each
  tick writes one `dex_observation` entry (`dex.dagster.observation` version 1,
  with its JSON schema) of codes and counts. `orchestration.observation.enabled:
  false` turns every observation off, and consumers keep their cron.
  `DexEngine.observe_codes` is the library entry the sensor calls, admitted in
  values-free mode.
- **The plan that declares `partitions` writes the partition window into the
  model's incremental branch, with the watermark kept as its fallback.** A
  partitioned run passes dbt the vars `min_date` and `max_date`, and a model that
  read neither ran its own watermark on every partition. Now the model's one
  `{% if is_incremental() %}` branch becomes two arms: where both vars are passed,
  the branch's watermark comparison is replaced by `>= min_date` and
  `< max_date` on its column, every other predicate kept; where none is passed
  (a plain `dbt build`, a run with no partition), the branch runs exactly as it
  was written.

  - `transform compare` compiles the model with `is_incremental()` false and never
    sees this branch, so the plan holds the rewrite itself: the fallback must be
    the original branch verbatim and the full build byte-unchanged. A rewrite that
    fails either check, Dex's or one written by hand in the same plan, is refused,
    naming the model, and no comparison is offered or owed for it.
  - `partitions` is refused, naming why, where the window cannot be written: no
    single flat `{% if is_incremental() %}` branch, other jinja statements beside
    it, a `{{ this }}` outside it, no single watermark comparison in it, or one
    under an `OR`, a `NOT` or a `CASE`, or one on another clock than the
    partitions' column. A model that already reads both vars is accepted as
    written. The rewrite is jinja control flow, so a `--no-parse` plan refuses
    it.
  - A window is selected whole on every run, so a partition run again loads it
    again. The rewrite is refused, naming `incremental_strategy` and
    `unique_key`, where that would add its rows twice: `append` (set, or the
    adapter's default, as on Postgres and Trino with no key) or `merge` or
    `delete+insert` with no `unique_key`. A strategy jinja decides is a warning,
    and so is `insert_overwrite` where it overwrites the whole table. Rows
    deleted upstream inside a window stay in the model.
  - `partitions` at an `hour` grain is refused on a time column known to be a
    date (its YAML `data_type`, a cast in its SQL, or its profile): an hour's
    window compared with a date selects no row. Where the type cannot be read,
    the plan warns.
  - `transform test --scaffold` reads the three programs the rewrite leaves and
    writes a third test, `test_<model>_window`, with `overrides: vars:` passing a
    window and rows on both of its edges.
  - `obligations.incremental_replay` on a model declaring `partitions` is
    `satisfied` only where a window test and a watermark test both passed,
    otherwise `unchecked` with `no_window_test` or `no_watermark_test`. A test
    that does not override the vars inherits the project's. Other models read
    as before.
  - `transform test --mutate` still compiles each mutant with the project's own
    vars, so it plants defects in the watermark arm only; the window test is the
    only check of the window arm.
- **`dex demo` writes a runnable orchestration project, so `dex demo` then
  `dg dev` runs the demo's dbt project under Dagster, offline.** Beside the dbt
  project the demo writes `demo_project/orchestration/`, a Dagster project whose
  one component is Dex's dbt component, with the `dex_schedule.yml` that
  `transform plan` derives for the same tree: one mart, `fct_landed_shipments`, with a
  daily 07:00 `Europe/Rome` deadline on its capture time and no test, scheduled at
  05:00 in that zone, and the `shipments` source observed through its
  `loaded_at_field`. The component names a `prod` target of its own profile (a
  schema of the same DuckDB file, never Dex's dev namespace), installs no package
  at load, and leaves the seeded build in `target/` alone, and telemetry is off.
  `demo_project/dagster_home/` is the `DAGSTER_HOME` the printed `dg dev` sets, so
  its run history persists. `.dex/config.yml` names `orchestration.path` alone;
  the next steps after `dg dev` name the two settings left to the user,
  `dex config set orchestration.instance.url http://localhost:3000/graphql`, which
  points `maintain incidents` at that history, and
  `dex config set orchestration.vendor dagster`, without which a later
  `transform plan` behaves as before. Every file is
  a create diff in `diffs` and listed in `data.created`. Every connector extra
  installs Dagster; where it is missing the demo writes the same files and names
  its install before `dg dev`, and it imports no Dagster either way. A failure writing any file after the
  dbt project removes everything the demo wrote, and an existing `demo_project/`
  (a file, a link, an empty folder, or one holding only `orchestration/`) is
  refused before anything is written.
- **`dex transform init --orchestrator dagster` writes a Dagster code location
  around the dbt project.** One command writes a Dagster Components project under
  `orchestration.path` (`orchestration` by default), as create diffs: a `dg`
  `pyproject.toml` depending on `exmergo-dex-core[dagster,<connector>]`, the
  package `dg dev` loads, the Dex dbt component's `defs.yaml` over the dbt
  project, and an empty `dex_schedule.yml`. With a name and `--connector` it
  writes the dbt project too; the flag alone writes the orchestration project
  around the dbt project the repository already has.

  It never overwrites. An existing Dagster project at the path is refused,
  naming the adoption route: commit its folder as `orchestration.path` and run it
  again, and the component's `defs.yaml` is the one file written. A component
  file already in the component's folder is refused, and a file of a partial
  earlier scaffold is kept and named under `data.orchestration.found`. An
  `orchestration.path` inside one of the dbt project's paths is refused, since
  dbt reads any YAML there. It writes no orchestration setting:
  `orchestration.vendor` and `orchestration.path` are proposed as one
  `dex config set` under `data.orchestration.config.command`. The schedule
  starts with no entries: the next `transform plan` that edits the dbt project
  derives them from the declarations.

  Nothing is half written either. A write that fails or is interrupted part way
  removes what it made, and puts back a `.dex/config.yml` it replaced; that
  holds for a plain `transform init` too, which used to leave the files written
  before the failure, so that running it again was refused. A config the failed
  write did not replace is left as it was, never rewritten, and a link it found
  at `.dex/config.yml` is put back as a link. Where the config cannot be put
  back, the error raised says so and names it. A link already at a
  path the dbt project would be written to, dangling or not, is refused like any
  other existing file.

  The component names the committed `dbt_prod_target` as its dbt target, or
  `{{ env.DBT_TARGET }}` where none is committed, so a deployment sets
  `DBT_TARGET`. `dex init` now lists the command as an optional next step
  (`data.orchestration`) and writes none of it.
- **`transform build` materializes an orchestration plan through Dagster on the
  dev target.** With `orchestration.vendor` set, `transform build --for-plan`
  (or `--for-plan-file`) on a plan that writes a file under `orchestration.path`
  loads the code location in Dex's own process, in the Dex component's
  `dev_build` mode, on an ephemeral Dagster instance, and materializes the models
  the plan edits and those whose `dex_schedule.yml` entry it adds or changes,
  narrowed by `--select` (a `--select` naming none of them is refused, never built
  as everything). For that load only the component sets Dex's dev target, reads
  the manifest Dex parsed on it into the build's artifact directory, writes its
  run's artifacts there, and runs dbt `build` with the build's own flags and the
  environment Dex's own dbt child gets, the variables Dex withholds left out. It
  reads no defs state, writes no graph file, and leaves `DAGSTER_HOME` untouched.
  `assert_dev_target` runs first, and `--cold-deps`, a missing `[dagster]` extra,
  and an ejected, plain-dbt or component-less code location are refused before
  anything is built or Dagster imported; the cost preflight prices the run as it
  prices a dbt build. `data.completion.orchestration` says the build ran in
  `dev_build` (read from the `dex/load_mode` metadata each materialization
  carries) and holds each selected model as Dagster and dbt ran it (`built`,
  `skipped`, `failed`, `not_run`, `not_an_asset`, `disagrees`) with the blocking
  checks that failed; a disagreement between Dagster's events and dbt's run
  results makes the build `built_unverified` (`orchestration_disagrees`), and so
  does a selected model the run did not build (`orchestration_not_built`). Only
  the selected dbt assets and their own dbt tests' checks run: a team's own asset
  check on a dbt key, and the deployment's `include_metadata` queries, do not. A
  dbt still running at the build's cap, or when the build is interrupted, is
  stopped, and an interrupted build runs nothing after it. Every other build runs
  as it always has.
- **`transform plan` derives `dex_schedule.yml` from the declarations.** With
  `orchestration.vendor` set, a plan that edits the dbt project derives the
  schedule from the project as the plan leaves it and writes it in the same plan,
  as an `orchestration_yml` edit. A freshness deadline becomes an `on_cron`
  trigger at the deadline less `orchestration.deadline_lead`, in the deadline's
  zone, with a `materialized_by` policy; its days shift when the lead crosses
  midnight, and its `lower_bound_delta` takes the zone's largest shift where the
  clocks change within the lead on any applicable day of the coming year. A
  capture lag becomes a regular cadence whose largest gap, plus the new
  `orchestration.lag_margin` (default `2h`, under a day), is at most the lag,
  with a `materialized_within` policy and the `margin` it leaves, and a warning
  naming the model where no cadence meets it. A business lag warns at the lag
  and has no trigger of its own: it runs `downstream` of a triggered model, else
  on the default schedule. An undeclared model runs
  `downstream` of a triggered model below it, else on
  `orchestration.default_schedule`. A source with a `loaded_at_field` is
  observed, its probe rung chosen from the connector's catalog metadata
  (BigQuery's partitioning and clustering) and never cheaper than it shows. A
  model with several freshness declarations carries one policy and lists the
  rest under `not_carried`. An entry Dagster would refuse, such as a lead near
  24h on a daily deadline in a zone with DST, refuses the plan naming the model.
  An entry edited by hand stands, byte for byte, and is reported under
  `data.orchestration.divergences`; a file the schedule reader refuses is never
  overwritten.
- **`transform plan` refuses a code location that does not load, and compares
  the graphs.** With `orchestration.vendor` set, a plan that derives the schedule
  or edits the orchestration project runs `dg check defs` on a throwaway copy of
  the tree the plan leaves (the dbt project, the code location and
  `.dex/config.yml`, with every edit overlaid) before it is stored. A load that
  fails refuses the plan with the Dex component's own reason, never Dagster's
  stack trace; a failure in a team's own file names the file and line and
  withholds its message. The load sends every client that honours the HTTP and
  gRPC proxy variables to a closed loopback port (a redirection, not a network
  sandbox), and runs with its own Dagster home, the `dg` beside the
  interpreter, none of Dex's own process pins, and a 600-second cap. It runs no
  `dbt deps`: it parses the packages `dbt_packages/` holds, and a declared
  package that is not installed refuses the plan, naming `dex transform deps`.
  The graph the component wrote is then compared with the derivation's, and each
  disagreement is listed under `data.orchestration.graph_disagreements` as
  codes and identifiers; a `downstream` entry reached through an edge one side
  lacks refuses the plan. An ejected location, or the plain
  `dagster_dbt.DbtProjectComponent`, is loaded and its comparison reported
  `not_checked`. Without the `[dagster]` extra the plan is refused, naming it;
  `--no-parse` stores the plan without the load or the comparison, and says so.
- **`transform plan` shows the derived schedule's changed rows first, its
  orphans, a trigger outside its window and what its probes cost.** With
  `orchestration.vendor` set, the rows of `data.orchestration` put every row the
  plan changes first. A model no trigger reaches, which a hand edit can leave,
  is listed under `data.orchestration.orphans` with a warning naming the
  declaration that would schedule it. An `on_cron` entry kept as a hand edit
  whose ticks miss its own freshness window on some day of the coming year, the
  clocks' changes included, is listed as a divergence with `reason:
  outside_window`. Each observed source's probe is priced from the read its rung
  makes, defined once in `exmergo_dex_core.orchestration_probe` for the
  observation sensor to import: a `metadata` probe at the connector's own
  declaration (free on DuckDB and BigQuery, the billing minimum on Redshift
  Serverless, unknown where a connector declares nothing), a `scan` from the
  relation's size in production's catalog, read from metadata alone, and a
  `pruned` probe as unknown. `data.orchestration.probe_cost.per_day` multiplies
  each per-tick estimate by the most ticks one day holds at
  `orchestration.observation.minimum_interval`, and is `complete` only where
  every source was priced; with `<connector>.prod` unset, nothing is priced.

### Changed

- **The agent procedure and the skills teach orchestration.** The procedure every
  skill and `AGENTS.md` carry gains a step: a model that must be ready by a time
  is a `freshness` declaration, planned, never a schedule written by hand, and
  `data.orchestration` on the plan is read for the derived entry, the hand edits
  that stand and the probe price. The transform and maintain skills gain
  orchestration sections and a reference for the schedule derivation, the
  schedule file and the build through Dagster on dev, and the docs guides show
  the loop. Skill references no longer cite issue numbers, and a test keeps it so. ([#1916](https://github.com/exmergo/dex/pull/1916))
- **Breaking: dbt dev builds under `connector: motherduck` run on MotherDuck itself, and the local mirror is optional.** A build is priced from a free compile of each node, confirmed, held to the budget on the clock (dbt-duckdb takes no statement timeout, so at the deadline Dex interrupts dbt's statement on MotherDuck, then stops dbt), and settled from the time dbt reports, at least one CU-second per model on `pulse`. One token now serves reads and builds: `MOTHERDUCK_TOKEN` or `motherduck_token` in the environment, else a dbt profile output on `md:` that carries `motherduck_token`. A build needs a read/write token and is refused with a read-scaling one before dbt starts, and `connect test` reports the token's kind under `auth`. Every `transform` and `semantic` command, and every `--target dev` read, runs on MotherDuck; `dex mirror` keeps a free local copy that only `explore` and `maintain` read, under `motherduck.read_from: mirror`, and a refresh no longer reports dropped dev relations. A Cube or SLayer query on MotherDuck is refused by name until a golden of its SQL runs there. **Upgrading:** a project initialized before this release has a dev output pointing at the mirror file, which the build now refuses. Replace that output in `profiles.yml` with `type: duckdb`, `path: "md:<motherduck.database>"`, `schema: <motherduck.dev>` and, under `settings`, `motherduck_token: "{{ env_var('MOTHERDUCK_TOKEN') }}"`; the refusal spells it out. Set `MOTHERDUCK_TOKEN` to a read/write token. ([#1932](https://github.com/exmergo/dex/pull/1932))
- **`AGENTS.md` is an index, a sixth of its size.** An agent working in a checkout
  loads `AGENTS.md` whole in every session, and it had grown to 315 KB, most of it
  one table whose rows ran to 21 KB each. The table, the edits and declarations
  payloads and the envelope in full now live in `references/command-reference.md`
  (published as the Command reference page), word for word, and `AGENTS.md` keeps
  the procedure, one line per subcommand, a short envelope section and the
  guardrails, at 54 KB. A row of the reference is one line that starts with the
  subcommand as the index spells it, so an agent reads the one row it needs with
  a `grep`. `dex init` gains a row in both; it had none. An agent or a script
  that read a command's detail out of `AGENTS.md` reads it from the reference
  instead. ([#1958](https://github.com/exmergo/dex/pull/1958))

### Fixed

- **The Dex dbt component runs dbt on the target it checked.** In 1.19.5 the
  component checked `target` at load, but dbt still ran on `DBT_TARGET` or the
  profile's default, so a deployment load could pass the check with
  `target: prod` and build into the dev target. dbt is now passed `--target`
  with the checked target in either load mode, including the `dbt parse` that
  prepares the project's state, so `DBT_TARGET` and the profile's default no
  longer apply to the component's runs.

  These are now refused, where 1.19.5 accepted them:

  - `post_processing` or `template_vars_module` in a `defs.yml` or
    `component.yaml`. They were already refused in a `defs.yaml`; the refusals
    now read whichever file Dagster loads, and name it.
  - `freshness` or `tz` on a source entry in `dex_schedule.yml`, which nothing
    would apply.
  - A `store.backend` that is not a backend's name, or names no backend this
    install can select. The refusal does not repeat it.

  A source's key is now read through the component's `translation`. With a
  `translation` that changes keys, an `on_cron` condition ignored source keys
  that do not exist, so a model reading an unobserved source never ran. The
  schedule file's version is checked before its unknown keys.

  ([#1801](https://github.com/exmergo/dex/pull/1801))
- **A build through Dagster selects, refuses and prices exactly what it
  materializes.** `transform build --for-plan` on an orchestration plan now runs
  its own dbt steps (the price, a stale seed's reload, the compile and the build)
  on an exact selector of the nodes the run materializes, so an unrelated node
  named in `--select` no longer raises the estimate. A `--select` is refused,
  with nothing built, when none of the plan's models is in the dev target's
  manifest, and when the selection cannot be read before the build (a declared
  package not installed is named, with `transform deps`), instead of running
  deps, seeds and the compile first. A selection that changed between the
  listing the build was priced on and the build is refused rather than built
  under the earlier price. A schedule `transform apply` recorded is read as the
  schedule before the plan only where it hashes to the plan's preimage. ([#1875](https://github.com/exmergo/dex/pull/1875))
- **A team's code location cannot write into a build through Dagster's refusal or
  its JSON output.** `transform build --for-plan` on an orchestration plan names a
  duplicate asset key, with the files defining it, only when Dagster itself
  refused the load: a team's file raising an exception whose message reads like
  that refusal is reported as any other file that raises, by its type, file and
  line, with its message withheld. What the load writes to stdout now goes to
  stderr, so stdout is one JSON envelope: a `print` in a team's defs module, and
  dbt's warning that the held-out tests' tag (`dex_scheduled`, `dex_monitor`)
  matches no model, which a project without such tests printed on every build. ([#1876](https://github.com/exmergo/dex/pull/1876))
- **A plan's load check shows only Dex's own words when the Dex component refuses to load.** Each refusal the Dagster component raises now has a stable code, and its `DexComponentError` reads `[dex:<code> <key>=<value> ...] <message>`. `transform plan` reads only that bracket from `dg check defs`'s output and shows the message Dex holds for the code. It fills in only parameters shaped like identifiers (a target, a model, a line) and shows any other as `<withheld>`. Before, any line team code in the code location printed with the component's prefix became the refusal's reason. Now such a line can pick one of Dex's messages, never write one. A line with no code Dex defines reads as the exception's type and file, its message withheld, like any other failure in the team's code.

  A host that catches `DexComponentError` can read `.code`, `.params` and `.message` (the message without the bracket). `str()` starts with the bracket. ([#1900](https://github.com/exmergo/dex/pull/1900))
- **A build through Dagster leaves no bytecode in the orchestration project.**
  `transform build --for-plan` on an orchestration plan imports the code location
  in-process, and that import used to write a `__pycache__` folder beside each of
  its modules. It now writes none, so the build changes nothing in the repository
  but its artifact directory. ([#1916](https://github.com/exmergo/dex/pull/1916))
- **A plan's load check reads the dbt project apply leaves when a file is reached by several paths.** Apply writes through a link, so every path naming the edited file reads the new content. The throwaway copy `transform plan` loads the code location in holds no link, and it wrote an edit only at the edited path and the one file it resolved to. Two links to one file, an edit to a file links point at, or a file under a folder link left the other copies holding the old SQL, so the load could pass or refuse the plan on a graph apply never leaves. The copy now writes an edit at every copied path naming the same file, a new file under a folder link included. A plan deleting a file that a link in the dbt project or the code location points at is refused, naming the link, unless the plan deletes the link too, since the tree apply leaves would hold a link naming nothing. ([#1917](https://github.com/exmergo/dex/pull/1917))
- **A job's ticks are read in order and once, and whether it fires is read at
  its first tick.** In a zone whose clocks go back, the plan's `next_ticks` for a
  job could list a later tick before an earlier one and miss one: `0,30 * * * *`
  in `Europe/Rome` after `2027-10-31T00:00:00Z` read `01:00Z, 00:30Z, 01:30Z`,
  where Dagster ticks `00:30Z, 01:00Z, 01:30Z`. On the day the clocks go
  forward, two skipped times that Dagster fires once, at the instant the gap
  ends, were read as two ticks: `0,30 2 * * *` in `Europe/Rome` listed
  `2027-03-28T01:00Z` twice, and the coming year's count, and so
  `runs_per_day_average` and the job's price, read one run too many on each
  spring-forward day. The ticks are now Dagster's, in order and each instant once,
  for the job's `next_ticks`, `runs_per_day` and `runs_per_day_average`, and for
  the deadlines `maintain` reads a trigger against.

  The Dex component and an ejected location read whether a job never fires by
  whether the coming year holds a first tick, rather than by counting every tick
  of it on each load, over half a million for a `* * * * *` job. A cron with no
  tick in the coming year (`0 3 29 2 *` from a year with no 29 February) is still
  built and logged as never firing.

  A plan whose payload writes `dex_schedule.yml` itself is no longer refused for
  an `orchestration.scheduled_checks_cron` naming no day that exists
  (`0 3 31 2 *`), which that plan does not apply. It is made, with the setting's error under
  `data.orchestration.notes`, and its jobs are read as written: Dex's job as
  `not_compared`, a new `status` on `data.orchestration.jobs`, with no
  `settings`, and any other as `hand_added`. A plan that derives the job from the
  setting is still refused, naming it. ([#1933](https://github.com/exmergo/dex/pull/1933))
- **A scheduled-checks job no longer builds a model.** dagster-dbt selects a job's
  tests by their bare names, which dbt also reads as the folder of any model under
  them. A job of a test `review` in `models/staging/` therefore built the model in
  `models/staging/review/`, then failed, since Dagster had not selected it. A run
  that selects checks and no asset, a check launched by hand included, now passes
  `--resource-type test` to `dbt build`, for the Dex component and for an ejected
  location, so it builds nothing.

  The component adds the flag where its `cli_args` begin with `build`, the default,
  and pass no `--resource-type` of their own, which stands as written.
  Another test such a name reaches still runs in the job, and `transform plan`
  names and prices it. ([#1950](https://github.com/exmergo/dex/pull/1950))
- **`transform plan` prices probes and tests against the source the plan leaves.**
  If the new table cannot be resolved from the source declaration, the estimate
  is unknown until dbt parses the change. Unchanged sources keep their manifest
  placement. ([#1952](https://github.com/exmergo/dex/pull/1952))
- Dagster checks that never ran no longer open incidents when a model fails. `maintain incidents` names the failed model when matching local dbt results establish the cause. ([#1954](https://github.com/exmergo/dex/pull/1954))
- **The README install runs everything `dex demo` prints, `dg dev` included.**
  Every connector extra now installs Dagster (the `[dagster]` extra, which stays
  available by name), so `uv tool install "exmergo-dex-core[duckdb]"` needs no
  second install. The DuckDB install grows from about 276 MB to 559 MB; a bare
  `exmergo-dex-core` is unchanged. `dex demo` prints `dg dev` by the full path of
  the `dg` installed beside Dex, with that folder first on `PATH` for the one
  command, since a uv tool install exposes `dex` alone and Dagster looks for `dbt`
  on `PATH`. Where Dagster is missing, the install Dex names is the uv form first,
  then pip. ([#1958](https://github.com/exmergo/dex/pull/1958))
- **A cron's two day fields combine as Dagster combines them.** A schedule
  whose day of month or day of week is stepped from `*` was read as firing only
  where both fields match, so `maintain incidents` missed most of the runs
  Dagster fires for `0 0 */2 * 1`, which it fires on odd days and on Mondays,
  and for `0 0 1 * */2`. The plan's schedule view read `0 0 */2 * 0-6` as every
  day, where Dagster fires it on odd days only. Both now read the fields as
  Dagster's iterator does: a day field restricts nothing where one of its items
  is a bare `*`, or where it names every day and the other day field holds a
  `*`, and where both fields restrict the days, a day fires where either
  matches. This holds for the missed runs and deadlines `maintain` reads, and for
  the plan's `next_ticks`, `runs_per_day` and the window checks of a hand-edited
  trigger. ([#1959](https://github.com/exmergo/dex/pull/1959))
- **An `orchestration_yml` edit no longer writes into a folder spelled in
  another case on macOS.** On a disk that ignores case, a plan writing
  `src/x/defs/Y/defs.yaml` where `src/x/defs/y/` exists was admitted on macOS
  and wrote into `y/`, because the path check compared the spelling
  `resolve()` returned, which macOS leaves as requested. Each part of the path
  that already exists, the orchestration root and the file included, is now
  held to its folder's own listing, so plan and apply refuse it on macOS as they
  already did on Windows. A name that differs from the one on disk only in its
  Unicode normalisation (a composed accent against a decomposed one), which
  macOS also reads as the same name, is refused the same way, and so is a folder
  on the way that exists and cannot be listed. On a disk that keeps case apart,
  as Linux does by default, `Y` beside `y` is still a folder of its own and
  plans.

  If `orchestration.path` in `.dex/config.yml` is spelled otherwise than its
  folder on a Mac (`orchestration` for an `Orchestration/` folder), orchestration
  plans and applies now refuse it, and `maintain diagnose` no longer reads the
  schedule through it: spell `orchestration.path` as the folder is listed. ([#1969](https://github.com/exmergo/dex/pull/1969))
- **A scheduled model is built at its tick from a load that landed before it.**
  The Dagster component's `on_cron` condition counted a source only where it
  changed after the tick, so a load observed at 04:30 left a model on a 05:00 cron
  unbuilt at its deadline, and the next load was spent on the old tick. A model now
  reads each observed source against its own last build: it is built at the tick,
  with its `downstream` parents and once, where the source changed since, and still
  waits for the source where it has not. A failed build is tried again at the next
  tick. Where the model declares a deadline, a load that lands between the tick and
  the deadline builds it once more.

  A model whose parent runs on another cron (staging at 05:00, its mart at 06:30)
  is now built at its own tick rather than a day late, and one whose parent ticks
  later is built from the parent's previous build rather than held for it.
  An ejected location applies the same rule. ([#1972](https://github.com/exmergo/dex/pull/1972))
- **A `.dex/config.yml` write that fails leaves nothing beside the config.**
  `dex config set --confirm` and `dex config unset --confirm` write the new text
  to a sibling file, `.dex/.config.yml.dex-edit`, and move it into place. Where
  that write failed (a full disk, a file size limit), the config was left as it
  was, but the partly written sibling stayed beside it. It is now removed, on
  Windows too where the config is read-only and the write fails for that.
- **A materialization over 200 dbt resources keeps the held-out tests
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
- **A moved version of a versioned model is no longer priced from where it
  built before.** The per-run price `transform plan` gives each generated test
  (`data.generated_tests`) reads as unknown (`placement_changed`) where the plan
  changes where the tested model builds. That now covers a version of a
  versioned model too: a change to its own `versions[].config` alias, schema or
  database, to the `config()` of the file that builds it (named by its
  `defined_in` or its `<name>_v<N>` stem, or deleted), or to its `defined_in`.
  Before, only the model's own `config` and a file named like the model were
  read, so such a test was priced over the relation the compiled manifest still
  named. A plan that moves no model reads as before.
- **The partition window's checks now reach every model that carries a window,
  and read the window itself.**

  - A model whose SQL already reads `min_date` and `max_date` is still accepted
    as written, but it is held to the replay rule the rewrite is: under
    `append`, or `merge` or `delete+insert` with no `unique_key`, it is refused,
    naming both fields. It is refused too where it reads the vars only outside
    its `{% if is_incremental() %}` branch, whose incremental run would keep its
    own filter, so a backfill of an old window skipped that window's rows.
  - An edit to a model that carries the window Dex wrote is held to the same
    checks as the rewrite, against the branch as it read before the window: it
    may change the window arm, never drop the fallback or change the full build.
    The window arm is read too: one `WHERE` filtering the model's rows has to
    AND `>= min_date` and `< max_date` on the partitions' column (on the input
    column the model outputs it from, where it renames it), each bound the date
    itself, so `where 1=1`, a closed `<=`, a shifted bound or bounds inside an
    `EXISTS` are refused, naming the model. A window the model wrote for itself,
    in another shape, is held only to the rules for a model that reads the vars.
  - The partition column is followed along its whole path, through every CTE,
    subquery and `*` modifier, and the watermark's column is read in the SELECT
    that compares it. A CTE that shifts the clock under its own name, or a
    `* replace` of it, is now refused instead of windowing the unshifted clock,
    and a join that also outputs the other relation's clock under another name
    now rewrites instead of being refused as ambiguous. A CTE's column list is
    read by position, and a table is told apart by its schema and database.
- **The schedule a plan derives describes the project as the plan leaves it,
  not as the last compiled manifest saw it.** Where the plan restated something
  the manifest also records, the manifest used to win, so the written
  `dex_schedule.yml` could name a model the project no longer builds, and the Dex
  component refused to load it.

  - A `dbt_project.yml` edit that drops a folder from `model-paths` takes its
    models out of the schedule, and one that adds a folder brings its models in.
  - A model whose SQL or YAML entry the plan edits (or every model, where the plan
    changes the `models:` config or a path of `dbt_project.yml`) is read from the
    files as the plan leaves them: a model the plan enables, or turns from
    `ephemeral` into a table, gets its entry. An unedited model keeps the
    manifest's answer.
  - A source's relation is the manifest's only where it agrees with the source's
    YAML. A source that keeps its name but changes its `identifier`, schema or
    database is read from the YAML, or is unknown where the YAML names no
    database, never the old table's.
  - A hand-kept entry under a model's bare name stands for the version that name
    builds once the plan versions the model, so no second entry is derived for the
    same model. The divergence names the version under `stands_for`.
- **The schedule derivation keeps a reliable record of what Dex last wrote, so
  a hand edit is never overwritten and a generated entry is never kept as a hand
  edit.**

  - The plan is pinned to `dex_schedule.yml` as the derivation read it, an absent
    file included. A save between that read and the plan's storage now refuses
    the plan, naming the file, instead of being overwritten on apply with no
    conflict.
  - The derivation is stored in the same write as the plan. A store that cannot
    write it stores no plan, where a plan used to be stored without its record.
  - A plan document carries the derivation inside its digest, and
    `transform apply --plan-file` records it in the checkout's plan store where
    there is one. A 07:00, then 08:00 through `--plan-file`, then 09:00 sequence
    now ends at 09:00, with no divergence.
  - An entry removed by hand is recorded apart from the derivation, so it stays
    removed, and reported, across a plan where nothing derives it.
- **`transform plan` names and prices the other tests a scheduled-checks job
  runs.** dagster-dbt selects each of a job's checks by its test's fully
  qualified name, which dbt reads as a prefix, with its default eager selection:
  another test of the same name, a test in a folder of that name, and every test
  of a model a name reaches ran on the job's schedule too, outside its price. The
  Dex component now reads those tests once per job and op with dbt's own
  selection, records them per job in its graph file
  (`scheduled_checks.jobs[].reached`) and logs them at load, an ejected location
  included. The plan lists them under each job (`data.orchestration.jobs[].reached`,
  and `data.orchestration.job_reach`), and the derived job's price counts them,
  priced after the code-location load in one call (`price.reached`,
  `by_test[].reached`). Where the plan cannot read them (`--no-parse`, an ejected
  location, no Dex component, a graph file not written, unreadable or built from
  another schedule, or a plan that stores nothing because every edit matches the
  tree), the derived job's price is no longer `complete`, and
  `price.reach.reason_code` says why. A plan that loads its code location and
  whose job reaches nothing beyond its own checks prices it as before.


## [1.19.5] - 2026-12-09

### Added

- **`dex init` proposes `dbt_prod_target` from the profile when adopting a
  project.** Where `dbt_prod_target` is not set and exactly one profile output
  beside the dev target has a name `transform build` refuses as production
  (`prod`, `production`, `prd`, `live`, `release`, `main`, any case),
  `data.prod_target` is `proposed` with the
  `dex config set dbt_prod_target ... --comment` that sets it, listed as a
  non-blocking missing input. Several such
  outputs are listed under `candidates` with none chosen. Init reads output names
  only and never writes the setting: `config set` shows the diff and writes on
  `--confirm`. ([#1698](https://github.com/exmergo/dex/pull/1698))
- **An `orchestration:` block in `.dex/config.yml`.** It says where a project's
  orchestration lives and the defaults a schedule is derived with: `vendor`
  (`dagster`, or unset for orchestration off), `path` (default `orchestration`),
  `default_schedule` (`{cron: "0 5 * * *", tz: UTC}`), `deadline_lead` (`2h`),
  `scheduled_checks_cron` (`"0 3 * * *"`), `instance` (`{url, token_env}`) and
  `observation` (`{enabled: true, minimum_interval: 15m}`). A cron is held to five
  plain fields and refused naming the field at fault; a zone to an IANA name; a
  duration to the declarations' grammar. `deadline_lead` is refused at 24h or more,
  since Dagster refuses that window when the code location loads in production.
  `path` must stay inside the repository's own folders, a symbolic link out of it
  included. `instance.token_env` names an environment variable: it is the one
  setting with a credential-like name that `dex config` writes and shows, and a
  value that reads as a token is refused without being repeated. The block holds no
  store, which the deployment selects; a `store` key is reported as having no
  effect. `dex config get|set|unset|validate` cover the block like every other
  setting. No command reads it yet. `references/orchestration.md` describes it.

  Hardening on the way: a refused `semantic.cube.url` (and the new
  `orchestration.instance.url`) no longer repeats the URL, so a password or a
  query-string token written into one is not echoed; and a `DexConfig` validation
  error no longer carries the values it refused. ([#1778](https://github.com/exmergo/dex/pull/1778))
- **Every store says how far its spend lock reaches.** The cumulative ceiling
  (`budget.session_ceiling`) binds among the commands that share a store's ledger
  and its spend lock, and until now how far that lock reached was nowhere stated. Each
  store now declares it as `lock_scope`, a `LockScope`: `none` (no lock, the
  ceiling is advisory), `process` (`MemoryStore`), `host` (`FilesystemStore` and
  `SqliteStore`: every process on one machine opening the same files) or `shared`
  (no shipped store). `connect test` reports it as `data.lock_scope`, and
  `lock_scope_of(store)` reads it back, answering `None` where a store declares
  nothing or claims a reach with no lock behind it. The ceiling is an agent-session
  guard, and `host` covers an agent session and the checks dex runs inside an
  orchestrator it starts in development from the same checkout, which spend
  through the same `.dex/`.

  **Conformance:** every tier's contract now fails a store that declares no
  `lock_scope`, has a lock and declares `none`, or claims a reach with no lock. A
  third-party backend adds one class attribute (a plain string is enough), and
  `expected_lock_scope` on its conformance subclass holds it to the value it means.
  `references/storage.md` describes the scopes. ([#1784](https://github.com/exmergo/dex/pull/1784))
- **A Dex dbt component for Dagster, which applies `dex_schedule.yml`.**
  `exmergo_dex_core.dagster.DexDbtProjectComponent` (the `[dagster]` extra) is
  `dagster_dbt.DbtProjectComponent` plus the schedule file: each model's entry
  becomes its automation condition (`on_cron` in the entry's zone, with
  `all_deps_blocking_checks_passed()`, or `any_downstream_conditions()`) and its
  freshness policy (`FreshnessPolicy.cron` for `materialized_by`,
  `FreshnessPolicy.time_window` for `materialized_within`), and a dbt test's
  check blocks its children exactly when the test's severity is `error`. An `on_cron` condition ignores the dbt sources
  no `observation` entry names, since nothing ever updates them and the model
  reading one would otherwise never run; the keys it ignored are recorded. The
  schedule file's version 1 schema, and what it refuses to load (naming the
  entry), live in `exmergo_dex_core.orchestration_schedule`, which needs no
  Dagster. At load the component writes the graph it built beside the schedule
  file (`dex_schedule.graph.json`), refuses any template but
  `{{ context.project_root }}` and a non-credential `{{ env.DEX_* }}` or
  `{{ env.DBT_* }}` in `target`, `project` or `schedule` (and refuses
  `post_processing` and `template_vars_module`), pins values-free mode and the committed daily ceiling for
  the process, and builds its engine on the store its `store` attribute names. A
  deployment load refuses Dex's dev target; only Dex's own build, in-process,
  loads on it. `references/orchestration.md` describes the file and the
  component. ([#1785](https://github.com/exmergo/dex/pull/1785))
- **A Dagster sensor writes a failing dbt test's cause onto its asset.** The Dex
  dbt component now registers `dex_diagnose`, running by default: for each dbt
  test's check a finished run evaluated as failed, it diagnoses the incident the
  failure belongs to, once, and writes the answer onto the check's asset as one
  `dex_diagnosis` metadata entry (`dex.dagster.diagnosis` version 1, published as
  `exmergo_dex_core/schemas/dagster-diagnosis.v1.json`): the verdict, each
  candidate cause's owner, kind, check, finding and reason, the repair steps as
  codes, and the identifiers they name, never free text. The incident comes from
  the check's own history in the Dagster instance, read from typed fields only,
  so the incident read spends nothing. On a billed connector the diagnosis runs
  only under the committed `budget.ceiling`, records `no_committed_budget`
  without one, and records the checks the ceiling leaves no room for as the
  offer; the store's `lock_scope` is recorded on every entry.
  `DexEngine.diagnose_codes` is the library entry behind it, the one way to
  diagnose on an engine pinned to values-free mode, and each `maintain diagnose`
  repair step now carries a `code`. `references/orchestration.md` describes the
  sensor and the entry. ([#1795](https://github.com/exmergo/dex/pull/1795))
- **A `motherduck` connector reads one MotherDuck database's catalog, priced by
  instance size.** `connector: motherduck` with a `motherduck` block (`database`,
  a `schemas` allowlist, and the `instance` the token runs on) makes
  `connect test` and `explore inventory` read tables, columns, row counts and
  sizes from free catalog metadata, and prices compute per query on `pulse` and as
  wall clock plus a stated cooldown and a one-minute minimum on every other size.
  The token comes from `MOTHERDUCK_TOKEN` or `motherduck_token` alone; with
  neither set every command refuses before anything opens, so the extension never
  starts a browser login. dbt never builds on MotherDuck, and reading rows live is
  refused for now, naming `dex mirror`. Install the `[motherduck]` extra. ([#1796](https://github.com/exmergo/dex/pull/1796))
- **`dex mirror` copies a MotherDuck database into a local DuckDB file Dex
  owns.** The allowlisted tables of `motherduck.database` are copied into
  `.dex/mirror/<database>.duckdb`, whose three-part identifiers match the live
  database's, so the file is the free dbt dev target for MotherDuck and an offline
  copy every command reads once `duckdb.path` points at it; running it again
  refreshes the copy, so a refresh then `maintain check` makes drift a cheap loop.
  The copy is priced from free catalog metadata and asks before it spends, runs
  under a watchdog that stops it when the budget runs out, is settled per table in
  the spend ledger, and is swapped into place only when complete. A file at the
  path that Dex did not create, or one another process holds open, is refused with
  no flag to override it, and `.dex/mirror/` gets a `.gitignore` of `*`. Views are
  skipped, flagged personal data is named, and the command is refused in
  values-free mode. ([#1796](https://github.com/exmergo/dex/pull/1796))
- **dbt under `connector: motherduck` builds into the local mirror, with no
  config switch.** `transform init` writes a `type: duckdb` dev output on the file
  `dex mirror` keeps, building into `motherduck.dev`. Every `transform` command
  but `init`, the `semantic` authoring commands and any command given
  `--target dev` then run on that mirror, free, while `explore` and `maintain`
  keep reading MotherDuck; `motherduck.read_from: mirror` sends those to the
  mirror too. Both reads share one `.dex/` cache. A profile whose path names
  `md:`, or whose schema is not `motherduck.dev`, is refused, and so is a build
  before the mirror exists, naming `dex mirror`. dbt has no route to MotherDuck. ([#1799](https://github.com/exmergo/dex/pull/1799))
- **MotherDuck is read live, priced and inside the budget.** Under
  `connector: motherduck`, `explore profile`, `explore query`, `explore map`,
  `explore relationships --verify` and the scanning half of `maintain` now run on
  MotherDuck itself instead of refusing. Each returns `needs_confirmation` with an
  estimate in compute-seconds priced from the tables' storage bytes, charges every
  statement against the confirmed budget before it runs, interrupts it on
  MotherDuck when the budget runs out, and settles what it ran for in the spend
  ledger with a dollar translation. On a wall-clock instance the cooldown after
  the last statement is quoted once per command and settled as a line of its own.
  The catalog stays free, and `connect test` reports `live_reads: priced`. ([#1799](https://github.com/exmergo/dex/pull/1799))
- **A read-only reader of Dagster's run history.** `exmergo_dex_core.maintain.dagster_runs`
  reads the newest runs of the Dagster or Dagster+ instance
  `orchestration.instance.url` names, with the token from the variable
  `orchestration.instance.token_env` names, through a field allowlist that never
  requests event messages, error text, run config or tags, and bounded by a run
  count (20 by default, at most 2,000, a larger ask cut and counted). An
  unreachable instance, a refused token or an unrecognised answer is a reason code,
  never an empty history. Counts and shares are typed (`exmergo_dex_core.readings`:
  `Count` and `Ratio`). No command calls the reader yet. The `[dagster]` extra now
  also installs `dagster-webserver`.
- **Dagster's run history as an incident source.** `dex maintain incidents` reads
  a third source, `dagster`, where `orchestration.instance.url` names an instance:
  its newest runs (as many as `--invocations`), each check execution of a dbt test
  an observation and each run's commit read from the `dagster/git-sha` and
  `dex/git-sha` tags alone (`commit_basis: orchestrator`). No instance reports
  `dagster: missing`, never an empty history. Where Elementary recorded the dbt
  invocation a Dagster run executed, Elementary's row stands and Dagster supplies
  the commit. The Dex Dagster component now tags each run it executes with
  `dex/git-sha`, runs dbt with `ORCHESTRATOR=dagster` and `JOB_RUN_ID=<run id>`
  so Elementary records the run, and names each check's dbt test in its graph
  file.

### Fixed

- **`maintain coverage` no longer counts Elementary history monitors as asserting tests.** A model whose only tests are monitors (`volume_anomalies`, `freshness_anomalies`, `column_anomalies`, `dimension_anomalies` and the other history tests) now reads as untested, monitors are counted apart in `summary.tests.by_kind.monitor`, and the summary ratios name the exclusion in their `of` text. `data_freshness_sla` still counts: it judges this run's rows, not earlier runs' history. ([#1763](https://github.com/exmergo/dex/pull/1763))
- **`maintain coverage --mutate` now skips models whose only in-scope tests are
  Elementary monitoring tests.** Instead of attempting them on every refresh and
  returning a generic refusal, the batch skips them from the manifest under
  `elementary_monitoring_only` (while still attempting them on free local connectors
  when regular downstream tests are in scope) and maps direct mutation refusals
  with the same reason code. ([#1776](https://github.com/exmergo/dex/pull/1776))
- **A billed command on the SQLite store no longer fails with "database is
  locked".** `cache.backend: sqlite` held its spend lock as a `BEGIN IMMEDIATE`
  on one connection while the cost gate read the day's spend and booked its
  reservation through another, which SQLite would not let write while the lock was
  open. Every billed command waited five seconds and failed, as `database is
  locked` with a `budget.session_ceiling` set and as an unreadable ledger on a new
  `.dex/dex.db` without one. While a thread holds the lock, the store's own reads
  and writes of that file now run inside the lock's transaction, so the reading and
  the booking are one step, and the file is created before the lock is taken. ([#1784](https://github.com/exmergo/dex/pull/1784))
- **A `ref('package', 'model')` in a schema-YAML relationships test no longer
  reads as a join to the package.** The shared `ref()` pattern took the first
  quoted argument as the model, so a two-argument ref named the package instead
  of the model it points at. The pattern now takes the second positional argument
  as the model, with the version rules unchanged, so every reader that traces a
  dbt-level name agrees. ([#1792](https://github.com/exmergo/dex/pull/1792))

### Security

- **The duckdb connector refuses an `md:` or `motherduck:` path.** `--path md:<db>`
  or `duckdb.path: md:<db>` opened MotherDuck, which bills compute, through the
  free local adapter with no cost guard. Both are now refused, naming the
  `motherduck` connector. MotherDuck tokens are also withheld from every dbt child
  Dex starts, and a JSON Web Token in any message is redacted. ([#1796](https://github.com/exmergo/dex/pull/1796))


## [1.19.4] - 2026-12-06

### Added

- **A `[dagster]` extra carries the Dagster runtime.** `pip install
  "exmergo-dex-core[dagster]"` installs Dagster, dagster-dbt (with its dbt-core),
  dagster-dg-cli and dagster-graphql, importable as `exmergo_dex_core.dagster`, the
  first piece of running dex inside Dagster (#1716). `[all]` includes it. Without
  the extra, importing that package refuses with `reason: prerequisite`, naming
  the install, rather than failing with an ImportError, and no other part of the
  engine imports Dagster, so every other install is unchanged.

  The skill wrapper installs the extra wherever `.dex/config.yml` sets
  `orchestration.vendor: dagster`, for every command and for `--warm`; without that
  setting it resolves exactly the extras it did before.

  Installing the extra holds dbt-core below 1.13 (dagster-dbt's cap) and typer
  below 0.26 (dagster-dg-cli's). ([#1764](https://github.com/exmergo/dex/pull/1764))
- **`dex explore lineage` returns the project graph, and what a plan reached in it.**
  It reads the dbt manifest on disk: sources, models, seeds, snapshots, semantic
  models and metrics, with typed edges, each node's declared grain, population
  shape, PII flags and attached tests. `--select` takes dbt selection syntax with
  `--upstream`/`--downstream` depth, and refuses a method only dbt evaluates.
  `--for-plan` marks each node edited, reached or outside, with the comparison and
  build evidence for each, and `unchecked` with a reason code where nothing checked
  it. Free, connectionless and values-free; the payload is versioned and validates
  against a JSON schema shipped in the package. `DexEngine.lineage()` returns the
  same payload. ([#1770](https://github.com/exmergo/dex/pull/1770))
- **One node id for a project node, with every translation in one place.** Inside a project a node is its model label: `<name>` for an unversioned model, `<name>.v<N>` for a version, as dbt spells it in `--select`. A versioned model's bare name is never a node of its own; as a reference it reads the latest version, and as a selection every version. Between projects, the join is the warehouse relation. The new `exmergo_dex_core.node_ids` module translates a node id to and from its manifest unique id, its file stem (a `defined_in` stem included) and its warehouse relation, built from a dbt manifest, from the project's files with no compile, or from any format's `ProjectDefinitions`. A name that names nothing, such as a version the model does not have, comes back empty with a reason code rather than a guess. `references/project.md` describes the rule under "Naming a node" (#1710). ([#1771](https://github.com/exmergo/dex/pull/1771))
- **`dex transform graph-check` compares the project graph Dex reads from the files with the graph that runs.**
  Dex reads a plan that is not yet applied from the project files, while dbt runs
  what its manifest holds, so a plan that relies on both should pass this check
  (#1714). It names every node
  with its node id (`<name>`, or `<name>.v<N>` for a version) and reports each edge
  found on one side only, each built node one side lacks, and each endpoint that
  names no node, such as a versioned model's bare name, as identifiers and codes.
  It reads the manifest on disk, or with `--graph-file` a `dex.project_graph` file an
  orchestrator writes. A model there may be named by its label, unique id, file
  stem or warehouse relation. A model disabled through a var reads as
  `reason: disabled`. An ephemeral model the orchestrator does not list is
  contracted out of the comparison. Free on every connector: it opens no
  connection and runs no dbt. `exmergo_dex_core.graph_check` writes and reads the
  graph file and runs the check on a project held in memory. `references/project.md`
  states the rule under "Which graph answers what". ([#1773](https://github.com/exmergo/dex/pull/1773))

### Changed

- **A free local connector no longer warns that there was no confirm handshake.**
  On DuckDB, every command that would have asked for cost confirmation put a
  `no confirm handshake` note at the top of `warnings`, even though nothing went
  wrong and nothing was asked of the reader. Those commands still run without
  asking; the envelope just no longer carries that note. A billed connector still
  returns `needs_confirmation` when the handshake is required (#1520). ([#1675](https://github.com/exmergo/dex/pull/1675))

### Fixed

- **`transform compare` names a held DuckDB lock instead of blaming the model.** When another `DexEngine` in the same process, or another process, held the dev DuckDB file open, dbt could not open it to compile and the comparison came back `baseline_not_compilable`, pointing at the SQL and at `dbt compile`. It is now `not_checked` with `reason_code: dev_target_locked` and a fixed detail naming the held connection, and that verdict is not recorded on the plan. On DuckDB, `transform build` now releases the engine's connection when the build finishes, with or without `--verify`, as `transform compare` already did, so a second engine in the same process can compare or build against the same file without the first calling `close()`; an engine that ran `explore`, `transform plan`, `transform repair` or `transform test` still holds its handle until it is closed. ([#1601](https://github.com/exmergo/dex/pull/1601))
- **`transform plan` names an edit path written from the repository root.** Edit
  paths are relative to the dbt project directory. Where the project sits below the
  repository root (the demo's `demo_project/dbt`, or a `dbt_project_dir` pin), an
  edit addressed from the root, such as
  `demo_project/dbt/models/staging/stg_orders.sql`, was refused as outside the
  project's authored paths or, with a declaration, as a model whose SELECT list
  did not produce the declared columns, which sent an agent to rewrite the SQL
  rather than the path. Where the path, with the project directory removed, names
  an existing project file, the plan now refuses naming the path, the project
  directory it should be relative to, and the path to write instead. ([#1692](https://github.com/exmergo/dex/pull/1692))
- **An over-ceiling refusal on Snowflake names the idle tail when it sets the
  price.** On a warehouse with a long `AUTO_SUSPEND` (600 seconds by default), a
  command that resumes it is priced at the idle tail, so a small read such as a
  first `maintain incidents` could be refused under a modest `budget.ceiling` with
  nothing saying why the estimate was so large. Where the tail is most of the
  estimate, the refusal now states the command's own work, what `AUTO_SUSPEND`
  makes it bill, and the remedies `connect test` names: a 60-second
  `AUTO_SUSPEND`, or `snowflake.suspend_after_command` with the `OPERATE` grant it
  needs. It also says that the setting lowers the estimate only after a run whose
  budget covers the tail has suspended the warehouse once. It applies to every
  command that refuses through the shared cost handshake. The estimate and the
  ceiling are unchanged. ([#1693](https://github.com/exmergo/dex/pull/1693))
- **`maintain incidents` and `maintain diagnose` name the failed model behind a skipped test.** When a model failed to build, dbt skipped its tests, which read as unobserved, so no incident opened and `maintain diagnose` could report nothing on a project whose model was failing. `maintain incidents` now adds a note for each selected test its latest build skipped because a parent failed, naming the failed node and the run, as `maintain verify`'s build status reads it, so an empty list is not read as healthy. `maintain diagnose` gives an open incident whose test was skipped this way a `not_checked` `parent_build_failed` candidate with the failed node (`evidence.caused_by`) and its run (`evidence.run`) (#1659). ([#1697](https://github.com/exmergo/dex/pull/1697))
- **A failed or changed model version is named by its version.** `transform build` named a failed version of a versioned model by its bare model name in `data.prerequisites`, so two failing versions read the same. It also missed that the plan had edited the version a deliverable required, and reported the failure as `independent`, the claim that the plan could not have caused it. Both now name the version, `dim_customers.v2`, and an edited version reads `edited`. `maintain diagnose` could never confirm a project change on a versioned model, because it asked `maintain verify` about the bare name while verify reports each version by its own; it now asks about the version (#1710). ([#1771](https://github.com/exmergo/dex/pull/1771))


## [1.19.3] - 2026-12-03

### Added

- **`maintain coverage` matches a declared fact to the tests that carry its claim.** A test Dex rendered for a grain, a reference or a `never` null rule names the fact it checks in `config.meta.dex.claim` (#1448); the declarations section now matches it to that fact by the claim, whatever its kind or column, and shows `claim` on the test's entry in the resource's `tests` list. A test with no claim, hand-written or rendered before #1448, is matched by kind and column as before, as is a generated test such as `dex_freshness`, and each fact says which under `matched_by`. A test whose claim names no fact the declaration still states, a stale render or a test of a model or column renamed since, is listed under `declarations.stale_claims` (a generated test never is, since its claim depends on more than the declaration); it still counts where its kind and column match, so a rename keeps its coverage. Where the declared fact changed, remove the test and declare the fact again to render it with a current claim; a test of a renamed model or column keeps its claim on purpose, so its history stays with it: leave it as it is (#1498). ([#1504](https://github.com/exmergo/dex/pull/1504))

### Changed

- **A changed freshness lag or continuity grain now replaces its old test.**
  Changing `max_lag`, or a continuity `grain` or `by`, used to render the new
  test beside the old one, which kept running and failing the build on the old
  lag. The plan's `schema_yml` diff now removes the superseded `dex_freshness` or
  `dex_continuity` where it is exactly as Dex rendered it and its replacement is
  listed. The row reads `status: retired`, with `replaced_by` naming the new
  claim. A test someone configured, one with nothing to replace it, and one shared
  through a YAML alias stay listed as `stale`, with `kept` saying why. A version
  that overrides a shared declaration no longer carries the shared entry's old
  test into its own entry, and `transform declare` proposes the retirement for a
  model an earlier plan left with both tests. ([#1636](https://github.com/exmergo/dex/pull/1636))

### Fixed

- `dex maintain check` no longer reports the Elementary dbt package's own tables as drift. Every run grows the package's history tables, leaves some of them empty and some columns NULL, and an upgrade adds a column, none of which is the project's to act on. The schema, volume and grain axes now leave those tables out, on `check` and on `maintain schema`, `volume` and `grain`, so nothing is scanned or priced on them. `data.excluded` names what was left out and a note says so. Your own tables in the same schema are still checked, a table you name is checked whatever it is, and `--include-elementary` checks the package's tables too. ([#1635](https://github.com/exmergo/dex/pull/1635))
- **`maintain snapshot` no longer pins a cached profile a build has moved past.**
  Before pinning the exploration cache, it compares each profile's columns with
  the relation's free table metadata and reads the relation's last successful dbt
  build. A profile whose columns changed is pinned from the metadata, so the next
  `maintain check` no longer reports the columns a build added as `column_added`;
  one older than the relation's last build is pinned with refreshed row counts.
  Both are reported under `data.baseline.profile_check` with the
  `explore profile --refresh` that restores them, and a half the snapshot could
  not check says `unchecked` with a reason. ([#1637](https://github.com/exmergo/dex/pull/1637))
- Declaring a column again with another `references` now moves the
  `relationships` test Dex rendered for the old parent: its `to:`, `field:` and
  claim are rewritten in the same plan, and the rest of the test is kept. A
  `relationships` test Dex cannot prove it rendered (no claim, or the claim of
  another fact) stays as written, and the plan warns that the column's test checks
  a different parent than its declaration names. ([#1638](https://github.com/exmergo/dex/pull/1638))
- **A build estimate that leaves work out is no longer labelled `exact`.** On a
  cold BigQuery dev target some nodes cannot be dry-run, and a `--verify` phase
  can fail to price before the build creates what it reads. The total was then a
  floor, yet `cost.estimate_quality` still read `exact`. Those gaps are now named
  in `cost.unpriced` as `build_nodes` and `verification`, beside the Elementary
  codes. `estimate_quality` follows the list on the ask, on every refusal, on the
  finished build and on the library's `Result.cost`: `approximate` for a partial
  total, `unknown` for a zero total that leaves work out, and `exact` only when
  nothing was left out.
  A build whose estimate leaves out only Elementary work now reads `approximate`
  too, since `cost.unpriced` already called that estimate a floor. The warnings
  naming the unpriced nodes and phases, the spending gates and settlement are
  unchanged. ([#1639](https://github.com/exmergo/dex/pull/1639))
- **`transform plan` no longer writes a unit or measure monitor on a column the cached profile types as non-numeric.** A `unit: fraction` or `unit: percent` column, or a measure, on a text, boolean or temporal type was given monitors the package never computes, so they always passed. The monitor is now withheld as `not_numeric`, and its row names the cached type, the profile that typed it and the `explore profile` that would refresh it. A column with no cached profile is still written, and its row names the `explore profile` that would settle its type only where the type is unsettled. The type now settles the column even where the profile carries no distinct count, a list, struct, or map spelling no longer reads as numeric through its element type, and a non-numeric type on any version of a versioned model withholds the shared monitor. ([#1683](https://github.com/exmergo/dex/pull/1683))
- **The Elementary monitor gate no longer misreads `target.name in ('x')`.**
  Jinja reads a parenthesised single item with no trailing comma as a string, so
  `in` and `not in` there test for a substring, not for one of a set of names.
  The gate read it as a one-name set, so `{{ target.name not in ('nonprod') }}`
  counted the package as enabled on `prod`, where dbt disables it, and monitors
  were written that never ran. Such an expression is now read as `unknown` with
  `expression_unread`, like any expression dex cannot read. Add a trailing comma,
  `('nonprod',)`, or write a list, `['nonprod']`, to have it evaluated. ([#1695](https://github.com/exmergo/dex/pull/1695))


## [1.19.2] - 2026-11-28

### Added

- **`dex maintain diagnose` names a source whose rows arrived after the run
  read them.** The pipeline ran on time and the loader was late, so the run
  built the model without rows that had not landed yet. Diagnosis now reads that
  as a cause, `source_arrived_late`, owned by the loader. It is confirmed when
  some rows of the failing run's window landed after that run started, and every
  row of the last passing run's window had landed before it started. The arrival
  time is the source's dbt `loaded_at_field`, or a column a staging model
  declares with `freshness.basis: capture`, and never a business timestamp. The
  window is read from the failing test's own time column, or from the time
  column the tested model declares. The read is one count statement per source,
  priced with the other checks, and returns counts only. Where no arrival time
  or window can be read, the answer says `no_capture_time`, `no_run_times` or
  `window_unknown` instead of ruling the loader out. `dex demo` now seeds this
  case too: a `shipments` source whose last day landed minutes after the newest
  build started, so the tour ends at two incidents and a cause for each. ([#1629](https://github.com/exmergo/dex/pull/1629))

### Fixed

- **A statement BigQuery will not plan inside a statistics probe reads
  `execution_failure`, not `internal`.** The exact distinct-count, composite-key,
  value-domain and combined table probes that `explore profile`, `explore map`,
  `explore relationships` and the `maintain` commands run on BigQuery let a
  `BadRequest` or `NotFound` from the dry run or the job insert escape bare, so
  the envelope read `internal`, which a host takes for a crash and may retry. They
  now raise the same typed refusal `explore query` already did, carrying
  BigQuery's own words and `data.stage: "plan"`: nothing ran and nothing was
  billed, so the statement has to change (#1000).

  The job insert is typed this way for every BigQuery statement. A bytes-billed
  refusal answered there is a budget verdict rather than a plan refusal: it takes
  the same widen-and-retry it takes when the job fails on it, and past the budget
  it refuses on cost. That includes profiling, which used to fall back to
  metadata on that answer at the insert. It now gets its aggregates where the
  budget covers them, and `explore profile` otherwise stops with its usual budget
  refusal, keeping what it already profiled. The combined table probe still hands
  back to the separate probes when its own dry run is refused, now on a `NotFound`
  as well as a `BadRequest`. Profiling still degrades to metadata when BigQuery
  will not plan an aggregate batch, at the dry run or the insert. ([#1628](https://github.com/exmergo/dex/pull/1628))


## [1.19.1] - 2026-11-27

### Added

- **A unit or a measure's additivity now writes an Elementary column monitor.**
  With `monitors.vendor: elementary`, a column declared `unit: fraction` or
  `unit: percent` gets an `elementary.column_anomalies` under the column with
  the monitors `min` and `max`, which watch it shift inside the bound
  `dex_unit_range` already checks. A column declared `role: measure` gets one
  with the monitors its `additivity` makes meaningful: `sum`, `average` and
  `zero_count` for `additive`, `min`, `max` and `average` for `semi_additive`,
  and `average` for `non_additive`, so `sum` is never written where adding the
  column means nothing. A column both rows reach gets one test whose list is
  the union. Each is written on the model's one time column, carries the
  population's `where_expression`, is reported in `data.monitors` with the
  declaration fields it came from, and names them in `data.decisions`. A
  hand-written `column_anomalies` on the same column and time column is left
  as written, and a column flagged as personal data gets none. ([#1610](https://github.com/exmergo/dex/pull/1610))
- **A declared daily deadline now writes an Elementary `data_freshness_sla`, and
  `maintain verify` judges it.** A time column's `freshness` may state a
  `deadline` (`"07:00"`), its required IANA `timezone`, and optional `days`,
  beside or instead of a `max_lag`; a lag is never read as a deadline. With
  `monitors.vendor: elementary`, the plan writes `elementary.data_freshness_sla`
  with that `timestamp_column`, `sla_time`, `timezone` and `day_of_week`, carrying
  the population's `where_expression`, reported in `data.monitors` and named in
  `data.decisions` by its `freshness.deadline` field (withheld below Elementary
  0.23.1, which first ships it, and where a population value holds a quote on a
  connector that escapes it with a backslash, which the package's own message
  re-escaping breaks). `maintain verify` and `transform build --verify`
  raise `deadline_missed` once the deadline has passed with no value from today,
  by counts alone, with one `data.freshness` record per check. A deadline on a
  `business` basis column is written with a warning: the test needs a value from
  today, which a load of the previous day's events never holds. ([#1611](https://github.com/exmergo/dex/pull/1611))
- **`dex init` proposes the schema the Elementary package writes in production
  for the source allowlist.** Where the package is present or offered,
  `data.elementary.allowlist` says whether the committed allowlist reaches that
  schema, and where it does not, init lists the entry as a non-blocking missing
  input with the `dex config set ... --comment` that adds it. Init never writes
  it: `config set` shows the diff and writes on `--confirm`. A schema the
  connection cannot open yet (the package has not run in production) is reported
  `not_created` and not proposed, since an allowlist entry naming a schema that
  does not exist makes every command refuse. The schema is dbt's
  naming of the package's `+schema` for production, read from `<connector>.prod`
  or the profile output `dbt_prod_target` names, never from the dev namespace;
  where a project's own `generate_schema_name` or a Jinja `+schema` keeps it
  unknown, the missing input says what to commit. A missing input marked
  `blocking: false` no longer makes init an error. `dex config set` gains
  `--comment`, which writes the reason beside the value, and a list it extends
  keeps every line it had, comments included. ([#1618](https://github.com/exmergo/dex/pull/1618))
- **`dex maintain incidents` reads Elementary 0.16.4's tables.** The reader
  records the package's layouts at 0.16.4, the series most installs pin, beside
  0.26.1's, each matched exactly; a 0.16.4 project's failing test is now an
  incident rather than `elementary_release_untested`. Both releases write the
  columns the reader reads alike, so a table upgraded from one to the other reads
  as one history. 0.16.4 records `pass` for any test with zero failures, whatever
  dbt said, so in a run it wrote a pass from a test whose `warn_if` or `error_if`
  can hold at zero failures is read as unobserved, counted under
  `passes_unobserved` with a warning, never as a pass. A column the reader uses
  that a release does not have (0.16.4's `test_result_rows.row_index`) is
  reported unobserved at that release. ([#1619](https://github.com/exmergo/dex/pull/1619))
- **`dex maintain diagnose` checks every cause owner, not only a duplicate
  delivery.** Each open incident now gets an answer for each owner. All are
  judged over the failing test's lineage, at the runs that bound the break:

  - the loader retyping a source column, from the schema axis between the
    bounding snapshot and the warehouse after it;
  - the project changing a model in the commit range, from `maintain verify` on
    the changed model;
  - a package upgrade, from the versions `package-lock.yml` pins at the two
    commits;
  - an edited seed, from the seed file's git hash at the two commits;
  - the schedule building a parent model after its child, from both models'
    build times in Elementary's `dbt_run_results`.

  The build-times read is one bounded statement of ids and times, priced with
  the other checks. A profile of `dbt_run_results` withholds its compiled SQL,
  messages and adapter responses. Where the evidence is missing, a candidate is
  `not_checked` with a reason, such as `unpinned` with no lock committed or
  `no_measured_before` with no snapshot. A `no_cause` answer therefore names
  what it could not rule out.

  ([#1620](https://github.com/exmergo/dex/pull/1620))
- **Dex Telemetry has an overview page.** It covers how `dex init`, your
  declarations, `maintain incidents` and `maintain diagnose` work together to
  monitor a dbt pipeline, and the README has a matching section.

### Fixed

- **The refactor comparison now treats a `profiles.yml` edit as global.** A plan that rewrites a model and also edits `profiles.yml` is compiled through the ancestors of the model on both sides, so a profile edit that moves the dev schema or database no longer makes the two sides resolve `ref()` to different relations without saying so. A plan that only rewrites the model is compared as before. ([#1617](https://github.com/exmergo/dex/pull/1617))
- **Profiling a boolean column on Postgres or Redshift no longer fails the whole
  profile.** Neither warehouse takes `MIN` or `MAX` of a boolean, so the profile
  statement of any table holding one was refused; this stopped the first
  `dex maintain incidents` read of Elementary's tables on Postgres
  (`dbt_invocations.full_refresh`). A boolean column now gets its non-null count
  and no minimum or maximum. ([#1619](https://github.com/exmergo/dex/pull/1619))
- **`dex demo`'s batch loaded twice now holds copies of loaded rows.** The 1,000 extra `order_items` rows repeat the row already loaded with each `order_item_id`, in every column, where before they reused the key with new values. So the repair `maintain diagnose` offers, keeping one row per `order_item_id`, now loses no line item. Every other table, the rows loaded first, and every count the demo quotes (14,000 rows, 13,000 distinct ids, 1,000 rows to remove, 92.9%) are unchanged. Column pairs that held no repeat before, such as `(order_item_id, order_id)`, now repeat with the batch, since every repeated id repeats its whole row. ([#1622](https://github.com/exmergo/dex/pull/1622))


## [1.19.0] - 2026-11-26

### Added

- **A declared population filter becomes the `where_expression` of the model's Elementary monitors.**
  With `monitors.vendor: elementary`, every monitor a declaration writes now
  carries the model's `population.filters` as its `where_expression`, so the
  monitors measure the rows the model promises and a row outside them bends no
  training history. `includes` is written `<column> in (...)` and `excludes`
  `(<column> not in (...) or <column> is null)`, which keeps the NULL rows an
  `excludes` keeps, unless the column declares `null_rule: never`; several filters
  join with `and`.

  - Each part holding an `or` is parenthesised, because Elementary appends the
    expression to its own time-bucket filter with a bare `and`.
  - Values are literals typed as declared, never cast, with text escaped as the
    `dex_population_filter_literal` macro escapes it on the connector, so write
    them in the column's type. The column is quoted as the adapter quotes it
    where it must be.
  - A filter Dex cannot write withholds the model's monitors
    (`filter_column_not_output`, `filter_unwritable`) rather than writing them
    unfiltered, and a monitor Dex wrote on another population is `stale` and
    kept.

  ([#1571](https://github.com/exmergo/dex/pull/1571))
- **`dex maintain incidents` returns the incidents the run history holds for the selected models' tests.**
  It reads Elementary's tables (`dbt_invocations` and `elementary_test_results`)
  where the package is installed and uploading, and dbt's `run_results.json`, and
  folds both through the one incident lifecycle rule. Elementary is read over the
  newest 20 invocations by default (`--invocations <n>`, up to 2000): a run count,
  so the price does not depend on the schedule. Every statement goes through the
  query firewall and the source allowlist, and the whole read is priced before
  anything runs, so on a billed connector the first call answers
  `needs_confirmation` having sent no statement. `data.sources` reports each source as
  `read`, `missing` or `refused` with a reason code. A schema outside the
  committed allowlist is refused before any connection opens, with the
  `dex config set` that adds it. With no package, the next steps name the install
  `dex init` offers. `data.window` names the invocations read, `data.price` the
  estimate and what it settled at, and each incident carries its coverage and
  retention bound. `DexEngine.incidents()` returns the same result. ([#1572](https://github.com/exmergo/dex/pull/1572))
- **`explore semantic query|values` on a Cube layer now runs `--local` on ClickHouse and Trino.**
  Cube renders the SQL and Dex executes it through its own connector, under the PII gate and the cost guard, as on DuckDB, Postgres, BigQuery, Snowflake and Redshift.
  Both dialects are held to a recorded golden of what Cube Core v1.8.14 renders.
  The statement runs in a UTC session on both, so a timestamp with no zone means what Cube means whatever the machine's or the server's time zone.
  A rolling window is the exception on ClickHouse: Cube renders a join on inequalities alone, which ClickHouse 25.3 refuses.
  Databricks is still refused by name on `--local`. ([#1573](https://github.com/exmergo/dex/pull/1573))
- **`dex maintain diagnose` takes each open test incident to a cause, or says no cause was confirmed.**
  It reads the incidents as `dex maintain incidents` does and bisects each one
  over its coverage timeline: after the last observed-good run, through the first
  observed-bad one, where a run that recorded nothing widens the range and never
  narrows it. The committed `maintain snapshot` series (the versions of
  `.dex/snapshot.json` in the repository's history) bounds the break where there
  is one; on a project's first day there is none, and the answer names the window
  no recorded state of the warehouse covers. Each candidate cause is confirmed or
  ruled out by a check Dex already has, named in the answer. This release checks
  a uniqueness test failing because the loader delivered a key twice, with the
  grain axis of `dex maintain check` on each source the tested model reads. With
  no confirmed cause the answer lists what was ruled out and the unseen window,
  and never names the likeliest candidate. A confirmed cause's repair is handed
  to `transform` as a next step, never written. `DexEngine.diagnose()` returns the
  same result. ([#1574](https://github.com/exmergo/dex/pull/1574))
- **A plan tags the columns Dex marks as personal data so Elementary keeps no sample of them.**
  With `monitors.vendor: elementary` and the package installed, each column a
  written model's YAML marks as PII, at any confidence, gets Elementary's tag in
  `config.meta.tags`, the model gets it in `config.tags`, and the plan adds
  `disable_samples_on_pii_tags: true` under `vars:` in `dbt_project.yml`. The
  project's own tests, not only Dex's, then keep no sample of those columns in
  `test_result_rows`.

  - The tag is `pii`, or the first entry of the project's own `pii_tags`.
  - A plan that rewrites an existing model's SQL gets the tags without the
    switch, which `transform declare` then adds in a plan of its own, so the
    rewrite keeps its refactor comparison and downstream impact check.
  - A warning states the trade: every test on a tagged model, the project's own
    included, keeps no sample of its failing rows.
  - `data.pii_tags.rule` says what the installed release does with the tags:
    nothing before 0.19.2, the model tag only from 0.19.2 to 0.19.4, both from
    0.20.0.
  - A `false` a person wrote under a PII flag is never tagged, and a
    `disable_samples_on_pii_tags` the project sets is kept as written.
  - `transform declare` proposes a model whose marks predate the tag.

  ([#1576](https://github.com/exmergo/dex/pull/1576))
- **`dex demo` now shows an incident and its cause, offline.** Beside the warehouse
  and its config, the demo writes a small dbt project under `demo_project/dbt/`: a source
  over `orders` and `order_items`, a staging model over each, and a `unique` and a
  `not_null` test on each key. Its `target/` holds the artifacts of a seeded
  `dbt build` in which `unique_stg_order_items_order_item_id` failed, because of
  the batch the demo loads twice.

  - `dex maintain incidents` then returns that incident, open, with no build
    first.
  - `dex maintain diagnose` names the loader's duplicate delivery of
    `order_item_id` as the cause, measured on the source the model reads.
  - The printed next steps end with both commands.
  - The demo still runs no dbt, installs no package and opens no network
    connection; the artifacts are generated and pinned by a digest.
  - The project sits one level down, so `analytics/`, the directory the docs give
    your own project, stays free and `dex transform init analytics` still works
    after the demo. An existing `demo_project/` beside the target is refused
    before anything is written. Under an existing `.dex/config.yml` no project is
    written, as no config is.
  - Once the warehouse is written, a config or project write that fails or is
    interrupted part way removes the project, the config and the warehouse it
    made, and nothing it did not make: a config another `dex demo` wrote in the
    same directory meanwhile is refused, never replaced. A failure while the
    warehouse itself is loading removes it, as before; an interrupt there can
    still leave it.

  ([#1587](https://github.com/exmergo/dex/pull/1587))
- **`dex demo` now shows the incident from Elementary's tables, with when it began.**
  The demo seeds the history of seven weekly builds of its dbt project.

  - **Elementary's tables**, in `main_elementary`: `dbt_invocations` and
    `elementary_test_results`, built from the reader's recorded 0.26.1 layout, and
    the layout's two other tables, empty. One week the package's hooks were off,
    and it holds no row.
  - **The package**, declared at 0.26.1 in `packages.yml`, with that release
    recorded where the resolver reads it.

  `unique_stg_order_items_order_item_id` passes in four builds and fails in the last
  two, because of the batch the demo loads twice. So `dex maintain incidents`
  returns the incident from the `elementary` source, with the build it was first
  observed in, and the week with the hooks off read as a missed run inside its
  onset. `dex maintain diagnose` names the loader's duplicate delivery over that
  break.

  - The builds are dated back from when `dex demo` ran, so the incident stays open
    for about three weeks. The project's source files are dated a day before the
    oldest build, so they move too. Every other date in the demo is still fixed.
  - `explore map` leaves the package's tables out of the ranking, so the tour's
    counts are unchanged.
  - The demo still runs no dbt, installs no package and opens no network
    connection. To build its project, run `dex transform deps` first: the build
    reads the recorded release as an installed package and would not install it.

  ([#1588](https://github.com/exmergo/dex/pull/1588))
- **`maintain diagnose` names who reads what broke.** Each diagnosis carries
  `semantic_readers`: the semantic models on the failing test's model whose
  entities, dimensions and measures read its columns, and the metrics built on
  those measures, read from dbt's semantic layer with no warehouse query. A
  semantic model on a model built from the tested one is not followed, and each
  read says so. A member whose expression is computed is listed as `unresolved`
  rather than guessed, and so is a member reading a versioned model's column,
  since the fingerprint records a `ref()` by name and not by version. A project with no semantic layer reads `absent`, not
  an empty list. ([#1598](https://github.com/exmergo/dex/pull/1598))
- **`dex demo` writes a semantic layer that reads its failing column.** The demo's
  dbt project gains `models/semantic/`: the time spine dbt requires, an `orders`
  semantic model with the metrics `orders`, `revenue` and `average_order_value`,
  and an `order_items` semantic model whose primary entity is `order_item_id`,
  the column the seeded test fails on. `maintain diagnose` names that entity
  beside the cause, and the seeded `target/semantic_manifest.json` lets
  `explore semantic list --local` read the layer with no `dbt parse` first. ([#1600](https://github.com/exmergo/dex/pull/1600))
- **A small-domain dimension column writes an Elementary `dimension_anomalies`.**
  With `monitors.vendor: elementary`, a column declared `role: dimension` whose
  cached domain is at most 20 distinct values gets its own
  `elementary.dimension_anomalies` (`dimensions: [<column>]`) on the model's one
  time column, carrying the population's `where_expression`. Each column gets its
  own test, because the package groups a `dimensions` list by the columns'
  combination. The domain is read from the exploration cache, never measured. A
  column over the bound is `domain_too_large`. A column with no cached count is
  `not_profiled`, and a warning names the `explore profile` that would supply
  one. A column Dex flags as personal data is `pii_flagged` at any size. A
  monitor Dex wrote on a column that no longer qualifies is reported `stale` and
  kept. `transform declare` now also returns `data.monitors`. ([#1609](https://github.com/exmergo/dex/pull/1609))

### Changed

- **Dex spells each connector's dev target as `dev`, beside `prod`, keeping the previous keys as aliases.**
  Connector configuration now unifies the dev target namespace under the canonical `dev` key across all connectors, matching `prod`:

  - DuckDB: `duckdb.dev` (database name)
  - BigQuery: `bigquery.dev` (dataset or project.dataset)
  - Snowflake: `snowflake.dev` (database.schema)
  - Databricks: `databricks.dev` (catalog.schema)
  - PostgreSQL: `postgres.dev` (schema)
  - Redshift: `redshift.dev` (schema)
  - ClickHouse: `clickhouse.dev` (database)
  - Trino: `trino.dev` (catalog.schema)

  The connector-specific keys (`dev_dataset`, `dev_database`, `dev_schema`, `dev_catalog`) remain supported as backward-compatible aliases. Existing configuration files validate without warnings and produce identical runtime behavior. New projects initialized with `transform init` render `dev`, while existing files retain their written spelling.

  ([#1541](https://github.com/exmergo/dex/pull/1541))
- **The agent procedure sends an agent to `dex maintain incidents` first when a test fails or a model is wrong.**
  Step 6, **Maintain**, now opens with that routing: `dex maintain incidents` first, then `dex maintain diagnose` for an open incident's cause and `dex maintain verify` on the models whose tests they name. It also says what an empty answer means: where `data.sources` reports Elementary `missing` or `refused`, the run history was not read, which is not a clean history; the source's `reason_code` says why, and for a project without the package `data.next_steps` names the install `dex init` offers, which starts it. The `maintain` skill now triggers on "when did this test start failing" and "what changed when it broke".

  `dex procedure` returns the new text and a new `digest`, so a copy pasted into a repository's own `CLAUDE.md` or `AGENTS.md` now reads `stale` under `dex procedure --check`, which exits as an error. Refresh it with `dex procedure --block`. ([#1597](https://github.com/exmergo/dex/pull/1597))

### Fixed

- **A mart whose grain is a single time column now derives a semantic model dbt parses.** The primary entity took the column's name, the same as the time dimension, so dbt rejected the model in any project that defines a metric. The entity is now named `<stem>_<column>` with `expr: <column>`, where the stem is the model name without its layer prefix (`fct_`, `fact_`, `dim_`, `mart_` or `marts_`), so `fct_daily` with grain `output_day` gets `daily_output_day`. It is chosen before the foreign keys so one that joins by the column's old name still joins. A plan settles every mart's primary entity name in a first pass, then drafts the foreign entities that join an existing entity or a settled primary until the drafts settle, and resolves every foreign key in the plan against those drafts and the layer as it stands. A mart therefore joins the same name whatever order the plan derives them in, including marts that reference each other and a reference to a parent column that is itself a foreign key. A foreign key that cannot join what it references (the plan derives that column with no entity, or its entity is one this model already uses) is not derived, and says so, rather than offered under a name that joins nothing. A dimension of the child that already has the parent's entity name is renamed `<stem>_<name>` with `expr: <name>` so the join name stays. Each replacement name, and a foreign key's fallback name, is numbered when the model's own elements, the entities its foreign keys join by, an entity name the layer or plan already uses, or another element type anywhere in the semantic layer or in another mart of the same plan already hold it. ([#1439](https://github.com/exmergo/dex/pull/1439))
- **Stored plan IDs scope to the dbt project.** When multiple dbt projects share
  a repository and plan store, identical edits and intent generated colliding plan
  IDs, causing the second plan to overwrite the first plan's recorded project
  directory. `_plan_id` now incorporates normalized relative project paths,
  ensuring stable, portable identities across checkouts and operating systems
  while existing stored plans remain retrievable and applicable by ID. ([#1547](https://github.com/exmergo/dex/pull/1547))
- **`maintain incidents` no longer says no failure has a known start when
  Elementary dates it.** When dbt's `run_results.json` has a place in
  Elementary's order, as an invocation Elementary also recorded
  (`placed: in_window`) or one that started after Elementary's newest run
  (`placed: after_window`), the run-results note saying no failure has a known
  start is left out, since a failure Elementary saw pass before that run is
  dated. Where the run itself opened incidents with no known start (a test
  Elementary holds no result for), a note in the same place counts those
  incidents alone, so it holds beside an incident that is dated. A run read
  alone, or with no place in Elementary's order, keeps the note as before. ([#1593](https://github.com/exmergo/dex/pull/1593))


## [1.18.5] - 2026-11-23

### Added

- **Test failures fold into incidents by one rule, whatever their source.**
  `exmergo_dex_core.maintain.incidents` adds an `Incident` value type and
  `fold_incidents`, which turns the outcomes every test-result source records into
  incidents: an observed failure opens or extends one, two consecutive passes from
  the source that opened it close it (set per check), an unobserved run neither
  opens nor closes one, a check that stopped running ends `no_longer_observed`
  against a schedule derived from its history, and a source that disagrees is
  attached as evidence. A first failure no source holds a pass before is reported
  `unknown`. Incidents carry ids, statuses and times, never a value from the data.
  The command that returns them comes in a later release. ([#1556](https://github.com/exmergo/dex/pull/1556))
- **A coverage timeline that never reads an unobserved interval as good.**
  `exmergo_dex_core.maintain.timeline` lays one source's runs out in invocation
  order on a named heartbeat (`dbt_invocations`, else the orchestrator's run
  history, else the `maintain snapshot` series, and it says which and why), and
  marks every interval that recorded no outcome as unobserved with its reason: a
  gap longer than the expected schedule allows, a run with Elementary's hooks or
  test uploads off, a missed snapshot, the time before retention, or a run that
  did not check the test. Each run carries its commit, or `unknown`. Per test, the
  history gives the last verified run and each break, after the last observed
  pass up to and including the first observed failure, widened by any unobserved
  interval between them. Incidents now carry their coverage on that timeline and
  their `onset` break. ([#1561](https://github.com/exmergo/dex/pull/1561))
- **The Elementary reader holds the package's tables to a recorded layout, and refuses one it does not know.**
  Dex reads `elementary_test_results`, `dbt_invocations`, `test_result_rows` and
  `data_monitoring_metrics` as evidence, and their columns can change between
  releases without the package calling it a breaking change.
  `exmergo_dex_core.maintain.elementary_layouts` records each table's columns at
  Elementary 0.26.1, copied from the package's model files at that tag, and
  checks the warehouse's catalog before a read touches the tables:

  - A release with no recorded layout is refused with `elementary_release_untested`
    (or `elementary_release_unknown` where none can be read), before the catalog
    is asked. The reader's releases are held to the ones the Elementary fixture
    runs, so they can be fewer and never more.
  - A column the reader uses that is gone is `elementary_column_missing`, one in
    another type family is `elementary_column_retyped`, and a table the catalog
    lists nothing for is `elementary_table_missing`, each naming the table and the
    column. A catalog listing past 500 columns is refused as
    `elementary_catalog_too_large`.

  The refusal is `ElementaryLayoutError`, importable from `exmergo_dex_core`. No
  command reads the tables yet: the incident reader (#1471) and
  `dex maintain incidents` (#1472) build on this check.

  ([#1562](https://github.com/exmergo/dex/pull/1562))
- **The engine reads test outcomes from Elementary's tables as incident observations.**
  `exmergo_dex_core.maintain.elementary_incidents` reads `dbt_invocations` and
  `elementary_test_results` in the schema the package writes, and returns the
  observations and run history `fold_incidents` and `build_timeline` take. It
  selects ids, status and severity tokens, an anomaly test's column and metric,
  each run's times, commit and package version, and counts. It never selects a
  sampled row or a value a test failed on.

  - `plan_read` holds both tables to the release's recorded layout before writing
    a statement, and refuses where the layout check refuses.
  - `read_elementary` sends every statement through the query firewall, the
    source allowlist, the cost handshake and the query ledger, as `explore query`
    does. The first read on a fresh cache profiles the two tables and reports
    `first_read` with what the profiling was priced at.
  - One call reads at most 2,000 invocations and 100,000 result rows. It counts
    first and refuses past either bound (`elementary_read_too_large`) before it
    reads a row. `since` reads a later window.
  - Result rows are deduplicated on `id`, and each run gets one place in the
    order, by `run_started_at` and never by `created_at` alone. A result whose
    run has no `dbt_invocations` row is counted and not observed.
  - It refuses, each with its own code: an empty history, an invocation with no
    readable start, an invocation written twice with different starts, a run
    written by a release other than the one checked, a status it does not map,
    one result id holding two records, and an id too long to hold.

  The refusal is `ElementaryReadError`, importable from `exmergo_dex_core` with no
  extra installed. No command calls the reader yet: `dex maintain incidents`
  (#1472) builds on it.

  A profile of the package's own models no longer computes or caches a value
  domain, minimum or maximum for `test_results_description`, `test_results_query`
  or `test_params`, the text columns that can quote a value (a result message,
  compiled SQL, a test's arguments). This holds for every profile, whether
  `explore profile`, `explore map` or the one a query triggers, and a cache
  written before it drops those values when loaded. `explore query` still projects
  the three columns under the cache's PII flags.

  ([#1564](https://github.com/exmergo/dex/pull/1564))
- **A declared time column writes the Elementary monitors that watch it, behind a new `monitors.vendor` setting.**
  With `monitors.vendor: elementary` in `.dex/config.yml`, a plan that renders a
  declaration also writes `elementary.volume_anomalies` and
  `elementary.freshness_anomalies` into the model's YAML entry, each with the
  column declared `role: time` as its `timestamp_column`, in the same plan and
  diff as the declaration. Several time columns give a freshness monitor on each
  and no volume monitor; no time column gives neither. Dex chooses no training
  setting: sensitivity, `days_back` and seasonality stay the package's defaults.

  - A monitor is written only where the package is installed and the repository's
    `dbt_project.yml` enables it on the production target, read with `target.name`
    replaced by `dbt_prod_target`. Disabled, or not readable, and nothing is
    written; a warning says which.
  - A monitor the project wrote by hand is reported `hand_written` and never
    touched, and one Dex wrote that the declaration no longer gives is reported
    `stale` and never removed.
  - `data.monitors` reports the package and production reading and one row per
    monitor, and each monitor Dex wrote is a `data.decisions` entry naming the
    declaration field it came from, read back from the YAML. `transform declare`
    writes the monitors an earlier declaration owes.

  Unset (the default), nothing changes. The rest of #1444's mapping rows build on
  this setting.

  ([#1565](https://github.com/exmergo/dex/pull/1565))
- **A break's commit range is read from the repository's history, not from run order.**
  Each run on the coverage timeline now carries where its commit came from: the
  invocation's `git_sha`, else the commit the orchestrator records for the run,
  else `unknown`. Given the repository's history (`GitHistory` for a local
  checkout, `MappedHistory` for a commit graph held in memory), each break and
  each incident's `onset` also carries `commits`: the commits the first failing
  commit has that no earlier passing ancestor commit has, as `git bisect` would
  search them. A passing run whose commit descends from the failing one (a
  rollback, or a branch deployed in turn) is left out of the bound, and the range
  says the run order disagreed. Two commits on diverged branches are reported as
  `not_ordered`, and a failing commit that passed before as `same_commit`, with
  no commit in the range. A commit is a hexadecimal object name and nothing else. ([#1568](https://github.com/exmergo/dex/pull/1568))
- **The engine reads test outcomes from dbt's `run_results.json` as incident observations.**
  `exmergo_dex_core.maintain.run_results_incidents` turns the test results in the
  newest `run_results.json` a dbt `build`, `test`, `run`, `seed` or `snapshot`
  left into the observations and run history `fold_incidents` and
  `build_timeline` take, under the source name `dbt_run_results`. It needs no
  warehouse connection and no Elementary package.

  - A later run that ran no test (a `dbt run`, a `dbt seed`) is passed over, with
    a note, so it does not hide the failures of the build before it. Runs that
    never tested read `missing` (`no_test_results`), not clean.
  - One invocation is all the file holds, so every incident read from it alone
    has `first_observed: unknown`, and every interval before the run is
    unobserved.
  - `pass` is observed good; `fail`, `error` and `warn` are observed bad, a
    warning keeping severity `warn`; `skipped` is unobserved, never good.
  - Only a test the current manifest still has, enabled, is observed. A test
    carrying a claim id in `config.meta.dex.claim` is keyed by it.
  - A `compile`, `parse` or `ls` is never read. A run no dbt log beside the file
    names is refused (`unlogged_invocation`), and a file naming no invocation is
    refused (`no_invocation_id`).
  - From a result row it reads the test's id and status only, never its message,
    compiled SQL or failure count.

  `exmergo_dex_core.transform.claims.manifest_claims` reads each test's claim id
  from a compiled manifest. No command calls the adapter yet: `dex maintain
  incidents` builds on it.

  ([#1570](https://github.com/exmergo/dex/pull/1570))

### Changed

- **Dex states the Elementary releases it supports, and reports a result it cannot vouch for on any other release as unchecked.**
  The supported range is the releases the Elementary fixture runs, from the oldest
  to the newest (0.15.2 to 0.26.1 today), and the engine's list is held to the
  fixture's by a test. On a release outside it, a patch above the newest included,
  or one Dex cannot read from the installed package's `dbt_project.yml`, Dex no
  longer acts on what the package does as if the release were one it knows:

  - `transform build` lists every passing Elementary test whose compiled SQL is
    not the package's no-results query under
    `data.completion.assurance.unchecked_tests` with `elementary_release_untested`
    or `elementary_release_unknown`, so none counts toward a model's assurance,
    and a warning names the release read and the newest tested.
  - The unpriced Elementary work (#1309) is counted wherever it may run, a default
    `days_back` is `unknown`, and `data.unpriced` carries `release` and
    `release_reason_code`.
  - The #1381 sampling warning also fires above the newest tested release.
  - A mutation run still makes the copy inert the same way, and warns.

  A consumer that reads `assurance.unchecked_tests` reason codes or `data.unpriced`
  sees the two new codes and fields only on a release outside the range.

  ([#1560](https://github.com/exmergo/dex/pull/1560))

### Fixed

- **`fold_incidents` counts the passes that close an incident by run, and refuses
  input it cannot order.** Two rows for one test in one run counted as two passes,
  so an incident could close after a single passing run, and a run that both
  failed and passed counted toward the close. Each source now has one outcome per
  run, a failure over a pass, as the coverage timeline already merges a run.

  A run id that carries two `sequence` values, or a `sequence` that carries two
  run ids, across the observations, the sources' runs and the timelines is refused
  with a `FoldInputError` (`run_sequence_conflict` or `sequence_run_conflict`),
  rather than read in an order that sets one source's outcomes against another's
  wrongly. Where two sources fail in the run that opens an incident, the source
  named first in `sources` opens it; a tie that involves a source `sources` does
  not name is refused (`opener_tie_undeclared`). Before, the
  alphabetically first source opened it, which could leave an incident that no
  source could close. ([#1563](https://github.com/exmergo/dex/pull/1563))
- **Windows: manifest paths and CRLF files no longer break plan matching.**
  dbt writes a node's `original_file_path` and `patch_path` with backslashes on
  Windows, and the engine compared them with the forward-slash paths a plan
  names, so some results came out wrong on Windows:

  - `transform build --verify --for-plan` measured no downstream impact
    (`no_rewritten_model`) and did not attribute findings on new models.
  - `transform remove var` with a `retirement` contract read column coverage as
    `partial` and missed reads that a macro emits.
  - A `toggle` contract missed macro reads and reported a test's file with
    backslashes.
  - `package_entry` paths were shown with backslashes.

  Every manifest path is now read with `/`. A git `HEAD` baseline committed with
  CRLF line endings now matches its recorded hash. A `transform repair` override
  drafted from a CRLF package file is restated with LF, so its build is no
  longer reported `stale`.

  ([#1570](https://github.com/exmergo/dex/pull/1570))


## [1.18.4] - 2026-11-22

### Added

- `transform plan` renders `dex_referenced_key` under the parent column a declared
  `references` names, in the parent's YAML entry, where
  `declarations.render_tests` turns it on: a count-only uniqueness test, tagged
  `dex_every_run`, that fails with the rows repeating a non-NULL key, so a join to
  that key cannot multiply rows unnoticed. A parent whose one-column grain or
  `unique` test already covers the column renders none (`covered_by_builtin`), and
  a parent with no YAML entry, a seed, a snapshot or a package's model renders
  none (`parent_undeclared`, `parent_in_package`). `transform declare <parent>`
  proposes it where nothing else is owed. ([#1534](https://github.com/exmergo/dex/pull/1534))
- `transform plan` renders `dex_temporal_contract` for each measure a declared
  `history` names, where `declarations.render_tests` turns it on: a count-only
  model-level test, tagged `dex_scheduled`, that fails with the entities whose
  column disagrees with what the snapshot's versions and the declared policy give,
  the same count `maintain verify`'s `temporal_transition_count_mismatch`,
  `temporal_latest_transition_mismatch` or `temporal_first_attainment_mismatch`
  states. A measure `maintain verify` would leave unchecked renders none, with its
  reason: `snapshot_not_ancestor`, `lineage_unavailable`, `hard_delete_records`,
  `policy_missing`, or `snapshot_config_unread` where the snapshot's config is an
  expression. `transform declare` proposes it for a history declared before the
  switch was on. ([#1535](https://github.com/exmergo/dex/pull/1535))
- **A declaration can say how fresh a model's data should be.** The column with
  role `time` takes `freshness: {max_lag: 6h, basis: business|capture}`.
  `maintain verify` and `transform build --verify` read the column's newest value
  against the warehouse's own clock and raise `freshness_exceeded` where it trails
  by more than `max_lag`, or where the column holds no value (no rows is not
  fresh): high on a `capture` basis, medium on `business`, which a backfill can
  leave legitimately old. Each declared freshness gets a `data.freshness` record.
  With `declarations.render_tests` on it also renders `dex_freshness`, a
  count-only column test tagged `dex_every_run` that fails on the same columns on
  every connector, and the plan writes its macro as a reviewable diff. dbt's own
  `freshness` covers sources only; this one covers a model's data. A changed
  `freshness` is high-severity declaration drift in `maintain semantic`, and
  `maintain coverage` lists it as a declared fact. ([#1537](https://github.com/exmergo/dex/pull/1537))
- **A declaration can say its time column has no gap.** The column with role
  `time` takes `continuity: {grain: day, by: [region]}`, at a grain from `second`
  to `year` (`week` is the ISO week), for the whole model or per value of the `by`
  columns. With `declarations.render_tests` on it renders `dex_continuity`, a
  count-only column test tagged `dex_scheduled` that fails with the number of
  gaps: runs of empty buckets between two buckets holding rows. An edge is never a
  gap, so the answer does not depend on today's date. Buckets are read in UTC from
  each value's epoch seconds, with no date spine, the same on every connector. A
  changed `continuity` is high-severity declaration drift in `maintain semantic`,
  and `maintain coverage` lists it as a declared fact. ([#1539](https://github.com/exmergo/dex/pull/1539))
- **A plan says what each generated test costs per production run.** Generated
  tests run in production, where Dex never connects, so every one a plan leaves in
  the YAML now carries a `cost`: an estimate in the connector's unit, built from
  the relations the test reads (a view followed to the tables it reads) and their
  sizes in production's catalog, or
  `unknown` with the reason. `data.generated_tests.cost.per_run` totals the
  `dex_every_run` and `dex_scheduled` tests apart, and says when a total is
  partial. Production is named in committed config: `<connector>.prod`, the
  namespace the project's models build into there (spelled as the dev namespace
  is, never equal to it), and `dbt_prod_target`, the production dbt target. `prod`
  is not a source allowlist: explore reads exactly what it read before, and Dex
  reads only `prod`'s catalog metadata, never a row. Every guarded dbt call now
  refuses `dbt_prod_target` by name, including a name the hard production
  denylist misses. ([#1542](https://github.com/exmergo/dex/pull/1542))
- **`dex init` installs the Elementary package.** Every project init creates or
  adopts is read for the package (declared, installed, release) under
  `data.elementary`, from the repository alone. A project init creates declares
  it in `packages.yml` (pinned to 0.26.1) and configures it in `dbt_project.yml`
  (disabled on the dev target, schema `elementary`, `test_sample_row_count: 0`),
  shown in init's own diff. A project init adopts gets the same two edits as a
  stored `transform` plan to review and apply, and init changes neither file. A
  project that already declares it gets its release reported. `--no-elementary`,
  or "no" to the terminal question, leaves it out. The next steps name
  `dex transform deps` and the production commands that are yours to run. ([#1546](https://github.com/exmergo/dex/pull/1546))

### Changed

- **`explore diagram` and `explore relationships` leave the Elementary package's own tables out, as `explore map` does.** Where a project installs `elementary-data/elementary`, `explore inventory --rank` and `explore map` already left the package's metadata tables out of ranking by their signature. The diagram still drew every one a cache held a profile for (after a `map --include-elementary` or a hand-run `explore profile`), and relationship inference profiled the whole inventory, package tables included, and inferred the joins among them, at a cost on a metered connector. Both now apply the same rule, with the same recogniser: `explore diagram` reads the signature over the cache's identifiers, names only, so it stays free, and draws none of the package's tables, `--full` included, with none of them counted as an elided entity (an edge onto one is counted in `elided_edge_count`, and connects nothing, so a project table whose only join is onto one is drawn only with `--full`); the signature has to be in the cache, so a lone package table profiled by hand into a cache only `explore relationships` has written, which holds no entry for the tables it left out (a `map` keeps their inventory entries, and no later write drops them), is drawn by `--full` until `explore map` writes the rest. `explore relationships` leaves them out before anything is priced or profiled, so its estimate prices none of them and no join among them is inferred, while a profile of one the cache already holds is left as it is and the joins among them an earlier `--include-elementary` run cached are dropped from the cache, as on `map` (carried from outside a narrower `--scope`, they stay in the cache and out of `data.relationships`, and `carried_relationship_count` counts only the carried joins the list reports). Only the package's own tables are left out, so a project table sharing their schema is still drawn and profiled. Each command reports `data.excluded` in the shape `map` does, always present, and a note names the namespaces and the way back: `--include-elementary` on either command draws or profiles them with the rest (#1494). ([#1538](https://github.com/exmergo/dex/pull/1538))
- **A rendered `unique`, `not_null` or `relationships` on a column marked as
  personal data stores no failures.** The built-ins stay dbt's own tests, which
  dbt, its packages and tools such as dbt_project_evaluator read by name. On a
  column whose `config.meta` marks personal data, including the mark a plan
  stamps on a model it creates, each one a declaration, the scaffold or
  `maintain reconcile` adds also carries `config: {store_failures: false,
  store_failures_as: ephemeral}`, so a failure's values are not copied into an
  audit table, whatever the project's `store_failures` or `store_failures_as`
  setting or dbt's `--store-failures` flag. A test the column
  already lists is kept as written. ([#1546](https://github.com/exmergo/dex/pull/1546))

### Fixed

- `maintain verify`'s temporal contract check runs on ClickHouse: its statement
  read each entity's previous version with `lag()`, which ClickHouse does not
  have, and now uses `lagInFrame` over an explicit frame with a NULL default, as
  the cumulative detector already did. ([#1535](https://github.com/exmergo/dex/pull/1535))
- **A declaration renders into an entry whose lists are written indentless.** A
  `schema.yml` written by PyYAML's `safe_dump` puts a list's dashes at its key's
  own column, and `transform plan` refused to write a declaration into a model
  whose `data_tests:` list was written that way ("does not parse as YAML:
  ParserError"). The declaration now renders into the entry, a test it adds to
  an indentless list keeps the list indentless, and the rest of the file is kept
  as written. The same holds for an indentless `columns:` list and a column's
  indentless `data_tests:` list. ([#1495](https://github.com/exmergo/dex/issues/1495)) ([#1536](https://github.com/exmergo/dex/pull/1536))
- **`transform repair` no longer breaks a `dbt_project.yml` that ends in an
  indentless list.** Writing `+enabled: false` after a last key such as
  `model-paths:` followed by `- models` at the same column (the form Dex's own
  scaffold writes) inserted the new key between the key and its list. And
  `transform build --verify` no longer prints a sqlglot warning to stderr for each
  installed package statement it cannot read, such as the Snowflake grant macros
  the Elementary package ships. ([#1546](https://github.com/exmergo/dex/pull/1546))


## [1.18.3] - 2026-11-21

### Added

- **`transform plan --no-parse` stores a plan without running dbt.** The library
  form is `DexEngine.plan(..., no_parse=True)`. It is for a host that must not run
  repository-controlled code where it authors and parses the plan in a sandbox of
  its own. Unlike `semantic_plan(no_parse=True)`, which still parses a
  derivation it adds, nothing starts dbt. No parse of the post-change project runs, none of a declared mart's
  derived semantic model (reported `unvalidated`, left out of the plan and offered
  for `semantic plan`), and no
  compile. Every structural check still runs. A model with Jinja control flow is
  refused, since only dbt's compile can check it, and so is a `toggle` contract. ([#1533](https://github.com/exmergo/dex/pull/1533))

### Fixed

- **`transform test --mutate` names a unit test's overrides when it leaves the
  test out.** A mutant is compiled once with the project's own vars and macros, so
  a unit test with `overrides: vars` (or `env_vars`, or a macro other than
  `is_incremental`) can fail the baseline and still pass in `transform build`. Its
  entry in `data.baseline.excluded` now names the overridden keys as the reason
  instead of calling the test already failing, and the refusal when no test passes
  says which tests set overrides. ([#1396](https://github.com/exmergo/dex/pull/1396))


## [1.18.2] - 2026-11-21

### Added

- **`transform test --mutate` measures one version of a versioned model.** Name it
  by its label, `<model>.v<N>`, the spelling `transform declare` takes. The bare
  name measures the version an unversioned `ref()` resolves to (its
  `latest_version`), with a warning, and `data.model` names the version measured.
  Each version keeps its own mutation record, which `maintain coverage` reads as
  that version's strength, and `--downstream` routes a mutant only to the models
  that `ref()` that version. A version the model does not list is refused naming
  the versions it has, and a version's file stem naming its label.

  `maintain coverage --mutate` now refreshes each version of a versioned model by
  its label instead of listing it under `refresh.skipped` with `versioned_model`.

  The batch price splices each mutant into the CTE dbt names after the model's
  alias, which for a version is `<name>_v<N>`, so a mutant of a version or of any
  model with a custom alias is no longer priced at the unmutated baseline. An
  ephemeral parent with an alias is matched the same way. ([#1405](https://github.com/exmergo/dex/pull/1405))
- **A declared population filter renders a test, `dex_population_filter`.** With
  `declarations.render_tests` on, each `includes` or `excludes` list in a
  model's `population.filters` renders a count-only column test, tagged
  `dex_every_run`, that fails on every run where a row breaks the filter, and the
  plan writes its macro as a reviewable diff. It agrees with `maintain verify`'s
  `population_contradicted` count for count on every connector: a NULL breaks an
  `includes` list and never an `excludes` one. A filter on a column the model
  does not output renders nothing and says `column_not_output`. ([#1516](https://github.com/exmergo/dex/pull/1516))
- **A declared parent population renders a test, `dex_parent_population`, in both
  directions.** With `declarations.render_tests` on, each `population.parent`
  renders two count-only model tests, tagged `dex_scheduled`: `missing` fails
  with the number of eligible parent keys the model lacks, and `unexpected` with
  the number of the model's keys the parent lacks, and the plan writes its macro
  as a reviewable diff. Each agrees with `maintain verify`'s
  `parent_population_missing` and `parent_population_unexpected` count for count
  on every connector, with the declared `population.filters` scoping which parent
  keys are owed and a filter on a column the parent lacks skipped, as
  `maintain verify` skips it. A grain or key column the model does not output now
  renders no model-level test and says `column_not_output`. Each
  `data.generated_tests` row of a kind that renders several tests on one model
  names which one it is under `variant` (`missing` or `unexpected`, `includes` or
  `excludes`). ([#1525](https://github.com/exmergo/dex/pull/1525))
- **A column declared a fraction renders a test, `dex_unit_range`.** With
  `declarations.render_tests` on, each column declared `unit: fraction` renders a
  count-only column test, tagged `dex_every_run`, that fails on every run where a
  value sits below 0 or above 1, and the plan writes its macro as a reviewable
  diff. It agrees with `maintain verify`'s `unit_out_of_range` count for count on
  every connector: a NULL never counts, and a column that is not a number is
  checked by neither. The fraction finding now states that count as
  `out_of_range_rows`. A column declared `unit: percent` renders no test and says
  `heuristic_only`: `maintain verify`'s percent rule is a question that correct
  small percentages also raise, so it stays with `maintain verify`. ([#1527](https://github.com/exmergo/dex/pull/1527))
- **An INNER join a `references` requires renders a test, `dex_join_coverage`.**
  With `declarations.render_tests` on, a model whose key column declares a
  `references` naming the model it INNER-joins renders a count-only model test,
  tagged `dex_scheduled`, that fails with the join's driving rows that find no
  parent row. An INNER join drops those rows, so the model's output, and the
  `relationships` test on it, never shows them: the test reads the join's two
  inputs and the filters the model applies to each, as the plan reads them from
  the model's SQL, and agrees with `maintain verify`'s join contract count for
  count on every connector. A NULL key is a missing reference, counted only where
  the column is declared `null_rule: never`. A required LEFT join to the whole
  parent renders nothing
  (`covered_by_builtin`, since `relationships` already counts those rows), nor
  does a key conversion or a grouped side (`join_shape_unsupported`) or SQL whose
  joins the plan cannot read (`join_unread`). A listed test whose join the SQL no
  longer writes is reported `stale` with a warning. ([#1531](https://github.com/exmergo/dex/pull/1531))

### Fixed

- **The join-contract coverage probe resolves a model's key columns on Snowflake, Postgres and Redshift.** The probe that `transform build --verify` and `maintain verify` run quoted each join key column as the model's SQL spelled it, so on Snowflake a model written in lower case (`customer_id`) asked for a column the relation stores as `CUSTOMER_ID`, the statement was refused as an invalid identifier, and every such join came back `unchecked` with `reason_code: probe_refused`: `join_no_match`, `join_zero_overlap` and `join_orphans` never fired. Postgres and Redshift had the same defect for a model written in upper case. A key column not already spelled the way the connector folds unquoted names is now looked up in the relation's columns: a name the relation holds exactly keeps its spelling (a quoted mixed-case column), otherwise the folded name is used. A column the relation does not hold still comes back `probe_refused` with the warehouse's reason (#1366). ([#1413](https://github.com/exmergo/dex/pull/1413))
- **The plan's `--expect` hint names the key value.** `data.refactor_comparison_offer.intended_change` now says `"key": "unchanged"` instead of "that the key holds", and shows the same whole expectation shape a refused `--expect` ends with, so following the hint does not take a refusal to learn the field's value. ([#1426](https://github.com/exmergo/dex/pull/1426))
- **`transform plan` skips an edit that matches the file on disk.** A payload that resent an unchanged file counted it as a change: an unchanged seed made `transform compare` return `inputs_unsynchronized` for the model the plan did change, and an unchanged model was offered a comparison the build then reported as `comparison_not_run`. An edit whose content matches the file on disk is now left out of the plan, its diffs, `paths`, the comparison offer and the seed and snapshot check, and one warning names the skipped files ("N edits match the tree and were skipped"). A declaration whose rendered YAML is already the file is skipped the same way, and a payload whose every edit matches the tree, declarations included, stores no plan and returns `plan_id: null`, as `transform declare` does. A model file the payload's `declarations` name is kept even when it matches, so resending a model's SQL beside its declaration still brings the model into the plan and its `--for-plan` verification. ([#1431](https://github.com/exmergo/dex/pull/1431))
- **A versioned deliverable a plan names by its file stem is `asserted` when a test checked it.** With `--for-plan`, a deliverable may be the version's file stem (`dim_customers_v2`) while a test names its model by label (`dim_customers.v2`), so a version a passing test checked read `build_only`, and one a failing test checked was missing from `failed_checks`. `data.completion.assurance` now matches the stem to the version it builds, as the deliverables block already does (#1499). ([#1503](https://github.com/exmergo/dex/pull/1503))
- **A population filter stating both `includes` and `excludes` is judged on each
  list.** `maintain verify` and `transform build --verify` compared the
  `excludes` check against the `includes` values, so every included value read as
  a contradiction. Each list is now its own rule with its own finding. ([#1516](https://github.com/exmergo/dex/pull/1516))
- **A test declared on a column whose test list is a YAML alias lands on that
  column only.** A list two columns share through an anchor and its aliases was
  appended to as written, so the test reached every column using the list. The
  declared column now gets its own copy of the list first: an alias is expanded
  in place, and an anchor moves with a copy of the tests to the list's first
  alias, so every other column parses to the same tests as before.
  A column whose whole entry is shared, through a merge key (`<<: *base`) or an
  alias, is refused with the anchor named, since no copy of its list alone keeps
  the test off the other columns.
  A test list whose last item is an alias to a test in another column now takes
  the new tests itself, where they used to be written under that other column. ([#1522](https://github.com/exmergo/dex/pull/1522))
- **`maintain verify` holds a join to a declared `references` whatever the column's role, on a LEFT join too.** A `references` renders dbt's `relationships` test, which fails on any non-null value the parent lacks. `maintain verify` required the join only where the column was also declared `role: foreign_key`, so a `references` with no role, or with role `key` or `dimension`, on a LEFT join recorded its orphans as an optional relationship and withheld `join_orphans`: the build's test failed while verify called the same rows fine. A `references` now makes the join into the parent it names required on every join side, any non-null orphan contradicts it at the contract threshold (`threshold_source: contract`, `threshold: 0`, high), and NULL keys stay excluded, since a NULL is a missing reference both checks accept. A version label (`dim_teams.v2.team_id`) is matched to that version's relation, and a bare name to the version an unversioned `ref()` resolves to; before, a versioned parent was never matched. This can raise new `join_orphans` or `join_zero_overlap` findings on a project that declares `references` on LEFT-joined columns: each names the declaration it rests on under `required_by` (`<column> declares references <model>.<column>`), so it reads as the declaration's meaning, not a change in the model (#1459). ([#1528](https://github.com/exmergo/dex/pull/1528))
- **`maintain verify` judges a node's build status by the latest run that attempted it, and names that run on every build finding.** It read the `run_results.json` beside whichever `manifest.json` was newest, so a `dbt parse` after a Dex build (which rewrites the project's manifest and runs nothing) paired a fresh manifest with an older hand-run `dbt test` and reported a failure the build had since fixed, at high severity and with nothing to date it. Build status now reads every building run on disk (the project's target path and Dex's artifact directory, each with its `cold/`), ordered by dbt's `generated_at`. A compile is never read, and a node the current manifest no longer has is not reported. A run no dbt log names is still read, with a warning, since a rotated or cleaned log is no proof it came from elsewhere. Because Dex's builds share one artifact directory and each replaces the last one's results, `transform build` now also keeps one entry per node in `dex_node_runs.json` beside them (status, invocation, time and command, never a dbt message), so a node an earlier Dex build passed is not judged by an older hand run. Each `node_failed`, `node_skipped` and `node_warned` carries `data.run` (`invocation_id`, `generated_at`, `command`, `artifact`, `cold`, `source`, `invoked_by`, `logged` and `latest`), its `detail` names the run, and a failure from an earlier run than the latest says so. A skipped node's `caused_by` is read from its own run only. `data.build_status_runs` lists the runs read (#1524). ([#1529](https://github.com/exmergo/dex/pull/1529))
- **A Cube time bucket reads the same under `--api` and `--local`.** The same grouped query returned `2025-03-01T00:00:00.000` typed `time` when Cube executed it over `/v1/load`, and the warehouse's own spelling and type name when Dex ran Cube's SQL (`2025-03-01T00:00:00` typed `TIMESTAMP` on DuckDB, `2025-03-01T00:00:00+00:00` on BigQuery). Both paths now spell every bucket as a UTC ISO timestamp with an explicit offset, `2025-03-01T00:00:00+00:00`, typed `timestamp`, on every connector and at every grain, so switching `execution` or `semantic.deployment` no longer changes the cells or `types` of a grouped time bucket. A time dimension grouped without a grain is passed through as each path returns it (#1497). ([#1530](https://github.com/exmergo/dex/pull/1530))
- **`maintain verify` measures a join read through a filtering CTE on Snowflake.**
  The join contract carries a filtering CTE's `WHERE` into its coverage probe, and
  respelled the probe's key columns the way the relation stores them, but not the
  filter's columns: on Snowflake a lower-case `status` named no column of a
  relation storing `STATUS`, the probe was refused, and the join was left
  unchecked. The filter's columns are now respelled the same way. ([#1531](https://github.com/exmergo/dex/pull/1531))


## [1.18.1] - 2026-11-20

### Added

- **Join coverage measures a CTE grouped by exactly the join's key columns**
  (#1324). The common customer rollup, a parent roster left-joined to one row per
  child key, was `unchecked` as `filtered_cte`, so verify could not tell "every
  parent with a child matched" from "none did". A side read through a scope whose
  only reducing clauses are a supported `WHERE` and a `GROUP BY` over exactly the
  join's key columns (one input, no `HAVING`, window, `LIMIT` or set operation) is
  now probed over its groups, never the ungrouped relation underneath: the
  record's `effective_input` names the `grouped_by` key columns and
  `measured.group_rows` is the grouped input's own denominator. `maintain verify`
  and `transform build --verify` report the same shape, so a LEFT join's parents
  with no group stay `satisfied` (`optional_unmatched`), a required reference's
  unmatched parents are `join_orphans`, and a grouped input with no groups is
  `not_applicable` with `empty_input` rather than a zero-match join. Any other
  grouping shape (an extra grouping column, a subset of a composite key, an
  expression, a grouping inside another grouping) stays `unchecked` as
  `filtered_cte`. ([#1352](https://github.com/exmergo/dex/pull/1352))
- **Warn when the installed Elementary release ignores the sampling flag.** Elementary honors `disable_test_samples` only from package 0.20.0 onwards. When Dex renders a test with the flag into a project where Elementary's test materialization is active and the installed package release is below 0.20.0 (or indeterminate), the result carries a warning naming the installed release, explaining that the flag has no effect, and advising either to upgrade the package to 0.20.0 or later or set `test_sample_row_count: 0` for the project (#1381). ([#1381](https://github.com/exmergo/dex/pull/1381))
- **`explore semantic query` and `values` run on Databricks Metric Views.** Under `semantic.vendor: databricks`, dex renders `SELECT ... MEASURE(...) FROM <deployed view> GROUP BY ALL` from the repository's Metric View files and executes it through its own Databricks connector, priced from the base tables the request reaches and run under `STATEMENT_TIMEOUT`. Tokens are `view.field` and `view.measure`; a grain suffix buckets a field formatted `date` or `date_time`, and `--where` is a Databricks predicate over the view's fields. The PII gate screens every grouped and filtered field and every column a value-returning measure reads. Window and `partition` measures, views declaring `parameters` or a `materialization`, a measure in `--where`, two views in one query and any other connector are refused by name before anything is sent. The deployed view is found by its file's stem among the Metric Views the source allowlist holds; its definition is not yet compared with the file, and every result says so. ([#1392](https://github.com/exmergo/dex/pull/1392))
- **`transform plan` stamps PII metadata on the models it creates.** A new model
  that carries a PII-flagged input column through, unchanged, under an alias or
  through a value-preserving function, gets `config.meta.contains_pii` and
  `pii_category` on that column and `contains_pii` on the model, as a scaffolded
  model always did, with or without a declaration. `data.pii_metadata` reports
  every judged column: measuring aggregates (`measured`) and constants standing
  in for a flagged column (`redacted`) are not stamped, a hash or other
  expression is `unresolved` with a warning, a hand-written mark is kept, and a
  model that already exists is reported rather than written (#1100). ([#1395](https://github.com/exmergo/dex/pull/1395))
- **Governed Metric View queries are held to the reviewed file, and `explore semantic list --deployed` reads the deployed views on Databricks.** Under `semantic.vendor: databricks`, before a governed `query` or `values` is priced, dex reads the deployed Metric View back from Unity Catalog (`tables.get`, no warehouse) and compares everything the query relies on with the repository's file: the `source` and `filter`, each named field and measure and every member it reads, a grained field's `format`, and the joins those reach. A difference refuses the query, naming the member and the field; reserialized YAML, whitespace and identifier case are not differences. `list --deployed` lists the views deployed from the configured files, with per-view coverage (`full`, `limited` or `refused`), so a view this identity can browse but not read back is named rather than missing. A plain `list` never contacts Databricks. The coverage shape and the read-back refusals are now shared with Snowflake. ([#1399](https://github.com/exmergo/dex/pull/1399))
- **Databricks Metric Views read from Unity Catalog alone: `semantic.deployment: databricks_workspace`.** The Databricks counterpart of `snowflake_account`, read by `explore` only. `explore semantic list` lists every Metric View the source allowlist's scopes hold (`tables.list`, then `tables.get`, no SQL warehouse woken), validated as a file is, each named by its Unity Catalog name with per-view coverage (`full`, `limited`, `refused`); a name held in two allowlisted schemas is refused, naming both and `--scope`. `query` and `values` run through the same governed spine as `local`: dex renders `MEASURE()` and executes it under the cost guard and the PII gate, which still refuses before any SQL session opens. No file is needed, and nothing is held to one: every result carries `definition_source: account` and a warning that its definition was not checked against a reviewed file. A configured file describing a deployed view is named on it, and `--local` holds the deployment to it. `explore relationships|map --use-hosted-semantic-layer` fold the deployed views' joins and `rely` keys in, and the skill wrapper takes `[metric-views]` for that flag under this deployment. ([#1400](https://github.com/exmergo/dex/pull/1400))
- **`transform compare` says when an input changed after the last build.** The baseline is the model's current SQL re-run on today's inputs, so rows loaded into a source, or a parent rebuilt, after the model's last build gave a baseline no build ever wrote, and a verdict such as `unexpected` could blame the change for what the new inputs did (#1387). The verdict now carries `data.baseline_never_built` with the build time and the evidence (`rebuilt_after`, the upstream models a later run rebuilt, and on DuckDB `row_count`, the built relation's count against the baseline's), plus a `warnings` line. The verdict itself is unchanged. ([#1402](https://github.com/exmergo/dex/pull/1402))
- **Cube Cloud, and Cube executing a query with `--api`.** `semantic.deployment:
  cube_cloud` reads a Cube Cloud deployment of the repository's Cube model files:
  by default Cube Cloud executes the query over `/v1/load`, and the catalog is the
  deployment's compiled `/v1/meta`, which answers JavaScript, Jinja and `extends`
  definitions, with every result saying it was not checked against the files.
  `--local` has Cube Cloud render the SQL for Dex to execute under the cost guard,
  held to the reviewed files. On a Cube Core, `--api` now has the Core execute
  instead of being refused. Wherever Cube executes, the PII gate runs before
  anything is sent, results report `execution: vendor` with a cost-guard
  unavailable warning, and relayed warehouse errors are masked. The Cube Cloud
  token is `CUBE_API_TOKEN`, sent only to a Cube Cloud host or one named in
  `DEX_CUBE_ALLOWED_HOSTS`, and `DEX_CUBE_URL` overrides `semantic.cube.url`.
  `scripts/setup_cube_dev.sh --execute` starts an executing Cube Core, and the
  integration workflow gains `--api` cases and a narrow Cube Cloud job (#914, #915). ([#1411](https://github.com/exmergo/dex/pull/1411))
- **The query firewall holds the columns of Elementary's schema that carry source rows.** `test_result_rows.result_row` and `result_rows` on `elementary_test_results` and its alert views hold failing rows of tests, serialized, and are held at the blocking threshold whatever the cache says (a measuring aggregate over them runs). `dimension_value` carries the PII flags of the columns the reading SELECT bounds it to with `WHERE dimension = '<column>'` (or `IN (...)`), and is held without that bound, since rows a removed monitoring test wrote stay in the table. A relation in an `elementary` or `*_elementary` schema that is none of the package's models, such as a test result `tests_use_temp_tables` leaves there, is refused as a whole. `explore profile` records no minimum, maximum or value domain for any of them, and a `pii_overrides` entry does not clear them (#1310). ([#1427](https://github.com/exmergo/dex/pull/1427))
- **A billed build's estimate says when the Elementary package makes it a floor.** `transform build` prices compiled nodes, and Elementary runs work no node shows: its `on-run-start` and `on-run-end` hooks, its monitoring tests' metric queries and tables over their `days_back` window, and its test materialization's failed-row count and sample query for each test it handles. Keyed off what the package does for the target (the resolver from #1305), never off whether it is installed, the ask, the over-ceiling refusal and the finished build now carry `cost.unpriced` (`elementary_hooks`, `elementary_monitoring_tests`, `elementary_test_extras`), the record under `data.unpriced` with each anomaly test's window, and one warning per kind. `cost.unpriced` is a new envelope field, `null` wherever nothing is claimed (#1309). ([#1427](https://github.com/exmergo/dex/pull/1427))
- **`transform plan` lists the tests a plan removes.** A plan that rewrote a model's YAML as a stub deleted its `unit_tests:` block with no warning, and nothing else at plan time noticed (#1420). `data.change_scope.removed_tests` now names each unit test, data test (on a model or one of its versions, a snapshot, a seed or a source table, and on a column) and singular test the plan removes, by name and what it tests, with the path it was read from, and a `warnings` line lists them. It covers a deleted YAML block, a rewritten YAML file and a deleted test file. Editing a test, moving it to another file, or carrying it to a model the plan renames is not a removal. The plan is still stored: keep the test, or say the request asks to drop it. ([#1428](https://github.com/exmergo/dex/pull/1428))
- **`explore inventory --rank` and `explore map` leave the Elementary package's own tables out of the ranking.** In a warehouse where a project installs `elementary-data/elementary`, the package's metadata tables (`dbt_run_results`, `data_monitoring_metrics`, `elementary_test_results` and the rest), written on every run, could outrank the project's own tables on size, and `explore map` spent its profiling scans on them. They are now recognised from the warehouse by their signature (a namespace holding at least three of the package's table names, one of them a name only the package uses) and left out by default: not scored, not profiled by `map` (`--full` included), and not described in its `data.objects`. Only the package's tables are left out, so a project that builds the package into its own schema keeps its own tables ranked. `data.excluded` names them (`count`, `reason: elementary`, `by_namespace`, `objects`) and a note says so. They stay readable: an unranked `explore inventory` lists them, `explore profile` and `explore query` read them as any other table, and `--include-elementary` ranks them with the rest (#1311). ([#1441](https://github.com/exmergo/dex/pull/1441))
- **Each test a declaration renders names the claim it checks.** The `unique`, `not_null` and `relationships` tests Dex writes from a declaration now carry `config.meta.dex.claim`, an id of the declared fact the test checks. A test's name and `unique_id` change with its model, column, arguments or `name:`, so the claim id is what to key incidents and "last verified" history on. It is a hash of the model's label, the declared field, its columns and its parameters, and never of the test's name, so two facts on one column get two ids. After the first render the file holds the id: declaring again or renaming the test leaves it as written, and a plan shows no diff on it. A test exactly as Dex rendered it before this release (the sampling flag, nothing else) gets its claim on the next render; a bare test stays bare (#1448). ([#1448](https://github.com/exmergo/dex/pull/1448))
- **An opt-in switch and a cadence tag for the tests Dex generates from declarations.** A new setting, `declarations.render_tests` in `.dex/config.yml`, decides whether a declaration renders Dex's generated tests, the ones that check a declared fact dbt's `unique`, `not_null` and `relationships` cannot. It is off by default, because those tests run in the project's production runs; `true` turns on every kind, and a list turns on the kinds it names, by test name or by cadence (`[dex_every_run]` for the cheap ones first). Every generated test carries a dbt tag fixed per kind, `dex_every_run` or `dex_scheduled`, so an orchestrator runs the whole-table scans on its own schedule with `dbt build --select tag:dex_scheduled` and leaves them out of every other run with `--exclude`. A plan lists each generated test its declarations give under `data.generated_tests`, with its tag, its claim and whether it rendered. The tests follow the facts the model's YAML declares, so on a project whose models were declared before the switch was on, `transform declare` proposes them without restating a fact. Turning the switch off removes no test already written. The built-in tests are unchanged and always render. Each kind arrives with its own issue; the first is `dex_unique_combination`, for a composite grain (#1449). ([#1449](https://github.com/exmergo/dex/pull/1449))
- **A composite grain is checked on every run, by a test Dex renders.** A model that declares a `grain` of two or more columns now renders `dex_unique_combination` on its YAML entry when `declarations.render_tests` turns it on, tagged `dex_every_run`. It fails when two rows share the grain, and agrees with `maintain verify`'s `grain_broken`: dbt's failure count is the same duplicate count, and a NULL in a grain column counts as a value on both sides. The test returns that count and never a key value, so Elementary keeps no key from a failing run. The plan that first renders it writes the test's macro into the project's macro paths as a reviewable diff; `transform macro dex_unique_combination` scaffolds or diffs it on its own. Each generated test states the connectors it supports, and on any other it renders nothing and the plan says `dialect_unsupported`; this one supports every connector (#1452, #1451). ([#1505](https://github.com/exmergo/dex/pull/1505))

### Changed

- **Expectation and definition-delete refusals show the accepted shape.** A `transform compare --expect` or `--expect-file` refusal now ends with the whole expectation object (`added`, `removed`, `changed_columns`, `key`), and a refused delete in `semantic plan --definitions-file` shows `{"kind": ..., "op": "delete", "name": ...}`, so one error shows every field's accepted form. The agent procedure says `"key": "unchanged"` and shows a complete expectation. ([#1391](https://github.com/exmergo/dex/pull/1391))
- **A seed the plan creates warns at the PII threshold instead of refusing.** When
  `transform plan` creates a seed file whose column's strongest PII flag sits
  exactly at the block threshold and comes from its header name alone (a `*_note`
  column read as free text), the plan warns and names the `pii_overrides` entry
  rather than refusing. A column a profile already flagged, a rewrite of an
  existing seed, and any stronger flag still refuse (#647). ([#1395](https://github.com/exmergo/dex/pull/1395))

### Fixed

- **A passing Elementary test that checked nothing no longer makes a model `asserted`.** `transform build` counted any passing data test as a check of the model it reads, and an Elementary test can pass having read nothing: with the package's models disabled for the target, every test that checks `is_elementary_enabled()` compiles to the package's no-results query, and with them enabled, the anomaly tests, `schema_changes`, `volume_threshold`, `metric_stability` and `execution_sla` judge the run against history earlier runs stored and pass where it is missing, as on a fresh dev target. So a model whose only test was `volume_anomalies` read `asserted`. Such a pass now counts for no model, and `data.completion.assurance.unchecked_tests` lists each that reads a model the assurance covers (a deliverable, with `--for-plan`), at most five with the rest counted in `data.completion.elided`, with its `models` and a `reason_code`: `package_disabled` or `compiled_to_no_results` for a test whose compiled SQL is the no-results query (read from the build's manifest, so a project's own test wrapping one is caught too, and `collect_metrics`, which always compiles to it), and `history_unmeasured` for the history tests whenever the package is enabled (dex does not count the history, so the code says the pass is not counted, not that the test read no rows). A line in the build's warnings gives the total and points at the list. A failing one still counts as a failed check. dbt's own tests and the `*_with_context` tests are never listed; `json_schema`, `schema_changes_from_baseline` and `data_freshness_sla` read no stored history, so they are listed only where they compiled to the no-results query (#1308). ([#1308](https://github.com/exmergo/dex/pull/1308))
- **`dex transform references` discovers static `var()` calls in dbt YAML files.**
  Previously, reference discovery read `var()` invocations only within SQL files
  and macro definitions, while YAML configuration files like `dbt_project.yml` and
  model properties YAML were omitted. `ReferenceIndex` now indexes static `var()`
  calls in YAML configuration under form `var_call`, while reporting dynamic or
  unresolvable `var()` calls as indeterminate so reference completeness verdicts
  stay honest. Renaming a variable via `dex transform rename var` rewrites both the
  YAML declaration and YAML `var()` read sites, and `dex transform remove var`
  refuses plain removals that would leave surviving YAML readers behind. ([#1339](https://github.com/exmergo/dex/pull/1339))
- **A test Dex renders tells Elementary to keep no sample of its failing rows.** The `not_null`, `unique` and `relationships` tests Dex writes from a declaration, and the `not_null` and `unique` tests `maintain reconcile` adds, return key values when they fail, and where the Elementary package's test materialization runs, it copied up to `test_sample_row_count` of them into `test_result_rows`. Each of them now carries `config: {meta: {disable_test_samples: true}}`, which Elementary 0.20.0 and later honor and which does nothing without Elementary. Tests already in a project are left as written; only tests Dex adds carry the flag, so remove it in review to keep samples on a Dex test. dbt's own `store_failures` and Elementary's `tests_use_temp_tables` path are not affected (#1306). ([#1348](https://github.com/exmergo/dex/pull/1348))
- **A scaffolded test tells Elementary to keep no sample of its failing rows.** The `not_null` and `unique` column tests written by staging model scaffolds now carry `config: {meta: {disable_test_samples: true}}`, matching the unsampled test mapping emitted by declaration renders. Downstream drift reconciliation (`maintain reconcile`) recognizes the unsampled mapping and surgically modifies or removes tests when nullability changes (#1351). ([#1351](https://github.com/exmergo/dex/pull/1351))
- Fix `explore relationships` and `explore map` to attribute native semantic layer joins accurately in summary notes as declared by the layer's own relationships rather than claiming a relationships test when no test declares them. ([#1371](https://github.com/exmergo/dex/pull/1371))
- `maintain check` skips baseline sources that the current project no longer
  declares, preventing removed source declarations from reporting as `dangling_source`. ([#1383](https://github.com/exmergo/dex/pull/1383))
- `transform compare --key` now accepts comma-separated column names as well as
  repeated flags, so both forms pass the same composite key to the comparison. ([#1389](https://github.com/exmergo/dex/pull/1389))
- **A mutation run leaves the dev warehouse alone in a project that installs Elementary.** `transform test --mutate` stripped `on-run-start` and `on-run-end` from the root `dbt_project.yml` only, and dbt also runs the hooks an installed package declares, so with Elementary installed every baseline and mutant run uploaded to its dev schema. The copy a mutation run works in now strips every installed package's run hooks too, disables Elementary's models unless something outside the package refers to one, and leaves Elementary's monitoring tests (anomaly tests, `schema_changes` and the others that check the package is enabled) out of every run, a project's own test that wraps one of them included. A package an absolute `packages-install-path` puts outside the project keeps its hooks, since the copy cannot reach them, so a run where one declares a hook is refused. Each one the run would have reached is listed in `baseline.excluded` with status `not_run` and a `reason_code`, `elementary_disabled` or `elementary_history`, and a model whose only tests are these is refused, since nothing would measure it. Where Elementary's models must stay enabled, the copy has dbt run the tests under its own test materialization, since Elementary's fails every test without the hooks that were stripped; where a test materialization in the project still hands them to Elementary's, directly or through macros of its own, or dbt will not parse the copy with that setting, the run is refused. The resolver also reads hooks that return before they read `edr_cli_run` as `return_early` where that var is written as Jinja, rather than `unknown` (#1307). ([#1390](https://github.com/exmergo/dex/pull/1390))
- **Organization-name columns no longer hold a person-name PII flag.** A `*_name`
  column qualified by an organization (`team_name`, `lab_name`, `org_name`,
  `university_name` and similar) is no longer flagged as a person's name, and a
  generic name column whose values mostly end in an organization suffix
  ("Acme Inc", "Stability AI", "Bell Labs") is de-rated below the query
  firewall's threshold by a new value-shape statistic, which also stops such
  values counting as person-shaped. Every refined name flag now reports the rule
  that decided it as `refinement` (`person_shape`, `organization`, `unsettled`,
  ...), and a refusal names the verdict of a flag that still blocks (#647). ([#1395](https://github.com/exmergo/dex/pull/1395))
- **A derived semantic model names a column MetricFlow reserves instead of failing dbt's parse.** A declared mart column named for a time granularity (`year`, `month`, `day`, `week`, `quarter` and the rest, in any case) became a dimension, entity or measure of the same name, which MetricFlow refuses, so the plan warned with a raw dbt parse error. The derivation now fails before the parse, and `data.semantic_proposal.models.<model>` and the plan warning name each such column with the fix: rename the output column, or name the element `<model>_<column>` with `expr: <column>` and pass the definition to `semantic plan --definitions-file`. ([#1401](https://github.com/exmergo/dex/pull/1401))
- **An argument dex cannot parse now prints an error envelope.** A missing argument, an unknown flag or command, or a bad value used to exit 2 with nothing on stdout, so a host could not tell it from a crash. It now prints one `reason: request` error envelope whose `errors` carry the parser's message (and the bare-subcommand tip when one applies) and exits 1 like every other error envelope. The usage still goes to stderr, and `--help` and a bare `dex` are unchanged. ([#1406](https://github.com/exmergo/dex/pull/1406))
- **A conversion error's quoted value is masked when it spans a line break.** A
  warehouse or dbt message that quoted a value holding a line break left the
  value unmasked, because the mask read one line at a time and the quoted value
  was whole on none of them. The whole message is now masked before it is cut to
  its first line or capped, so warehouse refusals, failure notes and dbt build
  messages carry `<value withheld>` in its place (#1412). An unquoted value, such
  as BigQuery's `Bad int64 value: x`, is still masked only up to the line break. ([#1425](https://github.com/exmergo/dex/pull/1425))
- **Three query-firewall paths no longer let a flagged value out.** An output name used twice (`SELECT a AS x, b AS x`, or one column in two sources under `*`) kept only the last projection's flags; the name now carries both. A set operation pairs columns by position, so where either side repeats a name its taints are merged across every column rather than paired by name. And a measuring aggregate no longer hides the subquery inside it: `SUM((SELECT x FROM t LIMIT 1))` is one value of `x`, so the subquery is resolved, its relations checked and its flags kept. A relation Elementary's schema holds whole is refused wherever a statement names it, cached or not, and a profile cached before this release drops any minimum, maximum or value domain of Elementary's row-value columns when it is loaded (#1310). ([#1427](https://github.com/exmergo/dex/pull/1427))
- **`transform compare` refuses a seed or snapshot change only for the models that read it.** A plan that changed a seed returned `inputs_unsynchronized` for every model it rewrote, including ones with no path to the seed, so none of them could be compared. The check now reads the proposed model's own upstream graph: a model that does not read the project's changed seed or snapshot compares as usual and reports its real `input_scope`, and one that does is refused with a detail that names the file and says to plan it on its own, apply and build it, then plan the model edits again. ([#1436](https://github.com/exmergo/dex/pull/1436))
- **A local semantic read says when the compiled manifest is older than the YAML.** `transform apply` writes semantic YAML and leaves `semantic_manifest.json` as it was, so until `dbt parse` ran, `explore semantic list` silently returned the old layer and `explore semantic query` of a metric applied a moment ago failed as if its name were a typo. A local list, values or query now warns, naming the semantic YAML files newer than the manifest and `dbt parse`, and its refusal of an unknown metric or dimension, or a query that fails to resolve, carries the same note (#1269, #1417). ([#1437](https://github.com/exmergo/dex/pull/1437))
- **A `macro_sql` edit can carry a generic test.** A macro file holding a `{% test %}` block beside its macros, the shape a package ships a test in, was refused as loose content. dbt reads generic tests from macro paths, so the edit kind now accepts them, holding test and macro blocks each to its own balance. ([#1505](https://github.com/exmergo/dex/pull/1505))


## [1.18.0] - 2026-11-16

### Added

- **`maintain verify` judges a project format's declared foreign keys without dbt
  artifacts.** A project format other than dbt (one named under `project.format`)
  can declare foreign keys, but nothing measured them: verify suppressed the join
  contract and parent population for want of a dbt `target/`, and dbt's own
  `relationships` test result was the only judge. Each declared foreign key is now
  measured against its parent with the join contract's coverage probe, placed
  where the format's `model_relations` puts each side, and reported as one record
  per key under `data.foreign_key_coverage` (`model`, `column`, `to_model`,
  `to_column`, and a `status` of `satisfied`, `contradicted`, `not_applicable` or
  `unchecked` with a `reason_code`). Any non-NULL child value the parent lacks is a
  high `foreign_key_orphans` finding, since a foreign key states containment. A
  model the format places in no relation is `unchecked` with
  `no_declared_relation`, never found by name. On a metered connector the probe is
  priced in verify's one offer. A dbt project is unchanged: dbt still judges these
  through its own `relationships` tests. ([#1217](https://github.com/exmergo/dex/pull/1217))
- **`dex maintain coverage` inventories the tests a dbt project declares.** It
  reads a fresh `dbt parse` of a copy of the project, so it is free on every
  connector, opens no connection and needs no baseline. For each enabled model,
  source, snapshot and seed it counts its own generic, singular, unit and
  freshness tests (with each test's severity), lists the tests on downstream
  resources apart, says whether an incremental model has a unit test that takes
  its `is_incremental()` branch, and splits documented columns into asserted and
  unasserted. Every ratio in `data.summary` names its numerator, denominator and
  what the denominator counts; package and disabled resources are counted and
  named under `excluded`. It takes the `maintain verify` selector and `--full`,
  reports only (never fails on low coverage), and is reviewed for values-free
  mode. `DexEngine.coverage()` is the library spelling. ([#1328](https://github.com/exmergo/dex/pull/1328))
- `transform build --verify --for-plan` now measures what a plan did to the models below its edits (#1231). The models the plan rewrote and every unedited model below them are re-executed against the tree before the plan, which `transform apply` now records on the plan as `baseline_sources` (else the git `HEAD` blob whose hash the plan recorded). Per model, `data.verification.impact` counts rows and keys on each side (kept, removed, added, duplicated; keys compared as text, so a retyped key still matches) and, on a mart, the kept keys each column changed on; counts and names only. An unedited model whose rows or keys moved is a `downstream_population_changed` finding naming the edit upstream, attributed `introduced`, and an `unverified` reason that keeps the build from reading `validated`, unless its declaration records the population as an assumption at `request` or `contract` tier. `data.completion.impact` leads with the largest changes. On billed connectors the statements are priced with the build as `(downstream impact)`, and a model above a quarter of the command ceiling is `unchecked: cost`. `data.change_scope.downstream` names, at plan time and for free, the unedited models below each rewrite. ([#1333](https://github.com/exmergo/dex/pull/1333))
- **`dex maintain coverage` reports last-run status, recorded mutation strength
  and declared-fact coverage beside the test inventory.** Each test carries its
  status in the newest `run_results.json` a dbt build wrote (Dex's or a plain
  `dbt build`'s), `not_run` where that run did not include it, with the run's
  invocation and age. `transform test --mutate` now records each model's result
  in `.dex/`, and coverage reads it back as the model's `strength`: `fresh`,
  `stale` (naming whether the model's SQL, its tests or a downstream test it ran
  changed), `missing` or `untestable`, counted per status with score bands and
  no project score. A `declarations` section names, for each declared fact, the
  dbt tests and `maintain verify` checks that can judge it, or that nothing does.
  All of it is free and connectionless. Store backends gain an optional
  `MutationRecords` capability, held to the conformance suite as
  `MutationRecordsContract`. ([#1343](https://github.com/exmergo/dex/pull/1343))
- **`maintain coverage --mutate` refreshes stale and missing mutation scores, and coverage lists the columns singular tests read.** `--mutate` runs `transform test --mutate` for each model whose recorded score is `stale` or `missing`, in selector order (else missing first, upstream first), at most 25 per run (`--max-models` narrows), and reports what it did under `data.refresh`. On a metered connector the whole batch is priced and confirmed once, each run draws on what the budget has left, and the models it did not reach are `not_run`; it is free on DuckDB, dev target only, and refused in values-free mode. Without `--mutate` the command still opens no connection. A model with no SQL to plant a defect in is now recorded and reads `untestable` until it changes, so a refresh always moves on. Each resource's `columns.referenced_columns` lists the columns its singular tests read, with the role each is read in (`predicate`, `join`, `aggregation`, `grouping`, `projection`), counted apart as `columns_referenced_only` and never as asserted; `data.singular_tests` names every test that could not be read, with a reason code. ([#1349](https://github.com/exmergo/dex/pull/1349))
- **Governed `explore semantic query` and `values` on Snowflake Semantic Views, and `explore semantic list --deployed`.** Under `semantic.vendor: snowflake`, Dex renders `SELECT * FROM SEMANTIC_VIEW(<deployed view> DIMENSIONS ... METRICS ... [WHERE ...])` from the repository's catalog and runs it through its own Snowflake connector under the cost guard (`execution: dex`); every other connector is refused by name. Tokens are the catalog's (`sales.orders.revenue`, `sales.revenue_per_customer`), one view per query, and result columns carry them. A grain-suffixed time dimension (`sales.orders.order_date__month`) renders as `DATE_TRUNC`, `--where` is a Snowflake predicate over dimensions and facts, and a query of facts alone takes `--group-by <fact>` and no metric. Refused by name before anything is sent: facts beside metrics or dimensions, a private, window, level-of-detail or `using_relationships` member, a view declaring `variables`, a dimension the metric's table does not reach many-to-one, a grain on a categorical dimension, a bare `--grain`, and a `--where` naming a metric or one Dex cannot read. The PII gate screens grouped and filtered members and the inputs of a metric that returns one of its values, through the catalog's lineage. Before the cost handshake, Dex locates the deployed view with a warehouse-free `SHOW SEMANTIC VIEWS` over the source allowlist, reads it back with `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` (which resumes no warehouse), and refuses the query when anything it relies on differs from the repository's file, naming the member and the field; a view defined only in the repository, or in two allowlisted schemas, is refused by name. The statement is priced from the base tables the members reach, since Snowflake keeps no bytes for a semantic view. `explore semantic list --deployed` reads the deployed views instead of the files, with `source: deployed` and per-view `coverage` (`full`, `limited`, `refused`); a plain `list` never contacts Snowflake. ([#1355](https://github.com/exmergo/dex/pull/1355))
- **A live integration suite for Snowflake Semantic Views, and the CI role it deploys with.** `tests/integration/test_snowflake_semantic_views.py` deploys two corpus views over the TPC-H sample data into a scratch schema and holds Dex to them: the read-back comparing clean, `list --deployed`, five governed queries and values against SQL written by hand over the base tables, the stale-definition refusal, and the `maintain` drift loop through `reconcile` and `apply`. `scripts/setup_snowflake_ci.sh` provisions `DEX_CI_SV_DEPLOYER`, the role the suite deploys with, kept apart from the role Dex runs as, and `scripts/setup_snowflake_semantic_views.sh` grants the read role OPERATE on its warehouse so `snowflake.suspend_after_command` works. The docs now state plainly what the Snowflake Semantic View vendor does not do in this release. ([#1356](https://github.com/exmergo/dex/pull/1356))
- **`maintain coverage` lists a native semantic layer's declarations.** Under `semantic.vendor` set to Ossie, SLayer, Cube, Databricks or Snowflake, the declarations section adds the layer's own facts beside the dbt manifest's, and every record names its `source`. The keys and joins the layer declares are the ones `maintain grain` re-verifies, so they read `dex_verify` with `declared_grain_not_unique`, `declared_join_orphans` and, for a join declared `many_to_one` or `one_to_one`, `join_cardinality_exceeded`. What the layer's `dex` metadata states (roles, references, population, unit, additivity) reads `none`, since nothing checks it on that layer. A fact a dbt model and the layer both declare on the same relation, spelled alike, is listed once per source with `also_declared_by` and counted once. Still free and connectionless, and no population value or rule text is shown. ([#1358](https://github.com/exmergo/dex/pull/1358))
- **Snowflake Semantic Views read from the account alone: `semantic.deployment: snowflake_account`.** Under `semantic.vendor: snowflake`, the new deployment reads the catalog from every semantic view in the source allowlist's scopes, with no repository file needed: a warehouse-free `SHOW SEMANTIC VIEWS` per scope, then `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` per view, each read-back checked by the same validator that reads a file. It is the Snowflake counterpart of `dbt_cloud` and, like it, is read only by `explore semantic list|values|query` and by `explore relationships|map --use-hosted-semantic-layer`, which now fold in the account's keys and joins on their base tables. Dex still renders `SEMANTIC_VIEW(...)` and runs it through its own Snowflake connector (`execution: dex`), so the cost guard, the source allowlist and the PII gate apply exactly as under `local`. What changes is trust. The deployed definition is the only one, so nothing is checked against a file, and every result says so: `list` carries `source: account`, `query` and `values` carry `definition_source: account`, and each carries a warning. `coverage` names every view: `full`; `limited`, where a read-back reads a member it does not carry; or `refused`, for a read-back that was refused or failed validation, or for a name held in two allowlisted scopes, with both copies named and `--scope` suggested. The deployment is opt-in only and never a fallback when `semantic.snowflake.files` is empty. Configured files stay optional and keep serving `maintain`, `transform`, `--use-project` and `--local`, which checks the deployment against them. A deployed view that a configured file describes is named on its result (`repository_file`), takes the file's spelling, and is never silently passed over. ([#1360](https://github.com/exmergo/dex/pull/1360))

### Changed

- **A build says what the plan introduced, and an unfinished change no longer reads as validated.**
  A `transform build --verify --for-plan` now classifies each finding as
  `introduced`, `unattributed` or `existing`, judged against the last `--verify`
  build recorded before the plan was applied and against the manifest's lineage,
  and lists the introduced ones first, in `data.verification.introduced` and at the
  head of `data.completion.verification`, so a new high-severity finding is never
  cut or buried below inherited ones. Where every deliverable built but part of the
  change is still open (a rewrite applied uncompared while its baseline was ready,
  an undeclared population change, or an introduced high-severity finding),
  `data.outcome` reads `built_unverified` with each reason under
  `data.completion.unverified`; `data.evidence.outcome` keeps `validated`.
  `transform apply` now refuses a plan whose change scope records an undeclared
  population change, naming each under `data.undeclared_population_changes`, until
  an assumption records it or `--accept-population-change "<reason>"` accepts it,
  which is recorded on the plan. ([#1329](https://github.com/exmergo/dex/pull/1329))
- **The skills stay on a supported Python when your newest is 3.15.** Dex supports
  Python 3.11 to 3.14. The skill wrappers now hold both their own interpreter and
  the engine's environment to that range, so uv picks an installed 3.14 or older,
  or downloads one, instead of installing the engine on 3.15, where dependencies
  that ship no 3.15 wheels fail to build (the Databricks extra did). An explicit
  `UV_PYTHON` still wins. The README, the installation page and the package README
  state the range, and the installation page shows `uv tool install --python 3.14`
  for a standalone install on a machine whose newest Python is 3.15. ([#1335](https://github.com/exmergo/dex/pull/1335))
- **Query results now serialize list and array cells as JSON arrays instead of Python repr strings.** Cells with array types previously fell back to string coercion in `json_safe`, emitting Python repr strings like `"[1, 2]"`. Array cells now serialize as JSON arrays, with nested cell-width truncation applied to long string elements and payload-byte caps preserved. ([#1337](https://github.com/exmergo/dex/pull/1337))

### Fixed

- **Qualifying a GROUP BY key is no longer reported as a grain change.**
  Table qualifiers on GROUP BY keys are stripped during comparison so alias-only
  refactors do not trigger `group_by_changed` and keep the population classified
  as kept. Real grain changes, including case changes in quoted identifiers and
  string literals, continue to be reported. ([#1174](https://github.com/exmergo/dex/pull/1174))
- **Honor runtime error and partial success dbt statuses in standalone maintain verify.** The standalone build status sweep now reuses shared build status classification, reporting `runtime error` and `failed` as `node_failed` findings, tracing skipped descendants back to their failed ancestors, and noting unrecognized statuses like `partial success` and `no-op` as unchecked rather than omitting them. ([#1338](https://github.com/exmergo/dex/pull/1338))
- **Establish build completion and coverage for plans that only add dbt tests.** `required_nodes` now resolves singular test edits (`EditKind.TEST_SQL`) and native unit test definitions (`unit_tests:` in schema YAML) to their expected test nodes, including across configured test paths. Build completion recognizes passing and warning test runs as satisfied test deliverables without conflating test execution with model rebuilds. Skipped, disabled, failed, or missing tests are reported explicitly and prevent validated completion, while unrelated model builds report `unrelated` outcome. ([#1340](https://github.com/exmergo/dex/pull/1340))
- **SLayer authoring and retype checks resolve measure references read through joins.** Saved measures that aggregate a column across single-hop or multi-hop joins now evaluate that column's allowed aggregation rules, including primary key restrictions and type defaults for ARRAY and TEXT columns. When a joined column is retyped, maintain schema lists affected dependent measures under `breaks_measures` and advises on the required measure rewrites. Unknown or unresolvable joins remain explicitly unchecked during authoring validation. ([#1344](https://github.com/exmergo/dex/pull/1344))
- **Reconcile links covered advisories to the native semantic plan.**
  When a mechanical semantic plan is validated during reconcile, advisories that
  the plan already repairs are linked to it instead of being repeated as
  independent manual proposals. Uncovered advisories, such as removals held back
  by guards or unrepresentable repairs, remain separate manual proposals. ([#1345](https://github.com/exmergo/dex/pull/1345))
- **A nation, country, region or continent name is no longer flagged as a personal name.** The generic `*_name` PII match now treats `nation`, `country`, `region` and `continent` as non-person qualifiers, so `nation_name` can be grouped by in a governed semantic query instead of being refused as PII. A bare `name`, a `customer_name`, an ambiguous `n_name` and a `city_name` (address data) are still flagged. ([#1356](https://github.com/exmergo/dex/pull/1356))
- **Ossie snapshots record which key is the primary key and which are `unique_keys`.** A violated or lapsed `unique_keys` entry was worded as a primary-key claim, in the finding and in the `maintain reconcile` advice. The snapshot now records `key_claims` for each Ossie key, so both say the layer declares the columns unique. A key left out because a field links no column drops its claim too. Snapshots taken before this read as they did.


## [1.17.9] - 2026-11-13

### Added

- **`semantic derivation` normalizes double underscores in derived semantic model names.**
  Marts following Fivetran naming conventions (such as `intercom__threads`) derive
  valid MetricFlow semantic model names (`intercom_threads`) while preserving the
  underlying `ref('intercom__threads')` reference. ([#1214](https://github.com/exmergo/dex/pull/1214))
- **Ambiguous `ref()` inputs resolve through compiled dbt manifest.** When an input matches multiple cached relations (such as legacy and dev builds), `transform plan` and `transform declare` resolve it against the compiled manifest's relation for target when fresh and matching. ([#1242](https://github.com/exmergo/dex/pull/1242))
- **`semantic.vendor: snowflake` reads Snowflake Semantic View files as the
  semantic layer.** Name the Semantic View YAML files in
  `semantic.snowflake.files` (the form `SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML` takes
  and `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` returns) and `explore semantic list`
  (with `--metric`, `--for-dimension` and `--search`, which also matches
  synonyms) answers from them. The files are read statically with no Snowflake
  connection, and validated by dex's own port of Snowflake's specification and
  validation rules, qualified against `verify_only` on a live account. Every
  refusal names the file and the element, and a `.sql` file and a legacy Cortex
  Analyst model are refused by name.

  Every name carries its view:
  - logical tables are semantic models `view.table`;
  - dimensions, time dimensions and facts are `view.table.member`, with facts
    marked never groupable;
  - a metric that is one aggregate is a measure and a simple metric, and one
    metric over another is a ratio.

  Primary keys are entities, and every primary and unique key and every
  relationship (with its arity) reach
  `explore relationships|map|profile --use-project` at confidence 1.0.
  `maintain snapshot` fingerprints the layer so
  that a view read back from Snowflake matches its file, and `maintain grain`
  measures the keys and arities. Sample values are never surfaced. Governed `query`
  and `values` are not available yet and refuse by name. Install with
  `exmergo-dex-core[semantic-views]`.

  A deployed semantic view is never inventoried or probed: `SHOW VIEWS` does not
  list one, and the inventory skips its members in `SHOW COLUMNS`. The dev-namespace
  check still counts it as content.

  ([#1313](https://github.com/exmergo/dex/pull/1313))
- **`semantic snowflake define|update|plan` authors Snowflake Semantic View files,
  and a declared mart derives a logical table.** Whole files listed in
  `semantic.snowflake.files` are validated together with dex's port of Snowflake's
  rules and stored as a reviewable plan that `transform apply` writes byte for
  byte, keeping each file's mode. A path off the list, a `.sql` file, another
  suffix and a delete are refused by name, the first with the `dex config set`
  that adopts it. Every error anywhere in the set refuses the plan. In a file the
  plan writes, an unknown key, `access_modifier` on a dimension, and a read
  qualified with its own table that names no member also refuse it. Reading
  reports that last one as the new `unresolved_member` warning.

  Each logical table and derived metric is reported `defined`, `updated` or
  `unchanged`, compared as YAML 1.2, so reformatting is not a change. Nothing is
  deployed: dex runs no `CREATE SEMANTIC VIEW`, no YAML procedure and no grant, and
  opens no Snowflake connection.

  On `transform plan`, a declared mart becomes a logical table:
  - the grain as its primary key;
  - dimensions and time dimensions from its roles;
  - a fact per measure, and a metric per declared aggregation, held non-additive
    over time where the measure is semi-additive;
  - a relationship to each parent table keyed on its foreign key.

  The table is spliced into the file that holds its parents, or proposed as a view
  of its own. A `declarations` payload on `semantic snowflake plan` annotates an
  existing table, rewriting only the lines it changes, comments inside the table
  included. The population is the last sentence of the table's description, which
  the catalog withholds. Units, NULL rules and assumptions are reported as not
  carried.

  ([#1314](https://github.com/exmergo/dex/pull/1314))
- **`maintain` holds Snowflake Semantic Views to the warehouse, and reconciles them
  through `semantic snowflake update`.** Under `semantic.vendor: snowflake`,
  `maintain schema` reports four codes, with no Snowflake object created. Each
  names the view and the element; a column finding also names the column, and a
  dependency finding lists the elements it takes under `data.reasons`:

  - `declared_column_missing`: a dimension, time dimension, fact, metric,
    relationship column, key or `base_table.definition` reads a column its table
    lost.
  - `declared_relation_missing`: a logical table's `base_table` is gone since the
    baseline.
  - `declared_type_conflict`: `SUM`/`AVG` over text, a time dimension over a
    column that is not temporal, or a declared `data_type` in another family.
  - `declared_dependency_dropped`: whatever Dex's reader then refuses, to a
    fixpoint.

  The severities follow what Snowflake does with each conflict, probed on an
  account. It fails every query that sums text. It answers a text time dimension
  with the column's values, so that finding is advised, never cut. It ignores a
  declared `data_type`.

  `maintain reconcile` cuts the removals out of the files as a plan the reader
  validates, with the comments written directly above each removed entry, keeping
  every other byte. A gone `base_table`, a key or `definition` naming a dropped
  column, and a removal that empties the view stay advisory.

  The fingerprint records which key is the primary key and which a uniqueness
  claim (`key_claims`), and each table's primary key as its declaration, so a
  changed primary key is `declaration_changed`. A contradicted key or
  relationship arity is worded as the view's claim and carries `declared_by` and
  `claim`, since Snowflake trusts a declared key without checking it.
  `key_lost_uniqueness` names the claim too, and `join_cardinality_exceeded`
  carries `declared_by` and `claim` for every native vendor.

  ([#1315](https://github.com/exmergo/dex/pull/1315))

### Fixed

- **Metric View query sources with an aggregate or `HAVING` claim no relation.** A `source` query that aggregates its table (for example `SELECT SUM(b) AS a FROM t`), or filters with `HAVING` and no `GROUP BY`, no longer claims that table as its relation, since the view holds fewer rows than the table. A window function keeps the claim, as it keeps the row count. ([#1302](https://github.com/exmergo/dex/pull/1302))
- **`maintain reconcile` no longer refuses a repository whose only layer is a
  native semantic layer without a schema route of its own.** Its findings are
  advisory there, as they already were for vendors with one. A contradicted primary
  key's advice now names a `semantic <vendor> update` route only where dex authors
  that vendor, and says to change the key in its file otherwise. ([#1313](https://github.com/exmergo/dex/pull/1313))
- **`maintain reconcile` advice follows the semantic layer's claim, and no longer
  promises a test edit with no project to put it in.**

  - A lapsed key a semantic layer declares used to get the dbt advice ("change
    the declared grain"). It now names the layer's route to change the key.
  - A Snowflake relationship's arity is no longer advised as a cardinality to
    declare. It is inferred from the referenced table's key.
  - In a repository whose only layer is a semantic one, a lost key no longer
    warns that a `unique` test has nowhere to go.

  ([#1315](https://github.com/exmergo/dex/pull/1315))


## [1.17.8] - 2026-11-12

### Added

- Make `dex init` a complete project setup command: create a dbt-backed Dex project or local demo, adopt existing dbt, or configure exploration without dbt. Generate managed README and agent instructions, preserve existing content on reruns, verify the connection, and report readiness and recovery steps in one JSON envelope. Terminal users get guided setup and a concise Enterprise handoff. The legacy `dex transform init` scaffolder and repository-level `.dex/` layout remain available. ([#1232](https://github.com/exmergo/dex/pull/1232))
- **`semantic databricks define|update|plan` authors Databricks Metric View files,
  and a declared mart derives one.** Whole Metric View YAML files on
  `semantic.databricks.files` are validated by dex's port of the YAML 1.1 rules,
  stored as a plan and written byte-for-byte by `transform apply`, with no
  workspace connection and nothing deployed. Writing is stricter than reading: an
  unknown key (`rely` included) and `fields` beside `dimensions` refuse a file the
  plan writes, since Databricks refuses the first and drops `fields` for the second.
  Under `semantic.vendor: databricks`, `transform plan` on a declared mart derives a
  Metric View (fields, `date`/`date_time` formats, measures `<column>_<agg>` with
  currency or percentage formats, `many_to_one` joins with `rely.at_most_one_match`
  where the parent declares that key), included as a second plan where its path is
  configured and proposed otherwise; a `declarations` payload on `semantic
  databricks plan` annotates an existing view, splicing only what changes. A Metric
  View has no metadata key, so a population is carried only as the last sentence
  of the view's `comment`, never as a `filter`, and the catalog withholds it. Dex's
  own writers read and write YAML 1.2, so a join's `on:` key stays text.
  `maintain reconcile` now names `semantic databricks update` as the route. ([#1258](https://github.com/exmergo/dex/pull/1258))
- **`maintain` holds Databricks Metric Views to the warehouse, and reconciles them
  through `semantic databricks update`.** Under `semantic.vendor: databricks`,
  `maintain schema` reports `declared_column_missing` (a field, measure, `filter`,
  join condition or query `source` reading a column its table lost),
  `declared_relation_missing` (a view's or a join's `source` gone since the
  baseline), `declared_type_conflict` (a `date`/`date_time` format on a column that
  is not temporal, a numeric format on text, `SUM`/`AVG` over text) and
  `declared_dependency_dropped` (a field, measure, window or nested join that loses
  an input, `MEASURE()` included), each naming the view, the element and the
  column, with no workspace connection. `maintain reconcile` cuts the removals out
  of the view files as a `semantic databricks update` plan the reader validates,
  keeping every other byte; a gone `source`, a `filter` or query source reading a
  dropped column, a removal a `materialization` lists, and one that would empty the
  view stay advisory. A view re-saved in a spec version Dex does not read is
  `semantic_format_changed`, naming the file. A contradicted `rely` key on
  `maintain grain` is now worded as the Metric View's uniqueness claim, not the
  project's grain, and every `declared_grain_not_unique` carries `declared_by` and
  `claim`. ([#1259](https://github.com/exmergo/dex/pull/1259))
- **Ordinary plan and declare drafting carry an unchanged key from tested or declared input keys.** When an input model is not profiled in the cache, drafting now carries through an unchanged single-column or composite key declared (`meta.dex.grain`) or tested (`unique`, `unique_combination_of_columns`) on that input, without requiring a warehouse profile. The drafted grain evidence records its actual source without implying test execution. Aliases preserve key mappings, while transformations or fan-out joins that can destroy uniqueness do not inherit keys without supporting rules. When profiled warehouse data contradicts a stated key, measured evidence takes precedence and retains relevant warnings and verification obligations. ([#1261](https://github.com/exmergo/dex/pull/1261))
- **`semantic.vendor: databricks` reads Databricks Metric View files as the
  semantic layer.** Name the Metric View YAML files in `semantic.databricks.files`
  and `explore semantic list` (with `--metric`, `--for-dimension` and `--search`)
  answers from them, read statically with no workspace connection and validated by
  dex's own port of the Metric View YAML 1.1 rules. Every refusal names the file and
  the element. Each file is one view, named after its stem, and a `.sql`
  `CREATE VIEW ... WITH METRICS` file is refused by name. Fields are dimensions keyed
  `view.field`, single-aggregate measures are measures and metrics, and
  `MEASURE(a) / MEASURE(b)` is a ratio.
  `explore relationships|map|profile --use-project` carry each join and each
  `rely.at_most_one_match` key at confidence 1.0, `maintain snapshot` fingerprints
  the layer, and `maintain grain` measures those keys and each join's declared
  arity. `explore semantic list --search` also matches the `synonyms` a field or
  measure declares. Governed
  `query` and `values` are not available yet and refuse by name. Install with
  `exmergo-dex-core[metric-views]`. ([#1262](https://github.com/exmergo/dex/pull/1262))
- **The Ossie bridge proposes a Databricks Metric View from an Ossie document, and an
  Ossie document from a Metric View.**
  `semantic databricks define|update|plan --from-ossie <file>` and
  `semantic ossie define|update|plan --from-metric-view <file>` convert one file of
  the other format into the configured layer, through
  dex's port of the apache/ossie-converters `databricks` spoke. The port is held to
  the converter's fixtures in both directions, with the same notices and the stash
  JSON byte for byte, and to its example, dialect and round-trip suites. Every
  dropped or rewritten element is named in `data.bridge`, each notice marked as the
  converter's or dex's. Dex adds only what its own validators need: a field marked
  `key_only` for a join column no field exposes, which its export leaves out again;
  a key or metric naming a field reads its column, and an imported metric names
  the fields its columns are exposed by; `expression.sql` is read; and a fact
  dataset's metrics become measures. Each flag takes several files; those with
  configured outputs are stored as one plan. `--dataset-metrics` writes fact-only measures
  as dataset-scoped metrics on import (#957). `--fact` names the dataset a view is
  on, and `--into` places the file. A configured output path is validated and
  stored as a plan for `transform apply`. Any other path stores no plan and comes
  back with the `dex config set` that adopts it. Nothing is deployed. ([#1275](https://github.com/exmergo/dex/pull/1275))
- **`dex feedback`, and a report link on Dex's own failures.** `dex feedback` prints what a bug report or a feature request needs, with no project, connection or extra: the environment (versions, OS, and the connector and semantic-layer names your config writes; never a target, credential, path or value, so it can be pasted into a public issue as it stands) and links that prefill the issue forms from it. Nothing is sent. An error with `reason: internal`, an exception Dex did not anticipate, now carries `data.report`: a prefilled bug link naming the command, connector and exception class, never the error text. The issue forms add Trino, the semantic layer, how Dex is run and whether an agent filed on a person's behalf, and `SUPPORT.md` says where questions and security reports go. Reports drafted by your agent are welcome. (#1299) ([#1300](https://github.com/exmergo/dex/pull/1300))

### Fixed

- **A Metric View `date` format without `date_format`, or a `date_time` format
  without both `date_format` and `time_format`, is refused.** Databricks refuses
  both on `CREATE VIEW ... WITH METRICS`; dex read them as valid temporal fields.
  **A derived semantic definition is placed by the siblings the same plan
  creates.** `transform plan` now counts a model the plan itself writes when it
  looks for the catalog and schema a native layer's views already read, so a mart
  planned beside its staging model is no longer placed on a bare table name. ([#1258](https://github.com/exmergo/dex/pull/1258))
- **A deployed Databricks Metric View no longer breaks `maintain check` or a
  profile.** The Databricks connector inventoried a Metric View in the source scope
  as a relation, and Databricks refuses a plain `SELECT` of its measure columns
  (`METRIC_VIEW_MISSING_MEASURE_FUNCTION`), so the grain axis failed the whole
  command. Unity Catalog objects of type `METRIC_VIEW` are now left out of the
  inventory; their YAML is read from the repository under
  `semantic.vendor: databricks`. `maintain reconcile` in a repository whose only
  layer is a semantic one no longer refuses when none of its findings is a schema
  one: they are advisory. A plan's notes are no longer repeated in reconcile's
  warnings. ([#1259](https://github.com/exmergo/dex/pull/1259))
- **Moving an unchanged aggregate into a CTE is no longer an aggregate change.** In `data.change_scope`, `transform plan` compared each output column's aggregates as written, so extracting `count(*) as part_count` into a grouped CTE and reading `p.part_count` in the final select reported an undeclared `aggregate_changed` ("aggregates nothing"). The comparison now follows the column through the top-level CTEs it reads. When the rows reaching the aggregate are produced alike on both sides (the same filters, the same grouping and `HAVING` where the aggregate is computed and elsewhere, the same row `DISTINCT` columns and join conditions, each column compared as the table it reads, the same tables read as often, and no outer join, `LIMIT`, sample, window function, `QUALIFY` or derived table on the way), an aggregate that only moved is listed as `expression_changed` ("reads the same calculation through a CTE"), which needs no decision. A changed aggregate, a new cast or new NULL handling is still flagged, also when it was added inside the CTE, and any other move, or a column that cannot be traced, is compared as written. An output whose text is unchanged but that now reads a differently named CTE is compared through it too, so a calculation changed there is reported. The moved query's grouping and join changes are still reported under population. (#1253) ([#1264](https://github.com/exmergo/dex/pull/1264))
- **A semantic file that does not parse is named instead of hiding its definitions.** The semantic verbs read every project YAML file for the definitions it declares, and one that failed to parse was skipped silently: a metric living in it read as "not in the project" and a definition edit with no `path` was told to "give it a path", sending the caller looking for a missing definition or writing a duplicate when the real problem was a syntax error. The read now reports each skipped file and why, and a refusal that would claim a name is absent names the files it could not read: "`models/semantic.yml` could not be read (does not parse as YAML at line 44), so definitions in it are not visible". (#1268) ([#1277](https://github.com/exmergo/dex/pull/1277))
- **Reconcile finds the declaration of a mart that lost its key.** After `maintain check` reported `key_lost_uniqueness` on a mart such as `dim_customers`, `maintain reconcile` looked for `models/staging/stg_dim_customers.yml`, found nothing, and only advised adding a `unique` test by hand. It now resolves the model the project builds as that relation, wherever it lives, and proposes the `unique` test in the YAML that declares it. When the key already has a `unique` test, the proposal now says so: that this test fails on the duplicates (unless they are NULL keys, which dbt's `unique` ignores) when the finding is on the model's own relation and the test is a plain `unique`, and otherwise that it is already declared. A relation the project also declares as a source table keeps the staging convention. ([#1278](https://github.com/exmergo/dex/pull/1278))


## [1.17.7] - 2026-11-11

### Fixed

- **`*emphasis*` in semantic YAML no longer blocks a definition edit.**
  `semantic define|update|plan --definitions-file` refused a file whose comments or
  descriptions held Markdown emphasis such as `*active*`, saying it used YAML anchors
  or aliases, so the caller had to restate the whole file. `maintain reconcile` had
  the same false positive in a `schema.yml`, and dropped the test edit it proposes
  for a lost key. Anchors and aliases are now read from the YAML parse, so a real
  anchor, alias or `<<: *base` merge is still refused. A file that does not parse
  now gets its own refusal, naming the line. ([#1256](https://github.com/exmergo/dex/pull/1256))


## [1.17.6] - 2026-11-10

### Added

- **The toggle check names the tests and semantic definitions that break with
  the flag off.** `data.toggle` judged models only, so a `not_null` on a governed
  column failed the off build with no warning at plan time, and a dimension or
  measure over one stopped resolving with nothing said. It now reports
  `governed_column_tested_when_off` for each test the off branch still runs over
  a producer's governed column (a test disabled at the off value, such as
  `enabled: "{{ var('enable_fees') }}"`, is not reported), and
  `governed_column_in_semantic_layer` for each dimension, measure or entity over
  one, with the metrics drawing on a measure. Each names its file and line and
  contradicts the verdict like a model finding. A computed semantic `expr` the
  reference index cannot resolve is listed in `data.toggle.limits`. ([#1195](https://github.com/exmergo/dex/pull/1195))
- **`dex transform build --select` accepts several values.** Passing multiple space-separated selectors or model names is joined as dbt reads them, matching dbt CLI syntax while preserving quoted lists. ([#1227](https://github.com/exmergo/dex/pull/1227))
- **A model with no declared `population.parent` is measured against a drafted one.** `transform plan` drafts the entity each model is about (`data.declarations.<model>.drafted.population_parent`): the model, seed or snapshot whose tested, declared or profiled unique key is the model's grain, else the parent a `relationships` test, `references` or clean verified join names, else the "one row per" noun of its description, else its driving relation. It is labelled `drafted` with its evidence, never written, and a declared parent always wins. `transform build --verify` measures the built model against it on the relation dbt wrote, so an aggregate CTE joined to its parent is no longer a blind spot: `data.verification.population_delta` counts orphan keys, missing parents and rows whose child columns are all NULL or zero (a signal of parents kept with no children, not proof: children can sum to zero), and a non-trivial count is `needs_decision`, a `population_delta` finding and an entry under `data.completion.obligations.needs_decision`, settled by declaring the parent or by an assumption naming the key at `request`, `contract` or `precedent` tier. Counts and key column names only. In `data.change_scope`, re-driving a model (a new driving relation, or a declared parent removed or replaced, against the applied model or an earlier unapplied plan) is a `redriven` change that only a `request` or `contract` assumption settles, and the procedure now routes NULL or zero aggregates on a parent-driven model to the join key rather than to a new driving relation (#1228). ([#1228](https://github.com/exmergo/dex/pull/1228))
- **`dex transform repair <node>` drafts the override that repairs a failing package model.** It restates the package's SQL as a project model (package macros qualified, `var()` reads given the package's values, a relation var inlined so a project var cannot cycle, the package's materialization restated), disables the package's node in `dbt_project.yml` in place, and converts only the columns the warehouse error names, where the cached profile settles what they hold: all NULL is a cast through text, epoch seconds or milliseconds are read as such and flagged as meaning-changing, ISO text is parsed, and anything else is left `unresolved`. The draft is compiled and bound on dev reading no row before it is stored as an unapplied plan. A failed build's `completion.blockers[]` and `data.prerequisites[]` now carry a `next` line naming the repair, the refactor offer names the command instead of a key plans never emit, a `--for-plan` build of the repair carries `obligations.repair`, and the procedure treats repairing a blocker of the request's own deliverables as in scope. ([#1241](https://github.com/exmergo/dex/pull/1241))
- **SLayer list columns (`type: ARRAY` with `element_type`) work end to end.** `explore semantic list` lists a list column with `groupable: false` and its `element_type`, and lists its elements as the groupable dimension `model.column.value`, typed from `element_type`, so `--for-dimension posts.tags.value` answers. A list whose `element_type` is `UNKNOWN` (a list of lists or structs, or a semi-structured Snowflake `ARRAY`, which derivation types that way) has no `.value` dimension until its element type is declared. `explore semantic query --group-by posts.tags.value` and `values posts.tags.value` run through the full spine. A grouping by elements is sent with SLayer's `to_many_handling: associate`, so each element row counts the parents holding that element; SLayer's default repeated the metric's whole total on every element row. A note says the rows overlap. Grouping by, or reading the values of, the whole list is refused before anything renders, naming the `.value` token. `contains_any` and `contains_all` filters are now read and screened like `contains`. On Redshift, which has no native lists, a list column is refused by name. `maintain schema` reports a column that became a list as `declared_type_conflict` with `remedy_kind: reingest` and the warehouse's `element_type`, and `maintain reconcile` states it as the `type: ARRAY` declaration to make through `semantic slayer update`.

### Changed

- **The `[slayer]` extra now pins SLayer 1.8.2 (was 1.2.0).** The model format is still version 15, so existing SLayer model files read unchanged. Results can change, and the new ones are correct: a query that filters through a join now applies the joined model's own filters, which SLayer 1.2.0 silently dropped. A query that groups and names no order is now sorted by its grouped columns, distinct values included. A metric query renders the model's filters in a subquery under the query's filter, which changes the statement's shape and not its rows. Also, a declared column whose warehouse type moved to another bucket (`declared_type_conflict` from `maintain schema`) is now reported with SLayer's remedy (`remedy_kind`, `remedy`) instead of a removal, so `maintain reconcile` proposes changing the declared type as advisory rather than cutting the column and the measures on it. Because that remedy alone can leave a measure summing a TEXT column, the finding lists the measures it would break under `breaks_measures`, `semantic slayer define|update|plan` now refuses a saved measure whose aggregation SLayer does not allow on its column's type (it would validate and fail every query), and the catalog names such a measure in a file dex did not author. Installing the extra now resolves SQLAlchemy below 2.1, which SLayer 1.8 requires.

### Fixed

- maintain verify and transform build: report column_undeclared on an
  override of a package-documented model against the package's yaml entry,
  explaining that the project cannot declare the override (#1205). ([#1233](https://github.com/exmergo/dex/pull/1233))
- **`transform plan` compiles models using column-listing macros to verify their
  SELECT list against `schema.yml`.** A model using column-introspection macros
  (`dbt_utils.star`, `dbt_utils.get_filtered_columns_in_relation`,
  `adapter.get_columns_in_relation`, or `fill_staging_columns`) is now compiled
  alongside control-flow models so its expanded SELECT list is checked against
  declared column contracts. Where compilation is not possible, the plan reports
  that the SELECT list could not be checked statically. ([#1234](https://github.com/exmergo/dex/pull/1234))
- **drafting hints name derived dev namespaces for package models and post-build guidance for created inputs.** when a model reads an unprofiled package model or seed on a warehouse connector, drafting now derives the package model's dev-qualified relation with its custom schema and appends `--target dev`. when an input is created or edited by the plan itself, drafting omits an unexecutable exploration command and instead names the post-build sequence to profile it after `transform build`. ([#1236](https://github.com/exmergo/dex/pull/1236))
- **`--verify` reads layer schemas scaffolded by `transform init --layered-schemas`.**
  the verification sweep and dev-target reads derive `<layer>_<target name>`
  schemas alongside `<dev schema>_<name>`, so warehouse models built across
  staging, intermediate and mart schemas are judged instead of suppressed. ([#1238](https://github.com/exmergo/dex/pull/1238))
- **bigquery non-groupable types are skipped from distinct queries and single-object
  profile failures are noted instead of failing explore runs (#925).** nested and
  non-groupable column types like geography, json, and struct are excluded from
  distinct count and combination queries in bigquery, and explore map and explore
  relationships turn per-object profile failures into notes while reporting the
  remaining objects. ([#1239](https://github.com/exmergo/dex/pull/1239))
- transform: allow group by on attributes of declared grain when cache proves
  dependence, and name the upstream profile that would confirm it when unprofiled (#1204). ([#1240](https://github.com/exmergo/dex/pull/1240))
- **`dex maintain verify` reads a quoted list of model names.** A scope spelled
  as one quoted argument separated by spaces names the same models as the same
  names given as separate arguments or comma-separated, so a quoted list no
  longer narrows the verification to a model nobody has (#1243). ([#1243](https://github.com/exmergo/dex/pull/1243))
- **`maintain verify` skips naming-guess grain checks on spine-driven and generated models.**
  When a model declares no grain, `maintain verify` skips falling back to an id-shaped naming guess if the model is a time spine, generated in SQL, or driven off one (such as a calendar crossed with customers), aligning with `transform build --verify`. In addition, naming-guess grain findings on other models are capped at medium severity. ([#1244](https://github.com/exmergo/dex/pull/1244))
- **A flow-style `config`, `meta` or entry no longer blocks a declaration.**
  `transform plan` and `transform declare` refused to write a declaration whose
  entry, `config` or `config.meta` mapping was written in flow style
  (`config: {meta: {dex: {grain: [event_id]}}}`), quoting the style instead of
  recording the decision; in live agent runs, three of three agents stopped
  there and the assumption went unrecorded. Dex now converts just that mapping
  to block style in the same `schema.yml` edit, keeping its keys and values and
  every byte outside it, so the plan writes the declaration and the diff shows
  the restyle. A mapping that an alias references (used more than once) still
  refuses with the reason named, and an entry nested in a flow-style `models:`
  list still does, because a block entry cannot sit inside one.
- **A list of personal data is screened as personal data.** `explore profile` now reads a list column's element type for its PII type gates, so `email VARCHAR[]` or a repeated BigQuery `ARRAY<STRING>` named like an email, name or phone column is flagged as a string column of that name is. Before, it was never flagged, so once profiled it read as cleared. On a SLayer layer, `<column>.value` was screened against an internal placeholder with the name heuristic instead of the list column's profile; it is now screened as the list column, so its profiled flag, confidence and any `pii_overrides` entry apply, and a refusal names `model.column.value`. A SLayer saved measure that answers with a column's values (`min`, `max`, `first`, `last`, `median`, `percentile`, SLayer 1.8's `collect`, or a model's custom aggregation) now has the columns it aggregates screened like grouped columns, so `collect(email.value)` is refused where grouping by `email.value` is. Mart derivation under `semantic.vendor: slayer` no longer declares a list as a scalar (`VARCHAR[]` as `TEXT`, `BIGINT[]` as `INT`): it writes `type: ARRAY` with the `element_type` the warehouse names.
- **Postgres refactor comparison supports `citext` columns.** Postgres extension
  types that psycopg reports only by OID are now named in comparison schemas and
  diagnostics. `citext` is compared as case-sensitive text, while extension types
  without a safe grouping operator class remain refused with their readable name.


## [1.17.5] - 2026-11-09

### Added

- **The procedure diagnoses the value a report names, not only its rows.** A new
  "Diagnose the value the request names" step in the shared procedure (#1048,
  #1116): finding the entity is one branch rather than the verdict, so an agent
  checks the attributes, category memberships and derived measures the symptom
  points at, follows the expression the model returns under the requested column
  name through its aliases and aggregations to the filters, mappings and joins it
  reads, and checks the rows with an aggregate. A correct intermediate formula,
  a green build or a constant answer is not evidence that the delivered column
  uses it, a category outside a predicate is evidence to investigate rather than
  a mapping to assume (a resemblance of names never outranks a mapping that
  leaves the value out), and an investigation that did not settle is reported as
  unresolved. The metadata eval gains a `diagnose` task kind and a Diagnosis
  axis (localized, evidenced, qualified, unchanged), graded apart from the
  build, with two fixtures: `trial_events` (a dropped tier mapping, a declared
  exclusion, a missing subscription, an optional attribute and an unplaced
  code) and `adjusted_price` (an unused adjustment, swapped aliases, a correct
  model and an unsettled refund policy). ([#1048](https://github.com/exmergo/dex/pull/1048))
- **A build says when an incremental model's next run went untested.** A
  `--for-plan` build now carries `data.completion.obligations.incremental_replay`
  for each required incremental model the plan edited (#1130): `satisfied` when a
  unit test overriding `is_incremental` to true passed in that build,
  `contradicted` (`incremental_test_failed`) when it failed, and otherwise
  `unchecked` with `full_refresh_only` (a `--full-refresh` runs only the full
  program) or `no_incremental_test`. A plan that edits no incremental model
  carries no such key. Obligations are listed and never change `outcome`. ([#1130](https://github.com/exmergo/dex/pull/1130))
- **Compare a repair that is meant to change rows.** `transform compare` takes
  `--expect '<json>'` (or `--expect-file`) stating the change a plan should make:
  which rows may be `added` and `removed` (`"none"`, `"any"`, or a row predicate
  over the output, with one `IN (SELECT ... FROM ref('<model>') WHERE ...)` form
  for a column the model does not output), which `changed_columns` a kept key may
  change, and that the key holds (#1157). The verdict is `as_expected` or
  `unexpected`, with added, removed and changed keys split into matching and
  unexpected, the failed clauses (`unexpected_added`, `unexpected_removed`,
  `unexpected_changed_column`, `grain_not_held`) and up to five keys per failed
  class, read through the query firewall so a PII-flagged key is withheld. A
  `--for-plan` build carries `obligations.comparison`, holding each rewrite to
  its recorded verdict, so a change applied uncompared reads `not_compared`
  rather than passing unremarked. The procedure now routes an intended change to
  `--expect` instead of skipping the comparison. ([#1157](https://github.com/exmergo/dex/pull/1157))
- **Ship `cube.js` to enforce the `dex_scopes` claim on Dex's token.**
  `scripts/cube/cube.js` defines `contextToApiScopes` restricting API endpoints to
  the token's `dex_scopes` claim (`meta` and `sql`), and `scripts/setup_cube_dev.sh`
  mounts it so `/v1/load` is refused to Dex's token. ([#1175](https://github.com/exmergo/dex/pull/1175))
- **`transform references`, `rename` and `remove` know a versioned model.** A
  column of a versioned model is named `dim_teams.<column>`, which selects every
  version, or `dim_teams.v2.<column>`, which selects one. `transform references`
  follows it through each version file, the `versions:` entries and the consumers
  reaching it through `ref('dim_teams')` or `ref('dim_teams', v=N)`, and names the
  versions each occurrence belongs to. A rename or removal on the base name changes
  every version that has the column; on a label it changes that version and its
  consumers only, and a top-level column entry other versions still inherit is
  kept, with the renamed version excluding it and declaring its own. ([#1194](https://github.com/exmergo/dex/pull/1194))
- **`maintain semantic` reports declaration drift on an Ossie, SLayer or Cube
  layer.** A changed population in `ai_context.dex` or `meta.dex` was a
  low-severity `definition_changed` naming no field (on Cube, nothing), and
  `data.declaration_drift` said there was no transformation project to read
  declarations from. `maintain snapshot` now fingerprints each definition's
  declaration per field, as a dbt model's is, from the `dex` block of its
  metadata and of its members' and from its primary key as the grain, storing
  hashes only. `maintain semantic` and `maintain check` report the existing
  `declaration_changed`, `declaration_added` and `declaration_removed` with the
  existing severities, so a changed population or primary key is `high`, and
  each finding carries `data.layer: semantic` and the vendor. Reformatting a
  block or reordering its keys is not drift. A baseline pinned before this is
  `checked: false` with a reason until `maintain snapshot --project-only`
  re-baselines it. Beside a dbt project, the layer's status is under
  `data.declaration_drift.semantic_layer`, and `checked` is true only when both
  were compared. ([#1196](https://github.com/exmergo/dex/pull/1196))
- **`maintain verify` states a verdict for every declared key, not only the broken ones.**
  `data.grain_coverage` carries one record per declared grain key, from every
  source (a declaration, a `unique` test, a `unique_combination_of_columns` test,
  a primary entity): `proven`, `broken`, `not_applicable` for an empty relation,
  `unchecked` with a reason code (the reasons that reached a caller only as prose
  in `notes`), or `not_planned` for a key a higher-ranked source displaced. A key
  that held is now stated rather than read out of an absent finding, and every
  unique column on a model gets its own record. A model declaring two
  `unique_combination_of_columns` tests now has both checked; the second was
  dropped before (#1223). ([#1224](https://github.com/exmergo/dex/pull/1224))

### Changed

- **An INNER join the declaration names as its filter is no longer a failed
  check.** `--verify` judged every INNER join against the default orphan
  thresholds, so a join meant to drop rows (members with a handle) was
  `join_orphans` / `contradicted`, and `data.completion.assurance.failed_checks`
  listed the model as if a test had failed. When an `assumptions` entry's
  `column` names the join's driving key column, or a `population.filters` entry
  is on it, the `join_coverage` record is now `satisfied`, keeps its measured
  counts, and names that entry under `unmatched_accounted_for` with the finding
  the default would have raised. LEFT joins, joins the declaration requires and
  `join_no_match` are unchanged. `failed_checks` also gains `checks`, listing
  each failure with its kind (a `data_test` by name, or a contradicted record
  with its finding and join), so a join measurement is not read as a failed test. ([#1184](https://github.com/exmergo/dex/pull/1184))
- **Identifier conversion counts on a join apply the converted side's own `ON`
  conjuncts and name cross-side filters.** Where the join drops the converted
  side's rows (an inner join, or the side a `LEFT` or `RIGHT` join does not keep),
  its `ON` conjuncts that read only that side now narrow the rows counted, as its
  `WHERE` conjuncts already did, so a row the model never keeps is no longer
  counted as a failure or a merge. `own_filters` lists them. A `WHERE` or `ON`
  conjunct reading both sides, another relation, or an unqualified column is named
  in `scope_filters_not_applied` with the reason, rather than left out silently. ([#1191](https://github.com/exmergo/dex/pull/1191))

### Fixed

- **A model driven off the time spine is no longer compared to it.**
  `maintain verify` and `transform build --verify` compared each model's row
  count with its driving parent, so a comparison mart that takes anchors from
  the time spine and range-joins a fact read as "392 rows against
  metricflow_time_spine's 120". A model whose driving parent is the project's
  time spine (a `time_spine:` config, or the `metricflow_time_spine` name) or a
  model generated in SQL is now skipped, and a note, not a warning, names the
  parent and why. A model that only joins a spine keeps its check, as does every
  model driven off an ordinary relation. Two spine shapes now read as generated
  in SQL rather than as a parent dex could not follow: `dbt_utils.date_spine`,
  whose nested `WITH` was followed as a physical table, and BigQuery's
  `unnest(generate_date_array(...))`. ([#988](https://github.com/exmergo/dex/pull/988))
- **`transform remove` names a removal when the reference scan has limits.**
  When reference discovery cannot be finished, `transform remove` refuses with
  wording about a removal rather than talking about a rename the caller did not
  ask for. ([#1173](https://github.com/exmergo/dex/pull/1173))
- **`transform plan` no longer refuses a model that lists a relation's columns while
  compiling.** `adapter.get_columns_in_relation`, which `dbt_utils.star`,
  `dbt_utils.get_filtered_columns_in_relation` and Fivetran's `fill_staging_columns`
  call, was refused as an unsupported `Describe` on DuckDB and as direct database
  access on BigQuery, so a control-flow model using them could not be planned. That
  includes the project override of a package staging model that the
  prerequisite-repair procedure recommends. Dex now answers it from the scoped
  inventory's column metadata (names and types, no rows), built by the adapter's own
  dbt column class so a nested BigQuery column keeps its `STRUCT<...>` type, counts
  each listing toward `query.max_statements` and names it in `warnings`. A raw `DESCRIBE`, `SUMMARIZE`,
  `SHOW`, `PRAGMA` or `information_schema` read stays refused, and the refusal now
  names `adapter.get_columns_in_relation` rather than `explore profile`. ([#1177](https://github.com/exmergo/dex/pull/1177))
- **A declaration on a project override of a package model is refused in Dex's
  words when the package documents that model, and the override no longer owes
  one.** dbt gives a package's YAML entry for a model the project disables to the
  project's override of it, so any project entry for the same name failed dbt's
  parse as two entries for one resource, with a message cut before the file names.
  `transform plan` now refuses the declaration, or a hand-written entry, before dbt
  runs, naming the package's file and the project's, and says to declare the models
  that read the override instead. The override gets no "declares nothing" warning
  and no missing intent, and `data.declarations.<model>.package_documented` names
  the package's entry. `transform declare` skips it as `package_documented`.
  `data.prerequisites` names the package's file as `package_entry` on the
  `project_override` route. The prerequisite-repair recipe, the declaration
  guidance and the procedure now say the same thing. ([#1178](https://github.com/exmergo/dex/pull/1178))
- `transform plan` reports a failed dbt parse whole: the lines that continue the cause, such as the files named by a duplicate schema.yml entry, now reach the envelope, and a message cut at the length cap says so instead of ending silently. ([#1180](https://github.com/exmergo/dex/pull/1180))
- **`population.parent` and `references` can name an installed package's model,
  and a package parent is checked from plan to build.** A declaration naming a
  package's staging model (a Fivetran one, say) was refused because the project
  had "no model, seed or snapshot" of that name, so the population-parent checks
  were unusable exactly where marts are built on packages. The project is still
  looked up first, so a project override wins; otherwise an installed package's
  model, seed or snapshot is the parent. Its column is checked against the
  package's SQL or the compiled manifest, a column that cannot be read statically
  is a warning naming the package instead of a refusal, and a missing one is
  refused naming the package and its file. A source named as a parent is refused
  with that said. The plan-time `population_parent` check now walks the package's
  own `ref()` lineage, so a mart driven from a package's parts table under its
  conversations parent is `contradicted` rather than `unchecked`, and column-only
  macros such as `fill_staging_columns` and `dbt_utils.star` no longer hide a
  lineage. `transform declare` and drafting propose a `references` to a package
  model, and the native semantic routes resolve one. `transform build --verify`
  and `maintain verify --target dev` also read the namespaces dbt derives from the
  dev namespace (`<dev schema>_<name>`, where a package sets `+schema`), so on a
  warehouse the package parent's population is measured instead of reported
  unbuilt. No package file is ever written. ([#1181](https://github.com/exmergo/dex/pull/1181))
- **`transform plan` refuses a package its own edit declares, in Dex's words,
  before dbt runs.** Since #1060 a plan refused when the project's declared
  packages were not installed, but the check read the tree before the plan's
  edits, so a plan whose `packages_yml` edit added a package passed it and then
  failed with dbt's raw `Run "dbt deps"`. The check now reads the tree as the plan
  leaves it: a package the plan declares that is not installed is refused naming
  the package and `transform deps`, with the route (plan the `packages.yml` change
  on its own, apply it, run `transform deps`, then plan the rest), as the new
  `PlanDeclaresMissingPackagesError`; a package the plan stops declaring no longer
  refuses it. A model with Jinja control flow, whose dbt compile had no package
  check at all, gets the same refusal. A `packages_yml`-only plan needs no parse
  and is still stored, and a plan still installs nothing. ([#1182](https://github.com/exmergo/dex/pull/1182))
- **`data.row_attribution` names a changed `UNION`, `INTERSECT` or `EXCEPT` instead
  of reporting nothing.** Row attribution compares a model's scopes SELECT with
  SELECT, so a CTE or final select that is a set operation was skipped: a `WHERE`
  added to one branch of a `UNION ALL` produced no entry, and
  `data.refactor_comparison_offer` could read `static_attribution: none` for the
  model, as if the edit moved no rows. A set-operation scope that changed,
  including one that became or stopped being a set operation, now reports an
  `unattributable` entry naming the scope and saying its branches were not
  compared, in the words `data.change_scope` already uses. The offer then reads
  `unattributed` and recommends `transform compare` before apply, and the
  whole-model net is still measured. An unchanged set operation still reports
  nothing, and neither does one whose only edit re-cases an unquoted name;
  re-casing a quoted name such as `"Status"`, or a string literal, is a change. ([#1183](https://github.com/exmergo/dex/pull/1183))
- **GROUP BY comparison ignores qualifier and table alias changes when each reference resolves to an unambiguous source relation.** ([#1185](https://github.com/exmergo/dex/pull/1185))
- **Join coverage no longer measures through a CTE that drops rows with a join.**
  A join whose key is read through a CTE or subquery that narrows its rows with
  an inner, comma or CROSS join (or a RIGHT or LEFT join on the side the key is
  not kept on) was probed against the whole table underneath, so a key the CTE
  drops counted as a match and the join could be reported `satisfied`. It is now
  `unchecked` with `filtered_cte`, and the reason names the scope and the join. A
  CTE whose LEFT join keeps every row of the key's relation is still measured. ([#1186](https://github.com/exmergo/dex/pull/1186))
- **`explore query --target dev` reads a model `transform build` just wrote.**
  On a warehouse, a model whose only build is the dev one could be profiled with
  `explore profile --target dev`, but `explore query` had no `--target`. The
  aggregate that checks the build was refused as "not in the exploration cache",
  naming the `explore profile` the caller had already run. `explore query` now
  takes the same flag: for one command it reads the dev namespace and the
  namespaces dbt derives from it for the project's models, such as a package's
  `+schema`. The firewall, the PII gate, values-free mode and the cost handshake
  are unchanged, `--scope` still only narrows, nothing is written to
  `.dex/config.yml`, and a prod-looking target is refused. Without the flag, the
  refusal names the dev namespace and `--target dev`. The same flag on
  `explore profile` also reads the derived namespaces now, so a package's model can be
  profiled. If the connection cannot be opened (for example, a DuckDB file that
  another process holds locked), a refusal for an uncached relation says why,
  instead of pointing at `explore map`, which needs the same connection. ([#1187](https://github.com/exmergo/dex/pull/1187))
- **`transform test --mutate` plants defects in an incremental model's
  `is_incremental()` branch.** Every mutant builds ephemeral, so the branch never
  reached the SQL dex mutated: a model whose only comparison was its watermark
  was refused, and elsewhere the branch silently left the score. The model is now
  compiled a second time with the branch taken, its own comparisons and filters
  are planted there, and they run only against the unit tests that override
  `is_incremental` to true, which no longer run against the full build's mutants.
  `data.incremental` reports the branch with its own counts, score, baseline and
  share of the one cap. With no such test, every branch mutant survives and names
  that test as the one to write. ([#1190](https://github.com/exmergo/dex/pull/1190))
- **A retirement reads a `*` over an untouched model, a seed or a profiled
  source (#1170).** `transform remove var` resolves stars through the toggle
  check's compiled-relation catalog, now one shared implementation, instead of
  reporting them as `unreadable_select`. An unprofiled source stays `unchecked`
  and names the `dex explore profile` command that supplies its columns. The
  check compiles the judged models with their ancestors (and the proposal with
  their descendants too), and a model that does not compile is recorded as
  `compile_failed` without stopping the rest. Contributed by Bradley Joseph. ([#1192](https://github.com/exmergo/dex/pull/1192))
- **The toggle check judges what dbt compiled, not the source it could not
  parse (#1156).** A select list and its `group by` count gated with
  `{% if var(...) %}` left text the reference scan could not parse once its Jinja
  was blanked, and `data.toggle` came back `unchecked` with "could not parse the
  SQL for columns" on exactly the files the check exists for. Those limits are
  gone, since every model is already judged from its compiled SQL at both values.

  - A flag read in a project macro is attributed to the models whose compiled SQL calls it (`macro_reads`), and a `var()` with no literal name is listed under `dynamic_reads` with its model, rather than limiting the verdict.
  - A disabled model that reads the flag is named under `not_compiled`, and the verdict is incomplete for it alone.
  - dbt stops a compile at the first model that fails and then writes no compiled SQL for any model. Dex now sets that model aside (`compile_failed` on its own record) and compiles the rest again, so one broken model no longer leaves the whole project unjudged.
  - `transform plan` accepts a Jinja edit to a disabled model. It used to refuse with "dbt returned no fresh compiled SQL". The model is now compiled enabled in the throwaway copy, so its SQL is still held to the read-only checks, and a warning says it is not built.

  ([#1192](https://github.com/exmergo/dex/pull/1192))
- **A full retirement runs when the reference scan's only limits are column
  parses (#1172).** `transform remove var` with a retirement contract refused on
  any limit, including SQL the column scan could not parse, which cannot hide a
  `var()` read. It now plans the full contract there. `removed_column_still_read`
  reads those files from compiled SQL where it can, and
  `data.retirement.column_reads` names any file read neither way. That leaves the
  verdict `unchecked` and is carried to the build as an unchecked obligation.
  Unread YAML, an unreadable package and a dynamic `var()` read still refuse, and
  `transform rename` and every other `remove` kind still refuse on any limit. ([#1192](https://github.com/exmergo/dex/pull/1192))
- **`maintain verify` row-population findings now label a join to a set-operation CTE with the CTE's name.**
  When a model cross joins a CTE whose body is a set operation such as `UNION ALL`, the `row_fanout` finding detail fell back to calling it "the cross join to a subquery". dex now preserves the CTE's name in the finding detail, and labels an anonymous set operation as "a set operation" rather than a subquery. ([#1216](https://github.com/exmergo/dex/pull/1216))
- **`semantic define`, `update`, and `plan` now refuse declared but uninstalled packages before running dbt parse.**
  When dbt packages were declared but not installed, the semantic commands ran shadow dbt parse directly and failed with dbt's raw `Run "dbt deps"` message. dex now runs the same post-edit package check used by `transform plan`, refusing upfront with `reason: prerequisite` and naming `transform deps` without invoking dbt parse. ([#1218](https://github.com/exmergo/dex/pull/1218))
- **bigquery dry-run pricing warnings report missing relations on one line
  without request urls or job ids (#1209).** upfront cost preflight on a cold dev
  target previously dumped multi-line notfound exceptions into warnings.
  notfound errors from dry runs are now translated through the adapter's error
  translation to a clean single line naming the missing relation with the estimate
  marked partial. ([#1219](https://github.com/exmergo/dex/pull/1219))
- duckdb: carry catalog components on object metadata and quote each
  component rather than splitting the flat identifier, so relations with a
  dot in schema or table name resolve correctly (#1210). ([#1220](https://github.com/exmergo/dex/pull/1220))
- **The values-free conformance suite no longer reads a cache timestamp as a leaked
  value.** `find_sentinels` searched a payload for each sentinel as a plain
  substring, and four sentinels are bare five-digit runs, so a timestamp the cache
  itself wrote, such as `00:34:22.731950`, read as a leaked balance and failed
  `test_a_profile_over_a_full_cache_carries_no_value` at random, in this
  repository's CI and in a host's that runs `ValuesFreeContract` against the release
  it pins. The fractional seconds of a time of day are now masked before matching.
  The fixture's own timestamps have none, so every seeded value, a leaked fixture
  timestamp included, is still caught. ([#1226](https://github.com/exmergo/dex/pull/1226))

### Security

- **A warehouse error no longer quotes the value it failed on.** A conversion,
  parse or range failure (`Could not convert string 'x' to INT32`, `Bad int64
  value: x`) quotes the input it could not handle, which is a row's value, and that
  text reached errors, warnings, notes, verification records, the cache and the
  query log. The warehouse's words are now kept and the value is masked
  (`Could not convert string <value withheld> to INT32`) on every connector and
  surface, including dbt build messages and the hosted semantic layer. In
  values-free mode, a join probe that `explore relationships --verify` or
  `explore map --verify` could not run now names the exception type only. ([#1176](https://github.com/exmergo/dex/pull/1176))


## [1.17.4] - 2026-11-05

### Added

- **Join coverage is now measured through a filtered CTE over the rows the model actually joins.**
  A join whose side is read through a CTE or subquery that filters used to come back
  `unchecked` with `filtered_cte`, since probing the physical table underneath would count
  rows the model never joins. When every filtering hop reads one relation, its only reducing
  clause is a `WHERE`, and each conjunct is a row-by-row condition over columns and literals
  (comparisons, `IN` over a literal list, `BETWEEN`, `LIKE`, `IS`, boolean logic, `coalesce`,
  casts, `lower`/`upper`/`trim`, as in `where coalesce(_fivetran_active, true)`), the probe now
  reads that side through the same filter. Counts and denominators are the filtered
  population's, and a key that exists only in rows the filter drops is not a match. The
  record carries `effective_input`: per side, the relation, the scopes it was read through and
  the filters applied. Any other reducer (a `GROUP BY`, `DISTINCT`, `LIMIT`, `HAVING`,
  `QUALIFY`, a join beside the filter, a subquery or clock function, a filter on a computed or
  window column such as `rn = 1`) stays `filtered_cte`, now with a reason that names the scope
  and the shape at any depth. `maintain verify` and `transform build --verify` share the
  change, and the extra filters are priced in the same estimate (#1085). ([#1085](https://github.com/exmergo/dex/pull/1085))
- **A feature retirement keeps its checks when Dex cannot finish scanning the project for the flag's readers.**
  `transform remove var` with a `retirement` contract refuses while the reference scan has a limit:
  SQL it cannot parse for columns (common in Jinja-heavy macros and in packages such as
  `dbt_utils`), unread YAML or packages, or a var read that names its variable at run time
  (`var('using_' ~ name)`). Agents then fell back to a plain `transform plan`, which refuses a
  `retirement` key, so no output was checked at all. The contract now takes `"scope": "authored"`
  for that case. It is admitted only where the full scan cannot finish, its `outputs` must be
  models this project defines, a removed metric must be one this project defines, and it must
  cover every model the payload rewrites, and literal and
  YAML reads of the flag are still refused until edited. The plan, `transform compare` and
  `transform build --verify --for-plan` check the named outputs and metrics exactly as before.
  Global discovery is reported apart as `data.retirement.discovery` (`status: unchecked`,
  `reason_code: discovery_incomplete`, the project `limits`, a count per package, unread files and
  dynamic reads), and the build adds a `reference_discovery` record that stays `unchecked` in
  `data.completion.obligations`, so passing output checks never reads as a feature retired
  everywhere. Without `scope`, the refusal is unchanged and now names this route. The scope and
  the discovery summary travel in the plan document and its digest; a complete retirement's
  stored form and digest are unchanged. (#1086) ([#1086](https://github.com/exmergo/dex/pull/1086))
- **A plan now says what a repair changes beside its request, and which of those changes no assumption records.**
  A repair is meant to change some behavior and keep the rest. Two failures passed every plan-time
  check: a filter meant for the aggregates that also landed on a roster model, and a coverage fix
  that also changed what an empty window counts (`count(*)` over a left join counts one where it
  should count zero). `transform plan` now carries `data.change_scope` for each existing model it
  rewrites, read statically from both versions with no query on any connector. `population` is
  `changed`, `kept` or `unchecked`, and `changes` names each population change with the columns it
  reads, plus each output removed, added, retyped, re-aggregated or re-NULLed, in the final select
  and every CTE both versions share. A population change, a removed column and a changed type,
  aggregate or NULL treatment is `declared` where an existing assumption's `column` names a column
  it governs, and `undeclared` otherwise, with a warning: record it if the request asks for it,
  undo it if not. No new declaration field is involved. An added column and a rewritten formula are
  listed without a verdict. A `--for-plan` build carries the unsettled entries into
  `data.completion.obligations.change_scope`, and `data.decisions` now relays each assumption's
  `detail`. The shared procedure gains a short "settle the scope before the repair" step. The
  metadata eval adds `sandbox_scope` (a narrow, a broad and an ambiguous sandbox exclusion, graded
  by a new Scope axis that accepts either roster policy when it is recorded) and `visit_coverage`
  (filling missing days while keeping zero counts, NULL averages and column types). (#1115) ([#1115](https://github.com/exmergo/dex/pull/1115))
- **version promotion checks that moved consumers read only columns in the new default.**
  when a model version promotion moves an unversioned consumer to a new default
  version, the plan now inspects the consumer's select list against columns present
  in the new default. if the consumer reads columns that the new default lacks, a
  warning is returned naming the consumer path, the model, the missing column(s),
  and the old and new version. consumers pinned with `ref('x', v=N)` are not checked
  because their target does not change. consumers whose select list cannot be read
  statically are warned as unchecked. the plan is not refused (#1124). ([#1124](https://github.com/exmergo/dex/pull/1124))
- **`transform test --scaffold` now places boundary rows for day windows over whole-day expressions.**
  BigQuery has no interval `RANGE` frames, so day windows are commonly written as
  numeric `RANGE` frames over epoch-day expressions such as `unix_date(pickup_date)`
  or `date_diff(pickup_date, date '1970-01-01', day)`. The scaffold now recognizes an
  `ORDER BY` expression that is a whole-day function of one date column and treats
  the numeric bound as days, placing the same four boundary rows (anchor, last
  included day, first excluded day, and a gap in calendar dates) as an interval frame
  does. Any numeric `RANGE` over another expression keeps the `numeric_range_offset`
  warning note (#1135). ([#1145](https://github.com/exmergo/dex/pull/1145))
- **Cube relative date ranges are recorded and documented.**
  An `inDateRange` filter with a relative value (such as `"last 7 days"`) is moved
  into the time dimension's `dateRange` when that dimension is grouped, and is
  resolved to timestamps by Cube at render time using the Cube server's clock.
  The resolved timestamps come back as bound parameters so Dex binds and prices
  exactly what runs. A recorded case in `tests/cube_vendor/cube_cases.py` now
  exercises this path, and `references/cube-compatibility.md` documents that a
  server in another time zone or with a skewed clock resolves it differently (#972). ([#1147](https://github.com/exmergo/dex/pull/1147))
- **`explore --use-project` carries declared temporal history contracts.**
  when a dbt model declares a `history` contract block under `config.meta.dex`,
  `explore profile --use-project` and `explore map --use-project` now report it as
  `history` on the model's `declaration`. under `--values-free` or when profiling
  flags the status column as personal data, `status.target` is withheld as null
  and recorded in `withheld_fields`. ([#1149](https://github.com/exmergo/dex/pull/1149))
- **A feature flag that stays live is checked in every model, on both values.**
  "Hide these columns when the flag is false" was easy to finish half-way: gate
  the models that feed one mart, and a ledger nothing in the marts reads, a model
  that inherits the column through `select *`, or a model whose table is empty
  still outputs it with the flag off. A green build and a row comparison cannot
  see either. `transform plan` now takes a `toggle` contract beside the edits:
  `variable`, `on_value`, `off_value` (both required, never read off a default),
  the governed `columns` and any `exempt_models`. `data.toggle` compiles every
  model of the project in a throwaway copy at each value, and the tree before the
  plan at the on value, probing no table's rows. It names each model that still outputs
  or reads a governed column with the flag off, loses one with it on, or loses or
  varies a column the toggle does not govern, with a `verdict`, `completeness`,
  `contract.producers` and the package readers it leaves out of scope.
  `transform compare` compiles both sides at the on value (`data.proposed_vars`),
  and `transform build --verify --for-plan` judges each built relation's columns
  from metadata at the value the build used. Findings are
  `toggle_column_present_when_off` and `toggle_column_missing_when_on`, and the
  other value is reported `unchecked` (`branch_not_built`). An off build no longer
  reports a governed column that `schema.yml` documents as `column_missing`. The
  contract travels in the plan document and its digest. Every other command
  refuses a `toggle` key rather than dropping it. New recipe:
  `skills/transform/references/feature-toggles.md`. (#1113)
- **`transform test --scaffold` tests an incremental model's next run, not only its full build.**
  A full build and every `--full-refresh` run only an incremental model's full
  program, so a repair checked that way could leave the `is_incremental()` branch
  skipping rows on the watermark. On a model whose only jinja control flow is
  `{% if is_incremental() %}` (with an optional `{% else %}`), the scaffold now plans
  two dbt unit tests: `test_<model>` with dbt's `is_incremental: false` override
  (which dbt requires on every unit test of an incremental model, so the scaffold
  previously could not be built there), and `test_<model>_incremental` with
  `is_incremental: true` and a `this` fixture written as typed SQL, so it runs
  before the model was ever built. Where the branch compares one column with a
  subquery over `{{ this }}`, a new `data.incremental.watermark` names the column,
  the comparison, the input and the `this` column, and the fixture puts rows
  before, on and after that watermark plus a NULL. A `this` column no input passes
  through is typed from the cached profile of the model's relation, or the scaffold
  refuses and names the profile to run. A failing unit test's build error now
  reads `actual differs from expected` instead of an empty `dbt build failed: `,
  and a node's message no longer carries dbt's color codes. The shared procedure
  says a full refresh does not show the next incremental run is right. New recipe:
  `skills/transform/references/incremental-repairs.md`.

### Fixed

- **Identifier-conversion counts now cover the rows the model keeps.**
  In `transform plan`'s `data.identifier_conversions`, a join conversion's `matched_entities`
  now counts only partner keys that pass the partner side's own `WHERE` and `ON` conjuncts,
  listed in `partner_filters`; it no longer overstates matches on a filtered inner join. A
  row-by-row `WHERE` in a later CTE on the chain that reads the conversion's scope is now
  carried back onto the rows counted (`later_filters_applied`), so identifiers the model
  removes anyway are no longer counted as failures. Anything else a later scope does to those
  rows is named in `later_filters_not_applied` with its reason: a filtering join, `HAVING`,
  `QUALIFY`, `LIMIT`, a filter on the conversion's own output or on the join's other side, or a
  scope that is read twice. A bare join key beside another `ON` conjunct is no longer
  misreported as an unsupported rewrite (#1073). ([#1073](https://github.com/exmergo/dex/pull/1073))
- **An empty plan id is refused, and a missing one names the plan Dex picked.**
  `transform apply ""` read the empty id as no id and applied the latest unapplied
  plan, so `apply "$(dex transform plan ...)"` after a failed plan applied an
  earlier plan and said nothing about it. An explicitly empty or blank plan id is
  now refused with `reason: request` on `transform apply`, `export`, `ground`,
  `classify` and `compare`, before the plan store is read, and so are an empty
  `transform apply --plan-file` (which fell through to applying the latest stored
  plan) and an empty `transform build --for-plan` or `--for-plan-file` (which
  built with no plan coverage). With no id, `apply` still applies the latest
  unapplied plan and the other four still select it without applying anything,
  and each now names it in a new `data.resolved_plan`
  (`{plan_id, intent, created_at, resolved_from: "latest_unapplied"}`), placed
  beside `data.plan_id`, and in one `warnings` line, on the `needs_confirmation`
  apply and on a refusal raised after the pick (where an in-process host reads it
  as the exception's `resolved_plan`). An explicit id adds neither. ([#1103](https://github.com/exmergo/dex/pull/1103))
- **`transform init --connector bigquery --project <id>` now honors the explicit
  project.** Init rendered its dev profile from configuration and credential
  discovery only, so a fresh repository with no `bigquery.project` and no gcloud
  default refused with "no GCP project to wire the dev target to" even though the
  command named one. The explicit project now wins over a configured or discovered
  one, and the generated profile and the saved `.dex/config.yml` both record it,
  so the initialized project needs no prior config edit. Without the flag, the
  existing configured and discovered resolution, and its actionable refusal when
  nothing resolves, are unchanged. A malformed `--project` (blank,
  whitespace-only, or not a BigQuery project id) is refused rather than written to
  the profile and the config; hyphenated ids and the legacy
  `example.com:my-project` form are accepted. ([#1107](https://github.com/exmergo/dex/pull/1107))
- **`parent_population` now reports `parent_not_built` when a parent is missing.**
  before, a declared parent omitted from a build reported `not_measured` with
  `no single relation in the warehouse matched the parent`, confusing an unbuilt
  parent with ambiguous matching. when no warehouse relation matches, the record
  now reports `parent_not_built`. if a build selection is present, the message
  names the selection, suggests adding the parent to `--select`, and notes that
  a parent that is not an ancestor is never built by `+<model>`. multiple matches
  continue to report `not_measured`. ([#1109](https://github.com/exmergo/dex/pull/1109))
- **`transform test --mutate` now plants the boundary defects of a calendar window.**
  A frame bound written as an interval (`RANGE BETWEEN INTERVAL '6 day' PRECEDING`)
  had no mutation site, so a window's boundary could never show up as untested.
  Such a bound now gets two mutants, one unit wider and one unit narrower, with the
  unit kept as written. Each window mutant carries `frame`, naming the last day the
  window includes and the first it excludes. A numeric `ROWS` bound keeps its single
  mutant, and a numeric `RANGE` bound's defect now speaks of the ordering value
  rather than rows. A bound Dex cannot shift (a column, a fraction, a compound
  interval, or the frame's other bound) is listed under `data.unsupported_sites`
  with a reason code and a warning, rather than passing silently.
  `transform test --scaffold` places that boundary's fixture rows for a day or week
  interval over a date column: the current day, the last included day, the first
  excluded day, and a gap a row-count frame would cross. The new
  `skills/transform/references/test-strength.md` walks through the measure,
  strengthen and measure-again loop (#1112). ([#1112](https://github.com/exmergo/dex/pull/1112))
- **`maintain reconcile` no longer stages a YAML edit for a source rename the staging model already absorbs, and no longer skips YAML cleanup when SQL could not absorb a drop.**
  when a model keeps its contract with an alias such as `page as page_path` over a
  renamed source column, the SQL splice is correctly a no-op, but the YAML half
  used to follow the source shape anyway and would break the model's column
  contract. YAML is staged only when the model's output actually changes; absorbed
  drift is reported as covered. a star model (or SQL already edited by hand) that
  no longer outputs a dropped column still gets its stale YAML entry removed, and
  downstream-reader warnings fire only when staging output actually changes. ([#1117](https://github.com/exmergo/dex/pull/1117))
- **Verification no longer reports false `row_loss` for scalar aggregates.**
  a model that intentionally collapses every input row with `COUNT(*)`,
  `SUM(...)`, or another aggregate and no `GROUP BY` (including when that
  aggregate sits in a CTE the final select only projects) used to look like
  unexplained loss because nothing in the SQL named a reducer. those selects
  now count as a scalar aggregate, the same way a `GROUP BY` already did. a
  window such as `COUNT(*) OVER ()` still does not, so real join loss stays
  visible. ([#1119](https://github.com/exmergo/dex/pull/1119))
- **`maintain grain` judges keys and joins on databricks tables with no `numrows`.**
  databricks tables whose `describe detail` reports no `numrows` have no catalog
  row count, and distinct probes previously did not select `count(*) as n_total`.
  as a result, `maintain grain` could not verify key uniqueness or join
  cardinality and produced warnings. the distinct-count and composite-key
  probes now select `count(*) as n_total` in the same priced scan, updating
  the cached row count so keys that lost uniqueness and join fanouts are
  verified without warnings. ([#1121](https://github.com/exmergo/dex/pull/1121))
- **A governed Cube query now holds each cube to its own table.** Cube's `/v1/meta`
  carries no `sql_table`, so a plan was refused only when it read a table no cube in
  the repository sits on. A Cube server whose cubes swapped tables passed. Cube
  writes each cube's relation as `FROM <table> AS "<cube>"`, so the plan is now
  refused when a cube is read from another table than the `sql_table` its file
  declares. ([#1136](https://github.com/exmergo/dex/pull/1136))
- **YAML-mode relationship tests keep the version on `ref(x, v=N)`.**
  without a manifest, a relationships test's `to: ref('dim_teams', v=2)` was
  read as `dim_teams`, so declared joins disagreed with the compiled project.
  the version label is kept, and a bare `ref()` to a versioned model resolves
  to `latest_version` the same way the manifest reader does. ([#1141](https://github.com/exmergo/dex/pull/1141))
- **Generated dbt unit tests for incremental models without an `is_incremental()` branch now include the required `is_incremental: false` macro override.**
  dbt requires an `is_incremental` macro override for every unit test of an incremental model, even when the model SQL does not contain an explicit incremental branch. dex previously omitted this override when no incremental block was present in SQL, causing dbt unit test parsing to fail. dex now resolves model materialization and includes `is_incremental: false` in the generated full-build test. ([#1144](https://github.com/exmergo/dex/pull/1144))
- **Build evidence no longer lists a skipped model's stale relation as generated, and an unrecognized node status can no longer read as `validated`.**
  `data.evidence.generated` now lists only the relations of models, seeds and snapshots that succeeded in the run, so a relation an earlier run left behind is not reported as fresh when this run skipped its model (#1104). Node statuses are now read against an allow-list: `success`, `pass` and `warn` succeeded, `error`, `runtime error`, `fail` and `failed` failed, and `skipped` was not attempted. Any other status, such as a microbatch model's `partial success` or `no-op`, is unrecognized: it never counts as built, never validates, and is not reported as a failure. The new outcome `indeterminate` says so, `data.completion.deliverables.unrecognized` names such a deliverable, and `transform compare` treats a parent on such a status as not rebuilt. A required node that is present without succeeding, beside passing nodes and with nothing failed, now makes the outcome `partial`, agreeing with `coverage.not_built` (#1105). Downstream-visible: hosts that store `generated`, or recompute and compare outcomes, will see the new values, and `verify_build_evidence` now refuses a document claiming `validated` over an unrecognized status. A new conformance vector covers `indeterminate`, a forged vector covers that refusal, and the `build-skipped` vector's `generated` is now empty. ([#1153](https://github.com/exmergo/dex/pull/1153))
- **A Postgres table with a text column under a nondeterministic collation can be profiled.**
  Postgres refuses a regular expression and `replace()` under a nondeterministic
  collation (an ICU collation created with `deterministic = false`, such as a
  case-insensitive one), and the value-shape probes in `explore profile` use
  both, so one such column failed the profile statement for the whole table, and
  with it `explore map` and the on-demand profile behind `explore query`. The
  probes now read the column as `text` under the `C` collation. The patterns are
  ASCII, so matches on text columns are unchanged. Two string types were matched
  wrongly before and are now read as text: a `char(n)` value shorter than `n`
  no longer has its padding defeat the patterns' end anchors, and a `citext`
  column is matched case-sensitively, as on every other connector.
- **A refactor blocked by a failing prerequisite can now be compared once the repair is built, including by a `--cold-deps` build.**
  `transform compare` judged a refactor's inputs by the ordinary build's
  `run_results.json` alone, while a `--cold-deps` build writes its own under
  `cold/`. A package prerequisite repaired and proven with `--cold-deps`, as the
  procedure asks, still compared `inputs_unsynchronized`, naming the failure that
  build had repaired. It now reads each upstream model's latest build attempt,
  ordinary or cold, with the manifest of the newest; a compile no longer counts as
  one. The `inputs_unsynchronized` detail names the order that clears it: the
  repair in a plan of its own, applied and built (`--cold-deps` for a package's
  model), then the refactor's plan compared while still unapplied. A recorded
  verdict includes `inputs_built_by` (`invocation_id`, `generated_at`, `cold`) when
  an upstream build exists: the latest build among the compared model's upstream
  models, recorded on the plan and reported by `transform apply` and a
  `--for-plan` build. It names one run; other inputs may come from earlier builds.
  It is absent where no build attempted those models, and on
  `awaiting_confirmation` and `plan_applied`, which are not recorded. `data.refactor_comparison_offer` on
  `transform plan` now says before any comparison whether the baseline builds:
  `baseline_ready`, and `per_model[].blocked_inputs` with each input's status and
  owner, with `data.next` leading with the repair. A plan that carries the repair
  beside the rewrite, whose comparison could only read the failed build, is named
  in `mixed_with_repair` with a warning. `transform deps` and the shared procedure
  say that installing a project's declared packages is not installing or upgrading
  a tool. New eval task `refactor_prerequisite/package_blocked_refactor`, and two
  procedure steps, `rebuilt_before_compare` and `cold_deps_after_repair` (#1114).

### Security

- **Concurrent commands no longer revert each other's exploration cache writes.**
  A command that writes the cache (`explore profile`, `explore relationships`,
  `explore map`, and `explore query` or `explore cluster` when they profile an
  object on demand) merged its profiles into the copy it loaded at its start and
  saved that, so a profile another command saved in the meantime was overwritten.
  That included a PII flag a refresh had just raised, which the query firewall then
  read at its old confidence until the next refresh. Only commands running at the
  same time against one `.dex/` were affected; one command at a time never was.

  - Every cache write now re-reads the stored cache under a new store-level cache
    lock, folds its own profiles into it, keeps any stored profile newer than the
    copy it carried, and saves before releasing the lock. No warehouse query runs
    under the lock.
  - The filesystem and SQLite backends hold the lock on `.dex/cache.lock`, apart
    from the spend lock. The in-memory backend holds it across threads.
  - A storage backend you wrote can offer the same lock through the new optional
    `CacheLock` protocol (`cache_lock(timeout=...)`). Without it, dex still re-reads
    the cache before merging, which narrows the window without closing it.

  Reported by [@catincloudlabs](https://github.com/catincloudlabs).


## [1.17.3] - 2026-11-04

### Added

- **Declare one version of a versioned model.** A declaration naming `dim_teams.v2` renders into that version's item under `versions:`, and every other byte is kept. A fact about a column the version inherits is written as dbt's own override, and a model-level fact the shared entry also states is refused, because dbt concatenates the two lists. `transform declare dim_teams.v2` proposes for that version instead of skipping it. `explore --use-project`, `maintain snapshot` and declaration drift, `maintain verify` and drafting all read a version under its label.
- **Plan and verify native dbt model versions.** A plan that touches a versioned model reports it under `data.model_versions`: each version's file and relation, the default an unversioned `ref()` resolves to before and after, and what every consumer's `ref` resolves to. dbt's own parse of the post-change project confirms it. A version no file builds (dbt only warns about it), two versions on one file, or a plain entry beside a version is refused with a typed code. A promotion and a warehouse relation that would move are warnings, and a new `<model>_v<N>` copy is named as an independent model, not a version. `transform build --verify --for-plan` holds the plan's versioned models to the manifest it built, with one record per version, default and consumer under `data.verification.model_versions`, each reaching the completion obligations. New recipe: `skills/transform/references/model-versions.md`.
- **Show earlier prerequisite statuses.** Failed prerequisites include context from the last available build artifact, preserved across pricing and confirmation retries without another warehouse build. The evidence is historical and does not change `plan_relation`.

### Changed

- **stale-renderer check compares join sql and relationship.**
  the stale-renderer check in `cube/query.py` previously compared every member
  a query names and references, but skipped joins. queries against a cube whose
  join condition or relationship changed in the repository after the server
  started were rendered with outdated conditions. the stale check now compares
  the join sql and canonical relationship for every cube the query reaches,
  refusing when the server's `/v1/meta` disagrees. ([#969](https://github.com/exmergo/dex/pull/969))
- `explore profile` now reports `mixed_identifier_shapes` for id-shaped columns that are not proven unique, so `transform plan` can cite that evidence on the common nullable-key repair case (#1072). ([#1072](https://github.com/exmergo/dex/pull/1072))
- **A key cast to an integer is measured on Postgres.** Postgres has no cast that
  returns NULL on failure, so `transform plan` (`data.identifier_conversions`)
  and `maintain verify` (join coverage) reported every cast key there as
  `unchecked` with `reason_code: no_safe_cast_on_connector`. A cast to
  `smallint`, `integer` or `bigint` is now measured through a guarded cast: a
  value that is not an integer, or is out of range for the type, counts as
  failed instead of failing the probe. A cast to any other type still reports
  `no_safe_cast_on_connector`. ([#1087](https://github.com/exmergo/dex/pull/1087))
- **The agent procedure repairs the layer the request names.** Before choosing a
  remedy for a failing prerequisite, the procedure now has the agent settle whether
  the request asks for a change to the input data or to the project. A project
  override no longer stands in for a request to modify the data, and a request to
  adapt the project never changes the input. A project-owned seed changes through
  its CSV or `+column_types` and a build. A source a loader owns cannot be changed
  from Dex, so any migration is a reviewable file marked as not run, and that part
  is reported incomplete. The agent checks the requested postcondition on the
  original relation, and `--cold-deps` evidence is no longer read as proof that
  data changed. The prerequisite-repair recipe gains a section on choosing the
  layer. No guard changes: Dex stays read-only against data.

### Fixed

- **snowflake uptime settlement applies resume minimum when warehouse resumes mid-run.**
  when another command suspended a shared snowflake warehouse between statements of a
  running command, the next statement resumed the warehouse, but settlement charged no
  resume floor because the warehouse was found running at the start. settlement now
  detects that `resumed_on` moved during the command and applies the 60-second floor
  from the statement that resumed it. ([#938](https://github.com/exmergo/dex/pull/938))
- Identity comparison on an identifier conversion now follows a repair that casts and renames the key column, naming both the prior and authored outputs; two authored outputs from one source column still report `no_shared_key_column`. ([#1074](https://github.com/exmergo/dex/pull/1074))
- **identifier conversion probe preserves quoted mixed-case cte names.**
  `conversion_probe` previously re-emitted cte names lowercased and unquoted
  in the probe's from clause, which failed to resolve on case-sensitive
  connectors like snowflake and postgres when a cte name was quoted and
  mixed-case. the probe now re-emits the cte's original identifier node,
  preserving quotes and casing as written. ([#1077](https://github.com/exmergo/dex/pull/1077))
- Grain drafting no longer picks a PII-flagged column as the grain when a non-PII candidate exists, and when every candidate is flagged the draft evidence says so instead of staying silent. The PII preference also reads profiles stored under a model's configured alias, and the contradiction check matches a declared grain against every proven key, so an edit that strips the declared key of its proof still warns when another key remains. ([#1079](https://github.com/exmergo/dex/pull/1079))
- ``macro_dispatch`` repair now walks through plain package macros that a model depends on, so models that depend on a macro which itself dispatches still get the prerequisite. ([#1081](https://github.com/exmergo/dex/pull/1081))
- **`maintain grain` now checks a join declared after the baseline.** Before, `join_orphans_increased` covered only joins the baseline already held, so a relationship declared since the snapshot, or re-declared on other columns, was never checked. A join that was already wrong when the baseline was pinned was never reported either, because its orphan fraction became the "before". The grain axis now reads the joins declared today, the same way it reads declared grains. These come from the project (`relationships` tests, `references:` declarations, declared relationships) and from a native semantic layer (Ossie, Cube, SLayer); a dbt semantic layer's entity joins are not read here. A join the baseline measured under the bound is still compared with its earlier orphan fraction. Any other declared join is checked against a fixed bound and reported as `declared_join_orphans` at 20% orphaned or more (`high` from 50%). `data.baseline` (`absent`, `unmeasured` or `measured`) says why the bound applied, and a join that `join_orphans_increased` already reports is not reported twice. A declared join that does not resolve to the warehouse, or that names a missing column, is listed in `warnings`. `maintain check` runs the same probes. On a billed connector the new probes are priced in the same estimate, so a baseline mapped without `--verify` can now make `maintain grain` ask for confirmation, or `maintain check` make an offer, where it ran free before. ([#1097](https://github.com/exmergo/dex/pull/1097))
- **A version's build no longer answers for another version.** A `--for-plan` build named a versioned model's deliverables by file stem, so a v2 that built could cover a v1 that failed. Deliverables are now each version's label (`dim_teams.v1`). A declared `population.parent` naming a versioned model now resolves to its default version, not to whichever version the manifest listed first.
- **Agents preserve authorized protected columns when inspection is refused.** The
  shared procedure distinguishes a protected-value read refusal from a supported
  transformation: retain the requested or existing column contract, validate with
  metadata and permitted aggregates, and redact only when an applicable instruction
  or contract requires it. Privacy guards and human-only PII clearing are unchanged.
- **Deleting a project override of a package model is no longer refused.** A plan
  that deletes a project model overriding a package model, and removes the
  `+enabled: false` that disabled the package's own copy, was refused because a
  surviving `ref()` still named the model. The package's model answers that `ref()`
  once it is enabled again, so the delete guard now accepts it. It is the step that
  undoes a project adaptation, for instance when the request turns out to be a repair
  to the data. A deletion that leaves the package model disabled is still refused.
- **Honor repair and evaluation boundaries.** Removing a seed column type declaration rebuilds the selected dev seed using CSV inference, retaining applied declarations across pricing and narrow selections. Restored package models cannot satisfy references pinned to another package. Evaluation flags exclude shell comments, and incomplete-report scoring recognizes straight and curly apostrophes in contractions. Shared guidance hands repairs from read-only workflows to transform and profiles built seeds on dev.
- **Nested `DESCRIBE` queries now return an actionable refusal.** Queries with
  unsupported nested statement shapes are rejected before warehouse access rather
  than raising an internal planning error. The refusal directs metadata requests
  to `explore inventory` or `explore profile`; ordinary SELECTs and existing
  privacy and read-only guards keep their behavior.
- **Report which models actually built.** Verification scope excludes failed and skipped models and names them under `scope_not_built`. Build coverage preserves `covered` as presence in run results and adds `built` and `not_built` for successful execution.
- **`transform build` applies a changed seed `+column_types` on DuckDB.** dbt
  reloads a seed into the table it already built, so a `column_types` entry added
  or changed after the first build was ignored and the column kept the type
  inferred from the CSV, with a green build. The pre-build seed check now also
  compares each selected seed's declared column types with its table in the dev
  target, through the connector's type aliases, and rebuilds a seed that differs
  with `dbt seed --full-refresh`. `data.full_refresh` names it and a warning says
  why.
- Package readers (`installed_packages`, `needs_deps`, grounding and reference scans) honour `packages-install-path` instead of hardcoding `dbt_packages/`.


## [1.17.2] - 2026-11-02

### Added

- **`transform remove var` records and verifies which behavior survives a flag.**
  "Retire this feature" and "make it permanent" both remove a variable's spelling,
  so a search for the name cannot tell them apart. A `retirement` key in the
  `--edits-file` payload now states the outcome: the flag value whose behavior
  survives, the columns each output then holds, and the metrics that remain.
  Dex never chooses the branch and never reads one off a default. The plan compiles
  the baseline at each value and holds the proposal to the contract under
  `data.retirement`, `transform compare` compiles its baseline at the retained value,
  and `transform build --verify --for-plan` checks the built relations' columns under
  `data.verification.retirement` and `data.completion.obligations`, which judges an
  empty table too. Package readers are reported and never edited, a read-only
  `var('x', true)` can be retired, and repeating a finished retirement is a no-op.
  Commands without a contract behave as before, and existing plan digests do not move. ([#858](https://github.com/exmergo/dex/pull/858))
- **A rewritten model's plan now points to `transform compare` before apply, and apply reports what it found.**
  The plan's `data.refactor_comparison_offer` gives each rewritten model its own
  command and `static_attribution`, which says whether row attribution established
  anything (it cannot when the SQL calls a macro). `data.next` names the comparison
  ahead of `transform apply`. Each verdict is recorded on the plan, and
  `transform apply` and `transform build --for-plan` report it, or report
  `not_compared`, without refusing anything. `transform compare` now returns
  `inputs_unsynchronized` when the last build left a parent errored or skipped,
  because both sides would read that parent's outdated relation. The shared
  procedure tells agents to compare a change meant to keep results, and how to act
  on each verdict.
- **Join coverage is measured through a cast key.** `maintain verify` and
  `transform build --verify` used to report a join such as
  `try_cast(a.k as int) = b.k` as an unchecked `non_equality_join`. They now probe
  it through the same conversion (a hard cast is measured as its safe form) and
  record it under `key_conversion`. Keys the conversion fails on stay unmatched and
  are counted as `conversion_failed_rows` and `conversion_failed_keys`. A key
  rewritten by any other function is `unsupported_key_expression`. `explore profile`
  also restates a candidate key mixing value shapes as the finding
  `mixed_identifier_shapes` (#861).
- **`transform build` leads its payload with a bounded `data.completion` summary.**
  The summary comes first and stays under 4096 bytes, so a reader whose harness cuts
  the output after a few kilobytes still sees whether the change was done. With
  `--for-plan` it lists the required deliverables that were built, failed, skipped,
  missing or stale, and what blocked each one. A skipped model is never counted as
  built, even when dev still holds a relation from an earlier run. It also shows
  which deliverables anything checked (`asserted` or `build_only`), what
  verification ran, found and suppressed, and the declared obligations by status.
  Without a plan, coverage is `unknown` rather than empty. It appears on
  failed builds too, and Python callers get the same typed `BuildCompletion`.
  `success`, `outcome` and every existing field are unchanged.
- **`transform build` says who owns a failed prerequisite, and `--cold-deps` proves a
  repair survives a reinstall.** `data.prerequisites` names each failed node's owner
  (project or package), its relation to the named plan, the required models behind
  it, and the repair routes dbt supports, including why an override does not apply
  (a reader pinned with `ref('pkg', 'model')`, a versioned or Python model).
  `--cold-deps` reinstalls packages into an isolated copy and builds from it, under
  the usual dev-only and cost gates. `data.cold_verification` lists the pins and every
  file the installed tree held that the reinstall did not reproduce, so an edit under
  `dbt_packages/` shows up as lost. An ordinary build never reinstalls. The recipe is in
  `skills/transform/references/prerequisite-repairs.md`.
- **`transform plan` reports what an identifier conversion does to a model's
  entities.** Each `cast`, safe cast (`try_cast`, `safe_cast`, `try_to_number`),
  `lower`, `upper` or `trim` that a plan adds to an identifier column is listed under
  `data.identifier_conversions`. It covers filters, joins and projections, on new and
  edited models. Aggregate counts show how many distinct identifiers reach the
  conversion, how many fail it (NULL keys counted apart), how many merge into one key
  (`7` and `007`), how many change spelling, and how many still match across a join.
  On an edited model, the prior and authored identity sets are compared too, so an
  identity change shows even when the row count is unchanged. Each count states its
  denominator. An intentional filter elsewhere in the model is respected. Status is
  `lossless`, `declared`, `undeclared` (with a warning listing the
  contract-compatible options) or `unchecked` with a `reason_code`. Assumptions
  take an optional `column`, which is how a deliberate exclusion becomes
  `declared`. The counts are free on DuckDB and priced with row attribution
  elsewhere. No value is returned. An unsettled conversion on a required model
  appears under `data.completion.obligations.identifier_conversions` on a
  `--for-plan` build (#861).
  With `--attribute-rows`, a plan for a new model can now spend on these counts, and a
  cost-guard refusal is raised as it is for row attribution.
- **`transform plan` warns when a model declaring `population.parent` is driven from
  an unrelated relation, on a new model as well as an edited one.** The warning names
  the driving relation, the parent and both fixes, under
  `data.declarations.<model>.contradictions` (`check: population_parent`). A relation
  in the parent's lineage, either direction, stays silent, as does a RIGHT, FULL or
  CROSS join that keeps the parent's rows. A driver Dex cannot read is `unchecked`.
  `population_contract` says whether a population is `prose` or `executable`, and
  `data.completion.obligations.prose_population` names required models nothing can
  check.

### Changed

- **`maintain reconcile` cuts a Cube view source whose includes all go.**
  when a dropped column removes every member in a view source's `includes` list,
  reconcile cuts that whole source entry from `cubes` rather than leaving
  `includes: []`. if that removal empties all sources for the view, the proposal
  is kept advisory with an explanation instead of writing a plan that would
  leave an empty view. ([#1051](https://github.com/exmergo/dex/pull/1051))

### Fixed

- **keep the model file on a case-only rename apply.**
  On a case-insensitive filesystem, `transform apply` treated the create half of a
  case-only rename as already applied (the delete path resolved to the same file)
  and then deleted that file, so the model disappeared. `write_edits` now detects
  a create+delete pair that differs only by case and applies them as one rename
  through a temporary sibling, so the create's spelling and content remain. ([#981](https://github.com/exmergo/dex/pull/981))
- **`explore profile` no longer counts distinct values of a column whose type its
  connector skips.**
  A null-free `VARIANT`, `MAP`, `SUPER`, `GEOGRAPHY` or similar column reports no
  distinct count, which reads the same as a column the catalog has no statistics
  for, so dex sent it to the exact count. On a warehouse that cannot group the
  type, one such column could fail the profile of its table, and with it
  `explore map` and `explore relationships` (#925). Where the warehouse can count
  it, as DuckDB and ClickHouse do, the profile reported the count and could offer
  the column as a candidate key.

  Such a column now reports no `distinct_count`, and its null fraction where the
  connector measures one, and is no longer offered as a candidate key. A table
  whose aggregate scan read no rows or was refused gets no exact count either.
  Postgres views and unanalyzed tables are still measured, and a degraded column
  no longer uses up the columns measured there.

  This changes output you may store or compare. Once you profile again, a column
  that only held a `candidate_keys` place through this count leaves it, and after
  a new `maintain snapshot` `maintain check` stops watching it; declare the grain
  to keep it watched. ([#1052](https://github.com/exmergo/dex/pull/1052))
- `transform compare` names `transform build --select …` when a compare input has not been built, instead of pointing agents at raw `dbt run`. ([#1067](https://github.com/exmergo/dex/pull/1067))
- **`transform plan` names `transform deps` when declared packages are missing.** dbt refuses to parse a project whose declared packages are not installed, and its message points at raw `dbt deps`; plan now runs the declared-package check first and refuses with the verb dex has. Planning installs nothing, because deps can reach the network.
- **`transform plan` row attribution no longer copies a warehouse error into
  `reason`.** A failed cast's error quotes the value it could not convert, so a
  value from the data could reach the envelope. The reason now keeps the context
  and the exception type (#861).
  On BigQuery, a prior model that did not compile also made its dry-run pricing raise
  out of the batch, so nothing was measured. Each statement is now priced on its own.
- `semantic ossie|slayer|cube` refuse a `population.parent` that names nothing (or columns the layer does not expose), matching the dbt-route check (#1030).


## [1.17.1] - 2026-11-01

### Added

- **Verification checks the temporal contract of a snapshot-backed status history.**
  A snapshot can build while a model over it disagrees about whether the first
  observation is a transition, whether an unrelated edit counts, or whether a
  timestamp is business or capture time. A model can now declare `history`: its
  snapshot, entity and status, and those policies. `maintain verify` and
  `transform build --verify` derive each entity's expected transition count, latest
  transition and first attainment from the snapshot's versions and the declared
  policy, and report disagreements as entity counts (`temporal_*`). Each contract
  gets a `temporal_contracts` record keeping the snapshot's execution, the assertions
  checked, and what stayed unchecked apart. A policy left out, late-arriving data
  whose business and capture order disagree, or a run in which no entity made a
  transition is never reported as clean. Supported today: one dbt snapshot, one status
  column, one output row per entity.
- **Verification measures join coverage and checks a declared parent population.**
  A left join can keep every driving row and match nothing, so a model builds with
  plausible row counts and every joined field NULL. `maintain verify` and
  `transform build --verify` now measure every equality join a model writes, rows
  and distinct keys apart, and record each one under `join_coverage` as
  satisfied, contradicted, not applicable (an empty input, never reported as full
  coverage) or unchecked with a reason code. A join that matches nothing is
  `join_no_match`; a join the declaration requires is judged against the contract
  rather than a default threshold; and a column a join supplies that came back all
  NULL is reported against its declared NULL rule or the cached profile. A model
  can now declare `population.parent`, the entity it holds one row per, and
  verification counts the parents missing from it and the keys the parent does not
  have. The build path runs the join contract for the first time, priced into the
  build's estimate as `(join overlap probes)`.

### Changed

- **`transform plan` reads set operations from their first branch.**
  a model whose outermost query is a `UNION`, `UNION ALL`, `EXCEPT`, or
  `INTERSECT` previously skipped contract comparison because set operations were
  treated as unresolvable. `transform plan` now reads the model's output columns
  from its first branch (or from the union of branches for `UNION ALL BY NAME`).
  declarations pick this up, refusing a declared column absent from a union as
  they do for a direct SELECT list. ([#1042](https://github.com/exmergo/dex/pull/1042))
- **A temporal contract no longer reads as `satisfied` for a model that does not
  descend from its declared snapshot.** Verification walks the manifest's dependencies, free and
  with no connection. A model that does not descend from `history.snapshot` is
  `unchecked` with `reason_code: snapshot_not_ancestor`, naming the snapshot and any
  other snapshot it descends from, and no mismatch is reported against a history it
  never read. A manifest that cannot answer is `lineage_unavailable`.
- **The agent procedure separates what a request settles from an inferred default.**
  The procedure now names `request` or `contract` as an assumption's evidence only
  when that source actually settles the choice: "event rate per account" alone does
  not say whether accounts with no events belong, so a reasonable choice there is
  recorded as `default`, explained in a line, and the work continues. Observed counts
  describe the data and do not establish an intended population or NULL policy. The
  metadata-quality eval gains an attribution score, graded apart from the SQL, over
  four new tasks.
- **`transform build --full-refresh --verify` checks the rows of the incremental
  models it rebuilt.** A rebuilt model holding materially fewer or more rows than its
  driving parent is now reported as `row_loss` or `row_fanout`, as a table is, and
  the parent's row count is priced in the build's one estimate. An incremental
  model this build did not rebuild, one whose `full_refresh: false` made dbt ignore
  the flag, and a microbatch model keep the skip, named in `warnings`. A microbatch
  model is no longer told to run `dbt compile`, which would not have helped.
  `maintain verify` compares no incremental model, as before.
- **`transform plan` checks the column contract through `select *`.** The comparison
  with `schema.yml` was skipped for every model ending in `select * from final`. It now
  follows a star through CTEs, subqueries and joins, then to a referenced model's SQL,
  then to a cached profile, which the warning names. A skipped comparison says what
  stopped it. Existing projects may see new warnings. Two checks that read the same SELECT
  list also see through CTEs: a declaration naming a column absent from `final` is now
  refused, as it already was for a direct SELECT list, and the resolved-key convention
  warning can fire on more models.

### Fixed

- **Deriving an Ossie document at an already configured path produces a plan.**
  When the document did not exist yet, `transform plan` and `transform declare`
  only proposed its contents and incorrectly asked to add the same path to
  `semantic.ossie.files` again. The derived document is now validated with the
  configured layer and stored as a companion plan that `transform apply` can write.
  Unconfigured paths still require explicit adoption. ([#1024](https://github.com/exmergo/dex/pull/1024))
- **A Snowflake estimate no longer recommends `snowflake.suspend_after_command`
  when it is already on.** With the setting on, dex still quotes a project's first
  command that resumes the warehouse the whole `AUTO_SUSPEND` tail, because it
  counts on a suspend only once it has seen one succeed. The note beside the
  estimate now says so, and says that later commands get the resume minimum. The
  advice next to it used to recommend turning the setting on and running
  `GRANT OPERATE` even when both were done. It now names the `dex config set` only
  while the setting is off and the grant only after a suspend was refused for
  lacking it, and dex drops it once a suspend keeps the tail out of the quote. ([#1025](https://github.com/exmergo/dex/pull/1025))
- **dropped schemas are no longer carried forward as out-of-scope.** when a
  schema holding cached relations was dropped from the warehouse or left empty,
  `explore map` treated it as an unobserved namespace and carried its relations
  forward indefinitely, causing recurring `table_dropped` findings after every
  snapshot. observed namespaces are now derived from what the adapter examined,
  so relations in dropped schemas are dropped from the cache while namespaces
  outside a narrowed `--scope` continue to be carried forward untouched. ([#1032](https://github.com/exmergo/dex/pull/1032))
- **A star's EXCLUDE/EXCEPT, REPLACE and RENAME now match columns the way the
  warehouse does.** A qualified modifier (`exclude (a.id)`, `rename (a.id as
  a_id)`) used to be read as its bare column name, so over a join it also hit the
  other table's same-named column: an exclusion dropped a column the warehouse
  keeps, and a rename swallowed it whole. A renamed column now also keeps its
  star's qualifier, so its lineage resolves in a join instead of being reported
  unreadable, and a REPLACE of a renamed column decides what the column produces
  under its new name (Snowflake runs both clauses), rather than the replacement
  being silently dropped. ([#1036](https://github.com/exmergo/dex/pull/1036))
- **equivalent column data type aliases are no longer reported as mismatches.**
  the column contract in `maintain verify` and `transform build --verify`
  previously compared declared and actual types with a raw case-insensitive
  string match, reporting equivalent spellings like bigquery `int64` against
  reported `INTEGER` or duckdb `int` against `INTEGER` as `column_type_mismatch`.
  type comparison now normalizes connector-specific aliases across integer,
  string, float, boolean, and temporal families, treats parameterized types
  compatibly when metadata reflection omits parameters, and falls back to exact
  matching for unnormalizable types. ([#1037](https://github.com/exmergo/dex/pull/1037))
- **The metadata eval now counts Dex commands invoked through a wrapper bound in
  the same command string.** A shell function (`R() { uv ... run.py "$@"; }`) or
  a variable (`R="uv ... run.py"`) wrapping a Dex invocation used to be invisible
  to the command tally; calls through the bound name now count like direct ones,
  while quoted mentions of the bound name (an `echo` inside the wrapper's own
  body) still stay uncounted. ([#1043](https://github.com/exmergo/dex/pull/1043))
- **Trino profiling no longer counts distinct values of nested and sketch columns.**
  Since the exact-count pass began measuring columns with no distinct count,
  `explore profile` and `explore map` on Trino could run `COUNT(DISTINCT)` on columns
  such as `array(varchar)`, `json` or `hyperloglog`, which report only a non-null
  count. Those columns are now skipped, so they keep no distinct count and cannot
  fail the scan for the rest of the table.
- **`transform build --verify` reports the column contract `maintain verify` does.**
  A verified build could return no findings while `maintain verify` reported
  `column_undeclared` on the same models. The build now reports `column_missing`,
  `column_undeclared` and `column_type_mismatch` for the models it built, from
  metadata, with no added statement or estimate. `data.verification.column_contract`
  names the models checked, those declaring no columns, and those not checked with a
  reason, such as a failed model whose older relation is still in place. Findings do
  not change the build's status. `maintain verify` now reports a relation whose
  metadata cannot be read and carries on, instead of stopping.


## [1.17.0] - 2026-10-31

### Added

- **Declarations come back from native semantic layers.** `explore profile|map --use-project` read a declaration back from Ossie `ai_context.dex` and SLayer and Cube `meta.dex`, with no dbt project needed. Native layers now store `role` and `references` in that metadata. Where a dbt model declares the same relation its declaration is reported and `notes` says so, and a malformed block is a note, never an error.
- **One agent procedure, emitted by the engine.** `dex procedure` prints the procedure every Dex skill and `AGENTS.md` carry, held once in the package, so an agent driving the CLI from PyPI gets it too. `--block` returns it ready to paste into a repository's `CLAUDE.md` or `AGENTS.md`, and `--check <file>` reports a stale copy as an error, so it can gate CI. Dex never writes either file. The procedure now covers declaring every model a plan creates or changes, reading the drafted facts and supplying the intent, building with `--verify`, deciding ambiguous questions on ranked evidence and recording them as assumptions rather than stopping to ask, and checking that a green build also holds the right rows. It needs no project, config, connector or connection, and runs in values-free mode.
- **`transform build --full-refresh` rebuilds an incremental model after its logic changes.** An incremental run keeps the rows the old logic wrote, so the flag passes dbt's `--full-refresh`, on the dev target only. The cost preflight prices each rebuilt incremental model as the full rebuild that runs, so on BigQuery its line is no upper bound; a model whose `full_refresh: false` keeps its watermark filter is still named under `data.upper_bounds`. `data.full_refresh` names the models and seeds rebuilt, and separately lists any model that a `full_refresh: false` config kept from being rebuilt. `data.evidence.invocation.full_refresh` records the flag. A full refresh with no `--select` warns with the count of what it rebuilds (the whole project, unless a default selector narrows it).
- **`transform compare` says whether a refactor kept its results.** A join rewrite can build, keep its row count and still change a measure. The command compiles one model with and without a stored plan, each in its own project copy with every touched model inlined, so a same-plan intermediate is tested and nothing is built. It compares output names and types and then the exact row multiset, including duplicates and NULLs, and returns counts rather than rows, plus per-key counts when a key is given or declared. It runs on BigQuery, Snowflake, Databricks, Redshift, Postgres, ClickHouse, Trino and DuckDB, is priced before spend on metered connectors, and reports `not_checked` with a reason code when it cannot give an exact answer, such as for a nondeterministic model, a parent missing from dev or changed by a macro edit, or a column the connector cannot group. `--map` states a rename and `--accept-type` states a type change within one family, and neither hides a changed value. `equivalent` holds for the compared inputs only. `transform plan` adds a free pointer to the command when a plan rewrites an existing model.

### Changed

- **Documentation now starts with a guided local quickstart and task-based workflows.** Installation, connection setup, exploration, dbt changes, maintenance, semantic layers, and troubleshooting have dedicated guides. Detailed connector and integration material lives in Reference, and CLI pages offer a command index with expandable usage and options. Existing documentation URLs are preserved.

### Removed

- **Removed the unimplemented `dex viz preview` command.** It is no longer listed in CLI help, skill references, or the current documentation. Invoking it now reports an unknown command.

### Fixed

- **The local dbt catalog no longer repeats population values.**
  `explore semantic list --local` copied each semantic model's compiled
  description verbatim, so the population sentence Dex appends when it derives a
  semantic model (the rule and every filter value) appeared in the catalog in both
  full and values-free mode, and a search term found only in that sentence
  selected the model's metrics. The catalog now omits that sentence, matched
  exactly against the model's `config.meta.dex.population`, and keeps the authored
  description before it. Any other description that mentions population,
  whatever its separator or spelling, is withheld with a note that names no
  value. Existing compiled artifacts are screened on read, with no rebuild, and a
  description without Dex population metadata is left as written. The hosted dbt
  Cloud catalog is unchanged. ([#1017](https://github.com/exmergo/dex/pull/1017))
- **`transform plan` measures a model that builds rows from an inline `VALUES` list.** A comparison mart that forms its windows with `cross join (values (7), (28)) as windows (window_days)` had every change on it reported as `attributed: false` with "unsupported FROM source: Values", because the query firewall knew no such source. A named, literal-only `VALUES` list reads nothing from the warehouse, so the firewall now admits it beside tables, views and CTEs, and the model's predicate, join and `GROUP BY` changes get their measured `rows` and `delta`. Only plain literals are admitted in its rows (numbers, strings, `NULL` and booleans): a list whose rows hold an expression (a typed literal such as `DATE '2020-01-01'` counts as one), a column or a subquery, or whose columns are unnamed, is still refused. ([#954](https://github.com/exmergo/dex/pull/954))
- **Semantic PII clearance discloses a sub-threshold flag.** `explore semantic query` now warns when a grouped or filtered dimension is profiled below the block threshold, matching `explore query`. ([#965](https://github.com/exmergo/dex/pull/965))
- **Reconcile dangling-reference advice names the configured vendor's authoring command.** Under Ossie, SLayer or Cube the advisory now points at `semantic <vendor> update` instead of MetricFlow's `semantic update`. ([#979](https://github.com/exmergo/dex/pull/979))
- Drafted grain evidence now says "carried through unchanged" once across CTE hops, instead of once per hop. ([#993](https://github.com/exmergo/dex/pull/993))
- **`transform plan` accepts inline `config()` headers when SQL follows on the same line.** Rather than refusing models with a leading Jinja placeholder error, recognized leading `config()` headers are blanked out prior to expression replacement, permitting valid queries formatted on the same or subsequent lines to plan successfully. ([#1011](https://github.com/exmergo/dex/pull/1011))
- **A declared grain narrower than the GROUP BY is no longer called wrong.** `transform plan` used to warn that a model grouping by `customer_id, country_code` and declaring the grain `[customer_id]` had "one of them wrong", which pushes an agent toward the wider, weaker grain. It now says the narrower grain holds if `customer_id` determines `country_code`, which the uniqueness test proves at build, and a wider one is named as such. Grains that disagree any other way are still flagged as before.
- **A fan-out the model declares no longer ranks with a wrong key.** `maintain verify` and `transform build --verify` cap a `row_fanout` at `low` when the same run proved the model's declared grain unique (a `config.meta.dex.grain`, a `unique` or `unique_combination_of_columns` test, or a primary entity, never the naming guess), naming it in `data.grain_proven`, so a model that expands by design (anchors times windows off a time spine) needs no allowlist. A fan-out through joins whose key Dex cannot read, such as a range join, is capped at `medium` with `data.join_key_read: false`, and each join is now shown beside its own key rather than every key beside the first join (#841).
- **A native primary key is the grain at either arity.** `explore profile --use-project` and `explore map --use-project` report a native semantic layer's `primary_key` as the grain at either arity, with the same `grain_status` and notes, and no longer report an Ossie `unique_keys` entry as the grain. A composite primary key now takes precedence over a measured single-column key. A declared key that never held stays `declared_grain_not_unique` in `maintain grain` rather than reading as `key_lost_uniqueness`.
- **Declarations can be drafted from a dev-only build.** `explore profile --target dev` reads the dev namespace for one command, as `maintain verify --target dev` does, without widening the source allowlist. When a mart reads a project model whose only build is in a dev namespace the allowlist does not reach, `transform declare` and `transform plan` now name `explore profile <dev namespace>.<model> --target dev` instead of a plain profile that could not find it, and an input matching several profiled relations is reported with the reason and no command, since no profile run settles it (#893).
- **Dex's dbt builds no longer write the project's shared `target/`, so a project or CI runtime of another dbt version no longer fails on what they left behind.** Every dbt invocation a build runs (the build, the compile that prices it, the seed check) now writes `<target-path>/dex/<dbt-version>/`, and `data.artifact_directory` names it. This prevents, for example, dbt 1.10 raising `IsADirectoryError` on a snapshot path dbt 1.12 left as a directory. `transform.artifacts: shared` writes the project's own target path instead, and refuses one another runtime left incompatible rather than writing over it or deleting anything. The target path honors `DBT_ENGINE_TARGET_PATH`, `DBT_TARGET_PATH` and `target-path` in `dbt_project.yml`. Every manifest reader takes the newer of Dex's directory and the project's own, except a build's own pricing and `--verify` reads, which stay on the directory it wrote and on its own invocation. A `run_results.json` from another dbt invocation is never reported as the build's success, and yields no build evidence.
- **Jinja control-flow models validate against dbt compilation.** `transform plan` accepts UNION loops and conditional SQL, checks the fresh compiled SELECT in a throwaway project, and governs compile-time queries through Dex's dev-target, PII, scope and cost controls.
- **Population prose follows its withholding policy.** A PII-flagged population filter now withholds the entire free-text rule in profile/map. Native semantic catalogs omit Dex-generated population sentences, including from existing files, while preserving the authored description where identifiable.
- **The literal check and precedent read a join's ON clause.** A column compared to literals inside a join condition (`left join stg_orders o on o.customer_id = c.customer_id and o.status <> 'Cancelled'`) is now checked against the column's profiled values like a `WHERE` filter, and counted as precedent with `usage: join`. That is where a filter has to live under a LEFT JOIN that keeps every parent, and a misspelled literal there silently kept every row. The key equalities beside it are not usages.
- **`maintain verify` no longer says a filtered join has no key.** A join written `on o.customer_id = c.customer_id and o.status <> 'cancelled'` is still skipped by the join contract, since a probe of the key alone would count the orders the filter excludes as matches and hide customers left with none, but the warning now says that instead of claiming the condition has no column-to-column equality.
- **`transform plan` validates a model with Jinja control flow on BigQuery.** Validating an `{% if %}` or `{% for %}` model, every `{% if is_incremental() %}` model included, failed on BigQuery with "plan-time dbt attempted direct database access" before any model compiled. dbt-bigquery opened a database handle only to close a connection that had never been used. Closing such a connection no longer opens it. Database access during planning is still refused.
- **Mutation and refactor-comparison runs also drop dbt 1.12's `DBT_ENGINE_*` settings.** The throwaway dbt runs behind `transform test --mutate` and `transform compare` already ignored a caller's `DBT_FULL_REFRESH`, `DBT_SELECTOR`, `DBT_TARGET_PATH` and similar settings. dbt 1.12 reads each of those first as `DBT_ENGINE_<NAME>`, and that spelling now goes too, so a setting in the caller's shell cannot change what a run means.


## [1.16.6] - 2026-10-30

### Added

- **Declarations reach native Ossie layers.** The Ossie layer implements the
  derivation hook the other semantic layers do. In a repository that pairs a dbt
  project with an Ossie layer, `transform plan` and `transform declare` on a
  declared mart derive an Ossie dataset for it: a field per declared column with
  its `datatype`, `primary_key` on every grain field, declared aggregations as
  dataset-scoped metrics `<column>_<agg>`, a relationship from each foreign key to
  the parent's field, descriptions native, and population, assumptions, unit, NULL
  rule and additivity in `ai_context` (prose `instructions` plus a structured `dex`
  key; never `custom_extensions`, and never a filter). It is appended to the
  configured document holding the datasets its foreign keys reference, every other
  byte kept, and stored as a plan of its own beside the mart's; otherwise it is
  proposed as a document of its own with the `dex config set` that adopts it.
  `semantic ossie define|update|plan` take a `declarations` payload too, annotating
  a dataset field by field.
- **Every `maintain` axis runs on a Cube layer.** Under `semantic.vendor: cube`,
  beside a dbt project or with none, and without a Cube server or Node:

  - **Compiled-only definitions are recorded by their content.** A JS model, a
    Jinja-templated file or an `extends` cube lands in the baseline under
    `opaque_definitions`. A change is `compiled_only_changed`, and every
    `maintain semantic` and `maintain check` warns that these were never compared
    structurally, so a layer holding one never reads clean.
  - **The schema axis holds cubes and views to Dex's warehouse metadata.**
    - `declared_relation_missing`: a cube's table is gone since the baseline. A
      table the connection was never scoped to is a note, not a finding.
    - `declared_column_missing`: a member's `sql`, a measure filter or a segment
      reads a dropped column.
    - `declared_type_conflict`: a `time` dimension on a non-temporal column, or a
      `number` dimension or summing measure on text.
    - `declared_dependency_dropped`: a member, join or view include that reads
      something that goes.

    An expression Dex cannot read is named as unchecked.
  - **The grain axis measures each join's `relationship`.** A join that fans out
    is `join_cardinality_exceeded`, beside the `primary_key` checks already there.
  - **`maintain reconcile` plans the removals through `semantic cube update`.** It
    cuts only the entries that go, keeps every other byte, and stores the edit
    under `data.semantic_plan_id`, even in a repository with no dbt project. A
    cube whose table is gone, and a view source that walks a removed join, stay
    advisory.
- **Snowflake commands can stop paying the warehouse's idle tail.** A short
  command on a warehouse at Snowflake's default 600-second `AUTO_SUSPEND` used to
  cost about 600 warehouse-seconds for a second or two of work. With
  `snowflake.suspend_after_command: true` and `OPERATE` granted on the pinned
  warehouse, Dex suspends it at the end of a command that woke it and left it
  idle, so the command bills its statement time floored at Snowflake's 60-second
  resume minimum. Dex never suspends a warehouse that was already running, that
  other queries are using, that has `AUTO_RESUME` off, or that is not the pinned
  one, and the statement comes
  from one typed method the query firewall never sees. Without the grant the
  command completes, names the grant to add, and settles the tail as before.
  `connect test` reports `budget.warehouse.suspend_after_command` and, when
  `AUTO_SUSPEND` is longer than 60 seconds with no suspend in place, recommends a
  60-second `AUTO_SUSPEND` or the setting; Dex never changes `AUTO_SUSPEND`
  itself.

  Every warning about the idle tail now prints the two commands that stop it:
  `dex config set snowflake.suspend_after_command true`, and the `GRANT OPERATE`
  with the warehouse and the session's own role filled in.
- **`explore semantic query` and `values` answer on a Cube layer: Cube renders,
  Dex executes.** Under `semantic.vendor: cube`, Dex asks the Cube server at
  `semantic.cube.url` (a local Cube Core by default) to render the query over
  `/v1/sql`, which plans without executing, and runs the SQL through its own
  connector under the PII gate and the cost guard (`execution: dex`). It works on
  DuckDB, Postgres, BigQuery, Snowflake and Redshift.

  - **Before anything is sent**, the PII gate screens every grouped and filtered
    member against the profiled columns behind it.
  - **Before anything is rendered**, every member the query names is held to the
    server's `/v1/meta`: its kind, aggregation, SQL, filters and custom
    granularities. A server still serving a model the repository has since
    changed is refused, naming the member. Cube outside dev mode never reloads an
    edited file, so this is the normal state after an edit until the server
    restarts.
  - **Before anything runs**, Dex refuses a plan Cube would answer from a
    pre-aggregation (Cube matches a rollup it never built, and the SQL reads that
    table), a plan of more than one statement, an external store, another data
    source, a relation no cube in the repository sits on, and SQL rendered for
    another warehouse. Cube's parameters are written in as literals of the
    connector's dialect, and the statement runs in a UTC session, the setting
    Cube's own drivers use.
  - **The dialect is Cube's.** Members are `cube.member`; a time grouping is
    `--group-by orders.ordered_at__month` (custom granularities included);
    `--where` takes Cube's JSON filter, and a date range on the grouped time
    dimension bounds a rolling window.
  - **The server is a renderer, nothing more.** Dex calls `/v1/meta` and `/v1/sql`
    only, never `/v1/load`, and gives Cube no warehouse credential. It signs each
    request with a minute-long token minted from `CUBEJS_API_SECRET`, read from
    the environment only and never shown. A Cube server other than one on this
    machine must be named in `DEX_CUBE_ALLOWED_HOSTS`.
  - **Needs `[cube]` and `[semantic-api]`**, which the skill wrappers already
    select. `scripts/setup_cube_dev.sh` starts a hardened, render-only Cube Core
    for local use.
- **`semantic cube define|update|plan` authors Cube model files, and a declared
  mart derives a cube.** Whole plain-YAML files listed in `semantic.cube.files`
  are validated as one prospective set by Dex's port of Cube's model rules, with
  a key Cube does not declare refused in a file the plan writes and a `fan_out`
  warning for a summing cube with no `primary_key` on the one side of a join.
  JavaScript models, `globals.py`, `cube.py`/`cube.js` and compiled-only files are
  refused by name, and each cube and view is reported `defined`, `updated` or
  `unchanged`. `transform apply` writes the authored bytes, all files or none.
  Under `semantic.vendor: cube`, a declared dbt mart now gets a cube of its own in
  `data.semantic_proposal` (grain as `primary_key`, foreign keys as `many_to_one`
  joins, declared aggregations as measures, the population as `meta.dex` and never
  a filter), and `semantic cube` takes `declarations` that annotate one cube
  without touching the rest of its file. No Node, no Cube server and no warehouse
  connection is opened.

### Changed

- **Native Ossie documents follow upstream's current schema: one flat model per
  document, open dialects, and `OSSIE_SQL_2026`.** dex now pins Apache Ossie at
  `7a8de20`, whose schema changed under the same `0.2.0.dev0` version string, so
  dex read no current upstream document and upstream refused every one dex wrote.

  - **A document is one semantic model, flat at its root** (`version`, `name`,
    `datasets`, `relationships`, `metrics`). A document in the earlier wrapped
    `semantic_model: [...]` shape is refused by a rule of its own,
    `wrapped_document`, whose message names the migration: lift the model to the
    root, drop root-level `dialects` and `vendors`, one document per model. Catalog
    names stay `<model>.<dataset>`, so a migrated document reads under the names it
    had.
  - **`Dialect` is an open string.** `OSSIE_SQL_2026` is read and parsed as SQL,
    and an expression's top-level `sql` is read as it, ahead of `ANSI_SQL` and over
    an `OSSIE_SQL_2026` dialect entry. Any other token (`DAX`, `THOUGHTSPOT`, or
    one no registry names) is accepted, kept verbatim, never parsed or linked, and
    named in the `non_sql_dialect` note.
  - **Dataset-scoped metrics** (`datasets[].metrics`) are listed by
    `explore semantic list` as `dataset.metric`, with lineage to their dataset.
  - **`maintain snapshot` records the pinned schema's hash** as the layer's
    `format_version`, so a baseline taken under another pin reports
    `semantic_format_changed` rather than a layer of changed definitions.
  - Every upstream example and portability-compliance document at the pin loads
    with no error and no warning, and the corpus records the verdicts that moved:
    `post_pin_thoughtspot_is_refused` is now `opaque_dialects_are_metadata`
    (accepted, with a note), and unequal relationship arity is now upstream's rule
    as well as dex's.

### Fixed

- **`maintain reconcile` no longer assumes cardinality drift introduces a new value.** Dimension-cardinality advisories now distinguish contraction from expansion, avoid claiming that a particular category changed, and warn when the counts are approximate. ([#898](https://github.com/exmergo/dex/pull/898))
- **`explore relationships --verify` and `explore map --verify` no longer fail when the warehouse refuses one probed join.** A refused batch is retried edge by edge, so the joins the warehouse accepts are still measured; on ClickHouse, a join refused for lack of a common key type (signed against unsigned, for example Int32 against UInt64) is retried with both key sides compared as Int128. An edge that still refuses is reported in notes instead of failing the command. ([#950](https://github.com/exmergo/dex/pull/950))
- **On DuckDB, `transform build` finishes a seed change that adds, drops or
  reorders a column.** dbt loads a seed into the table it already built, so a CSV
  that gained or lost a column failed to load, every model reading the seed was
  skipped, and the only way out was a `dbt seed --full-refresh` run outside Dex.
  A CSV that only reordered its columns loaded each value under the wrong name.
  `transform build` now compares each seed's header with the columns of its
  relation in the dev target and rebuilds a seed that differs with
  `dbt seed --full-refresh` before the build, only when the build selects it.
  The envelope names the rebuilt seeds under `data.full_refresh` and says why in
  `warnings`. ([#952](https://github.com/exmergo/dex/pull/952))
- **`additivity_contradicted` ignores ties when detecting running totals.**
  Consecutive observations whose values do not change no longer count as evidence
  that an additive measure is a running total or snapshot, avoiding false
  contradictions on sparse daily counts. ([#953](https://github.com/exmergo/dex/pull/953))
- **A Snowflake `--verify` estimate includes the warehouse's uptime again.** With
  every profile cached, `explore relationships --verify` and
  `explore map --verify` quoted the probes alone (about a second) and then billed the resume
  minimum and idle tail, or returned `ok` with nothing verified when the budget
  could not cover them. The uptime is now added once per command by whichever
  handshake shows the caller an estimate, as its own `(warehouse uptime)` line,
  so the quote matches what settles and a budget too small for it returns
  `needs_confirmation` with the real figure.
- **A Snowflake database scope no longer inventories `INFORMATION_SCHEMA`.** With
  `snowflake.databases` naming a whole database, `SHOW ... IN DATABASE` listed that
  database's `INFORMATION_SCHEMA` views beside its own objects, so `explore` and
  `maintain` profiled Snowflake's catalog as data (findings on
  `INFORMATION_SCHEMA.COLUMNS`) and a probe could fail on a view such as
  `CORTEX_SEARCH_SERVICES`. Those rows are now skipped, as the scope resolver
  already skipped the schema.
- **Ossie keys and relationships resolve through the fields they name.** Under
  upstream's Name Resolution, `primary_key`, `unique_keys` and a relationship's
  `from_columns` and `to_columns` name a dataset's **fields**, not its source
  columns. dex read them as columns, so a field `customer_id` defined as
  `o_custkey` sent `explore relationships --verify`,
  `explore profile --use-project`, `maintain grain` and `maintain semantic` to a column that does not
  exist, or to a different one of that name. Each member now reaches its column
  through its field's expression; a key or relationship naming no declared field is
  refused (`undeclared_key_field`, `undeclared_relationship_field`); and one with a
  member whose field links no column (a computed field, for instance) is named in a
  note and never verified or probed, so a composite is never checked on part of its
  tuple. The snapshot fingerprints a relationship's fields as well as its columns,
  so renaming either is drift.
- **Snowflake commands run back to back no longer each pay a full idle tail.**
  Each command now records its claim on the warehouse's resume cycle in
  `.dex/spend.jsonl` (a zero-amount settlement row carrying `warehouse_claim`),
  and a command that finds the warehouse still running in the same cycle is
  quoted and charged only the gap since the previous command plus its own span.
  Ten commands half a minute apart settle about one tail, as Snowflake bills
  them, instead of ten. The charge never exceeds statement time plus one tail, so
  a warehouse other users keep running cannot make Dex claim their uptime.
- **`--verify` measures a declared join on Snowflake whatever case the project
  wrote it in.** A dbt `relationships` test or a declaration's `references` names
  `customer_id` where Snowflake stores `CUSTOMER_ID`, and the overlap probe quoted
  the name as written, so `explore relationships --verify` and
  `explore map --verify` failed with an invalid identifier. A declared join now takes the
  spelling its profiled dataset records before it is probed, where exactly one
  column matches.
- **`maintain` no longer passes checks it could not run.**

  - **Categorical dimensions are re-counted on SLayer and Cube models.** The
    dimension-cardinality check found a model's table only through a dbt model,
    so a layer whose models name their table directly (`sql_table`) was never
    checked. A `definition_changed` on such a model now names its table too.
  - **A declared join is checked where the warehouse keeps no free row count.**
    On Postgres before `ANALYZE`, Trino's memory tables and any view, the join
    arity check was dropped without a word. It now runs, and the scan supplies
    the count.
  - **An unjudged check is named.** Where nothing counts a table's rows (no free
    count, and a scan that does not count), the key and join checks it needed
    appear in `warnings` instead of reading as passed.
  - **A semantic-only repository can reconcile.** `maintain reconcile` no longer
    refuses outright when there is no dbt project. A semantic layer's own schema
    findings are planned through their own route, and the rest stay advisory.
- Under ``semantic.vendor: ossie``, ``slayer``, or ``cube``, explore with the project definitions flag no longer folds MetricFlow ``primary_entities`` or metric lineage into the exploration beside the native vendor layer.


## [1.16.5] - 2026-10-29

### Added

- **`transform plan` drafts `semi_additive` for running totals.** A model column computed using `sum()` or `count()` over an ordered window with default frame or `unbounded preceding` is now drafted with `additivity: semi_additive` and evidence naming the partition and ordering columns. ([#919](https://github.com/exmergo/dex/pull/919))
- **A declared mart derives its SLayer model, and `semantic slayer` takes declarations.** Under `semantic.vendor: slayer`, `transform plan` and `transform declare` on a declared mart propose the SLayer model file it states: a primary key from the grain, `many_to_one` joins from foreign keys, and saved measures `<column>_<agg>` from declared aggregations. The file passes `semantic slayer`'s own validation and is read back through its catalog. Where the file's path is already listed under `semantic.slayer.models`, it is stored as a second plan beside the dbt plan, named by `data.semantic_proposal.plan_id`; otherwise the proposal names the `dex config set` that adds the path. `semantic slayer define|update|plan` accept `declarations`, which annotate a model the payload or the layer defines. Every vendor's derivation now sits behind one hook, `SemanticDerivationSource`, with a shipped `SemanticDerivationContract`. Ossie and Cube do not implement it yet: under them, `transform plan` warns that nothing was derived, and `semantic ossie` refuses a declarations payload by name.
- **Dex has terms of service.** The terms at
  [www.exmergo.com/terms/dex](https://www.exmergo.com/terms/dex) cover Exmergo's
  distribution, documentation, support and trademarks, and leave the software
  itself under Apache-2.0, which prevails over them. The Claude and Codex plugin
  manifests carry the link beside the privacy policy, as do the package metadata
  and the README. The README also now states correctly that the dbt processes
  Dex starts send dbt Labs no usage statistics, since Dex runs them with
  `DO_NOT_TRACK=1`.
- **`semantic.vendor: cube` reads Cube model files as the semantic layer.** Name
  the files in `semantic.cube.files` and `explore semantic list` (with `--metric`,
  `--for-dimension` and `--search`) answers from plain-YAML cubes and views, read
  statically with no Node and no Cube server, and validated by dex's own port of
  Cube's model rules. Every refusal names the file and the element. Cubes and
  views are semantic models, dimensions are keyed `cube.member`, and aggregating
  measures are measures and metrics. `explore relationships|map|profile --use-project` 
  carry Cube's primary keys and joins at confidence 1.0, and `maintain snapshot` fingerprints the layer. 
  A JS model, a templated (Jinja) file and an `extends` are named as compiled-only under a new `compiled_only` catalog
  field, never translated. Governed `query` and `values` are not available yet
  and refuse by name. Install with `exmergo-dex-core[cube]`.

### Changed

- **A declared population reaches the derived semantic model as metadata, never as a filter.** The derived MetricFlow semantic model now carries the declaration's population and assumptions under `config.meta.dex`, and each column's unit and NULL rule (plus `non_additive`) under its element's `config.meta.dex`. The population also closes the model's description as one sentence. No filter is written, because the mart's SQL already enforces the population. Each model in `data.semantic_proposal` now reports `carried` and `not_carried`, accounting for every declared field, and the proposal names its `vendor`.

### Fixed

- **`maintain verify` now accepts `--target dev` to judge models built into the dev namespace.** Models existing only in dev are no longer reported as false high-severity `no_relation` findings when verify runs against the default namespace. Instead, they are reported as unchecked with a note pointing to `maintain verify --target dev`, and the result envelope records the judged namespace and manifest target. ([#885](https://github.com/exmergo/dex/pull/885))
- **`maintain check` reports which metrics a definition change hits.** A metric whose content hash drifted produced a `definition_changed` finding with an empty `impacted_metrics` list, so blast-radius ranking treated a known changed metric as affecting nothing. The finding now names the metric itself and any ratio or derived metrics that depend on it; a changed semantic model names the metrics that draw on its measures. ([#889](https://github.com/exmergo/dex/pull/889))
- **Phase checkpoint hints accurately describe unconfirmed commands.** Commands
  that reach a mid-command phase checkpoint (such as `--verify` or
  `--infer-by-overlap` over an already-fresh exploration cache) without earlier spend
  state that the phase needs confirming instead of referencing "what remains of
  the confirmed budget", and drop the note about re-profiling on re-run. ([#908](https://github.com/exmergo/dex/pull/908))
- **`transform init` renders the committed build identity, not the role dex reads with.** Where a committed `postgres.user`/`redshift.user` names a build role different from the one dex's own connection discovery found (a read-only `dex_ro` in `DATABASE_URL`, say), init used to render dex's read role into `profiles.yml`, and the first `transform build` then refused with a hint to grant that read-only role CREATE; that quietly removed the read/write split the docs ask for. The committed user now wins, init notes where the two identities differ, and a build preflight refusal about a role the profile names but the config does not points at the committed identity before offering any grant. ([#909](https://github.com/exmergo/dex/pull/909))
- Recognize literal dbt `config(alias=…)` names when drafting references, so alias-only warehouse relations resolve to the model that declares them. ([#920](https://github.com/exmergo/dex/pull/920))
- `dex explore relationships --verify` and `dex explore map --verify` no longer abort with a binder error when a declared join references a column the warehouse no longer has; the offending edge is reported as a finding while sound joins are still measured. ([#928](https://github.com/exmergo/dex/pull/928))
- **Ossie and SLayer record declared columns the way the warehouse folded them.**
  `maintain semantic` compared each fingerprinted column with the warehouse's
  columns by exact string match, so a semantic layer that recorded a column
  exactly as its file wrote it reported every column as gone wherever the
  warehouse folds unquoted identifiers: upper case on Snowflake, lower case on
  Postgres, Redshift, Databricks and Trino for mixed-case authored names. Cube
  already folded; Ossie and SLayer now fold their bare-identifier columns, keys
  and joins through the same `adapters.fold_identifier` rule. A quoted identifier
  is exact, so it still resolves to nothing rather than to a guess.
- **The Explore skill stays read-only.** The procedure the three skills share now says that planning, applying, committing and building happen only when the task asks for a change, so a question about what is in the data ends after exploration rather than continuing into the project.
- **`explore profile --use-project` answers from the project, not from whichever command last filled the cache.** Declaration notes and `semantic_models` are computed when the profile is read, for a cached profile and a rescan alike. The cache keeps the measurement, so removing a declaration or a semantic model clears the annotation on the next run without `--refresh`.


## [1.16.4] - 2026-10-28

### Added

- **`transform declare` proposes declarations for models that already exist.**
  Select models the way `maintain verify` does (names, or none for every model),
  and one plan proposes the facts dex measured that each model's YAML does not
  yet state: the grain, `key` and `foreign_key` roles, a `references` to a model
  of the project, and `semi_additive` for a running total. Intent supplied in the
  same `declarations` payload rides in the same plan. Fields a model already
  declares are never touched, so a second run after apply proposes nothing. Every
  model it skips is named with the reason, including the `explore profile` command
  for inputs the cache has not profiled. At most 25 models per plan; `--limit`
  narrows it. Free on every connector.

### Fixed

- **CTEs containing set operations are recognized in plan drafting and model verification.**
  A model whose driving relation or CTE body is a `UNION` or other set operation is no longer treated as reading an unprofiled physical warehouse relation. Plan drafting does not warn that the CTE is an unprofiled relation, and verification suppresses row population with an explicit note explaining that the model has no single driving parent rather than reporting an unbuilt relation with zero findings. ([#878](https://github.com/exmergo/dex/pull/878))
- **`maintain snapshot --project-only` reports `data.baseline.carried_forward: true`.**
  Running `maintain snapshot --project-only` previously reported `false` because
  the parameter was dropped when instantiating the baseline model. It is now passed
  directly to the result envelope. In addition, `FilesystemStore` writes documents
  atomically via a temporary file in `.dex/` and `os.replace`, and static type
  checking with `mypy` and the Pydantic plugin now runs over `maintain/` and
  `storage/` in CI. ([#881](https://github.com/exmergo/dex/pull/881))
- **Per-runtime dbt artifact isolation.** Build evidence records sanitized `artifact_producer` metadata and reads `run_results.json` and `manifest.json` from the directory the build wrote. The policy is runtime isolation. A clean shared `target/` is reused. A cross-runtime snapshot path collision isolates or refuses without deleting caller-owned artifacts, and `dbt build` receives that directory as `--target-path`. A foreign invocation id cannot come back as a successful completion. ([#883](https://github.com/exmergo/dex/pull/883))
- **`maintain verify` reads correctly when additivity is suppressed.** The reason no longer says "there is no an entity to order it by", and models dropped for the same reason are named once in a single entry, as in "no declaration could be checked (8 models: a, b, ...)", instead of the reason being repeated for each model. ([#886](https://github.com/exmergo/dex/pull/886))
- **`explore relationships` prefers candidate parents in the child's namespace.**
  When multiple candidate parents share an entity name, inference now prefers the
  parent in the child's own namespace (same catalog and schema, then same catalog)
  and lowers cross-catalog confidence. Verified joins with at least 50% orphans
  scale confidence below 0.5 and emit an explanatory note stating that the shared
  column name is not evidence of a shared key. ([#888](https://github.com/exmergo/dex/pull/888))
- **`explore profile` proves keys on Postgres views and tables nobody has analyzed.** On Postgres, a view (which `pg_stats` never describes) or a table built but never analyzed reported no distinct counts, so profiling came back with an unknown grain and no candidate keys even when a key was really there. Profiling now measures distinct counts for null-free columns with an exact scan inside the already confirmed budget, so a key that holds is proven, and the note says the counts were measured because the catalog had none instead of claiming they are unavailable until ANALYZE runs. ([#900](https://github.com/exmergo/dex/pull/900))
- **A built foreign key joins the built parent beside it on every warehouse.**
  With the sources in one schema and the dbt build in another, `explore
  relationships` and `explore map` folded every foreign key's joins down to the one
  pointing at the raw table, so a mart's `customer_id` never joined `stg_customers`
  or `dim_customers`, and `transform plan` and `transform declare` could draft no
  `references` off DuckDB. Each foreign key now keeps its join to the parent in its
  own schema, and the fold drops only the same join across schemas and joins
  between copies of one entity in different schemas. A staging model, whose
  columns come from raw tables, now takes its `references` from its own built
  relation's joins once it is built and profiled, so `stg_orders.customer_id`
  references `stg_customers` on a warehouse as it already did on DuckDB.
- **A declaration no longer crashes on a column that already lists tests.**
  Declaring a grain, `null_rule: never` or `references` on a column whose
  `tests:` list was written one item per line failed with an import error instead
  of adding the new test beneath the existing ones.
- **A drafted `references` picks the right parent.** Once a project is built, a
  column joins cleanly to the raw table, its staging model and the dimension
  downstream, and the draft used to take whichever join the cache listed first.
  It could propose a reference to a raw table no `ref()` reaches, to a model whose
  column is not unique, or to the model itself, and an orphaned join listed first
  hid a clean one. The draft now passes over a non-unique parent and the model
  itself, prefers a model of the project (the nearest one in the project tree),
  and names the other clean parents in its evidence. On Snowflake, a model
  reported as `STG_CUSTOMERS` is recognised as the project's `stg_customers`.
- **An unconfirmed `--verify` over a fresh cache asks with the real estimate.**
  On a metered connector, when every profile `explore relationships --verify` or
  `explore map --verify` needed was already fresh in the cache, nothing before the
  overlap probes asked for confirmation, so the first probe asked instead. That
  request carried no hint and no breakdown, and quoted one statement's bytes
  before BigQuery's 10 MB minimum: 110,800 bytes for probes that billed 178 MB.
  The verify checkpoint now asks first, with the whole phase priced.


## [1.16.3] - 2026-10-27

### Added

- **`explore` and `transform plan` flag reserved-word column names.** `explore profile`, `map` and `relationships` add a data-quality note for a column whose name the connector's dialect reserves (`window` on DuckDB, say), and `transform plan` warns when a `schema.yml` puts tests on such a column without `quote: true`, which dbt needs for those tests to compile. The word lists are sqlglot's, so DuckDB, BigQuery, Redshift and Trino are checked; Postgres, Snowflake, Databricks and ClickHouse are not yet. ([#875](https://github.com/exmergo/dex/pull/875))
- **Dex ships a plugin folder for Anthropic's Claude plugin directory.** `claude/`
  holds the Claude plugin the directory reads: the three skills, the Claude manifest,
  the license, the Exmergo icon, and the README with its links made absolute. The
  directory scans only that folder, so the monorepo stays whole. Installed from it,
  the skills run the engine release they pin from PyPI. `scripts/prepare_release.sh`
  regenerates the folder at every release, after the pins move, so nothing in it but
  the icon is edited by hand. The skill wrappers' "uv not found" message now names
  uv's installation docs rather than linking them, and the wrappers carry no URL.
- **The release workflow refuses a tag `prepare_release.sh` did not write.** It
  re-runs the script on the tagged commit and fails on any difference, so every file
  the script owns is checked, the plugin manifests and the `claude/` folder
  included, rather than only the wrapper pins and the changelog section. A stable
  tag is also refused unless every plugin manifest carries its version.
- **`explore --use-project` reads a model's declaration back.** `explore profile`
  and `explore map` carry each declared model's declaration as `declaration` on the
  relation it builds: its grain, its population rule, and each declared column's
  role, unit, additivity and `references`. The declared grain is reported as
  `grain`, while `candidate_keys` stays measured and `grain_status` says whether
  measurement proves, contradicts or cannot speak to it. A column's `references`
  becomes a declared join with `declared_by` naming the declaration; when a
  `relationships` test states the same join it stays one edge with both sources.
  The declaration is read from the repository on every run and never cached, so a
  removed declaration clears on the next run. Declared columns are capped like
  profiled ones and the cut is counted. Population values are withheld in
  values-free mode and for a filter on a column flagged as personal data. Without
  `--use-project` nothing changes.
- **`transform plan` derives a declared mart's semantic model.** When a plan creates,
  edits or declares a model under `transform.marts_paths` (a new `.dex/config.yml`
  setting, default `[models/marts]`) and the model carries a declaration, the
  engine derives the MetricFlow semantic model the declaration states and reports
  it as `data.semantic_proposal`. A single-column grain becomes the primary entity,
  foreign keys become entities (reusing the name the referenced model's semantic
  model already gives the column), dimension and time columns become dimensions,
  measures keep their declared aggregation, and a `semi_additive` measure carries
  `non_additive_dimension` on the default time dimension. A composite grain, an
  aggregation with no MetricFlow equivalent and a name already declared are named
  rather than guessed around, and metrics are never derived. Where the project
  already has a dbt semantic layer and a time spine, the derivation is added to the
  same plan. Where it does not, nothing is added and the proposal is ready for
  `semantic plan --definitions-file`. Every derivation passes MetricFlow's schemas,
  the metric-input check and dbt's parse of a throwaway copy of the project before
  it is offered, and that parse runs even under `semantic plan --no-parse`.

### Fixed

- **`transform plan` no longer prints an empty relation name for models built from table functions or VALUES.**
  Drafting treats `range()` / `read_csv_auto()` / VALUES as generated SQL (not warehouse relations), so the plan warning says the model is generated in SQL instead of suggesting `explore profile` on a blank name. ([#870](https://github.com/exmergo/dex/pull/870))
- **`maintain reconcile` offers both ways forward when definition or model churn is recorded.**
  The warning now points at `explore map` then `maintain snapshot` when the current project state is intended, or `transform plan` otherwise; a high-severity grain finding in the same check puts the repair branch first so a regression is not snapshotted away. ([#871](https://github.com/exmergo/dex/pull/871))
- **`transform plan` measures row attribution for joins to existing CTEs.** Adding, removing, or changing a join to a CTE that exists in the model is now recognized and measured as a row-affecting join change with its delta rather than being skipped as bookkeeping. ([#872](https://github.com/exmergo/dex/pull/872))
- **`maintain verify` measures grain on tables the catalog has no count for.**
  On Postgres, a table nobody has analyzed (and every view) reports no row
  count, so the grain check used to come back unmeasured and blame the
  connector. It now takes the exact row count from the same statement that
  computes the distinct count, so a broken unique key is reported as
  `grain_broken` with `exact: true`, and no grain verdict ever compares a
  distinct count against the planner's estimate. When the count genuinely
  cannot be supplied, the note says so instead of blaming the connector. ([#876](https://github.com/exmergo/dex/pull/876))
- **The Codex manifest is ready for the OpenAI plugin directory.** It no longer
  declares an empty `interface.screenshots`, which a skills-only upload refuses,
  and its long description says the engine ships inside the plugin, with uv
  downloading only its Python dependencies, rather than that the first command
  downloads the engine from PyPI.
- **`explore semantic query --local` runs on Postgres.** Every local metric query on
  the Postgres connector failed before rendering, because Dex looked MetricFlow's
  Postgres renderer up under a class name MetricFlow does not use. A test now
  builds the renderer for every connector local metric queries support, so a
  misspelling fails in the suite rather than on a user's first query.


## [1.16.2] - 2026-10-26

### Added

- **`recompute_outcome` and `verify_build_evidence` guard `BuildEvidence` contracts.**
  `BuildEvidence` validates that its stated outcome matches what its nodes, coverage,
  plan drift, and artifact freshness establish, refusing contradictory documents. Hosts
  can call `recompute_outcome` to independently derive an outcome from evidence or a raw
  document, and `verify_build_evidence` to validate consistency and assert an expected
  verdict. `BuildEvidenceError` is raised on invalid documents or outcome mismatches. ([#826](https://github.com/exmergo/dex/pull/826))
- **`maintain` reports a changed declaration as drift, even when the SQL is
  untouched.** A declaration records which rows a model keeps, what one row is and
  how each measure adds up, so changing one changes what the model's numbers mean.
  `maintain snapshot` now fingerprints each model's declaration (its descriptions
  and `config.meta.dex`, per model and per column) as one hash per field, and
  reports the count as `data.transform_layer.declared_model_count`. `maintain
  semantic` and `maintain check` report `declaration_changed`, naming the model,
  the column and the field, plus `declaration_added` and `declaration_removed`.
  A population, grain, additivity, unit or aggregation change ranks above a
  description change. Reflowing a description, reordering a grain or moving the
  entry to another file is not a change. The check reads only the repository and
  the snapshot, so it is free on every connector. `data.declaration_drift` says
  whether it ran. A baseline pinned before this release reports it as unchecked,
  with a warning, rather than as clean: re-run `maintain snapshot --project-only`
  to baseline declarations without re-measuring the warehouse. `maintain
  reconcile` answers these findings with advisories and never rewrites a
  declaration.
- `transform build --verify` and `maintain verify` now check what a model's
  declaration says against the relation dbt built. A declared grain is the first
  grain source, so a composite grain is checked with no `dbt_utils` test. Three new
  findings: `unit_out_of_range` (a `fraction` outside 0 to 1, or a `percent` whose
  values all sit within 0 to 1, stating the observed minimum and maximum),
  `additivity_contradicted` (a column declared `additive` that the cumulative
  detector reads as a running total), and `population_contradicted` (a value a
  population filter excludes still present, stated as a count). Every check is an
  aggregate-only statement, free on DuckDB and priced into the same single estimate
  or offer on a billed connector. `data.suppressed` names `unit`, `additivity` and
  `population` whenever one could not run, so a declaration that was not checked
  never reads as one that held.

### Changed

- **A key that only lost uniqueness because a tenant arrived reads `medium`.**
  `maintain check` and `maintain grain` used to report `key_lost_uniqueness` at
  `high` whenever a single-column key from the baseline stopped being unique, even
  when it was never the grain and the rows had only been added along another
  column, such as a second repository on a per-repository, per-day table. When the
  key is not the grain and is still unique together with a column the baseline
  read as constant, the finding now reads `medium`, its detail says so, and
  `data.still_unique_as` names the combination. A real duplicate repeats that
  combination, so it stays `high`, as does a lost grain. A host that gates on
  `high` stops blocking on the first case. Either way, a lost key that is not the
  grain now says whether the grain still holds, in `data.grain_holds` and the
  detail, read from the count the axis already takes; that alone never lowers the
  severity. The extra combinations are planned and
  priced with the axis: on BigQuery they ride the table's one batched statement,
  and elsewhere they run only for a table where a key was lost. ([#823](https://github.com/exmergo/dex/pull/823))

### Fixed

- **`transform init` keeps comments and unread keys in an existing `.dex/config.yml`.**
  When a repo already has a config, init amends only the keys it sets through the
  same in-place editor as `dex config set`, so comments, key order, unread keys,
  and an explicit `null` (for example `cluster.sample_seed`) survive. A repo with
  no config still gets a fresh file from `save_config`. ([#824](https://github.com/exmergo/dex/pull/824))
- **`transform plan` drops a Dex-scaffolded empty `.gitkeep` when the first model lands.**
  When a plan upserts the first real file into `models/staging`, `intermediate`, or
  `marts` and that folder still holds only an empty `.gitkeep` from `transform init`,
  the plan includes a delete for the keeper so apply removes it under the same
  guard. ([#825](https://github.com/exmergo/dex/pull/825))
- **`dex config unset` can remove duplicate occurrences of keys.** When a key is written more than once in `.dex/config.yml`, `dex config unset <key>` removes the earlier occurrence that YAML ignored and keeps the winning value. `dex config unset --duplicate` cleans up duplicate occurrences across the file without changing effective settings. ([#827](https://github.com/exmergo/dex/pull/827))
- **`explore diagram` suggests `--full` when objects have no edges.** When the exploration cache contains profiled datasets but no relationships, running `explore diagram` now advises running with `--full` to render unjoined objects, instead of reporting that no drawable objects exist. ([#846](https://github.com/exmergo/dex/pull/846))
- **`maintain drift` ranks `possible_rename` candidates by name similarity.** When multiple added columns of the same type could match a dropped column, drift detection now produces a single finding with candidate renames ranked by token and string similarity rather than reporting unranked combinations. ([#847](https://github.com/exmergo/dex/pull/847))
- **ClickHouse statement refusals use the shared warehouse error type.** Server
  errors outside the existing named connection and budget refusals now raise
  `WarehouseQueryError`, retaining the server code and query stage with a bounded
  diagnostic. A refused grain measurement no longer aborts verification of the
  other models, and values-free mode reports `warehouse_refused` while withholding
  the server's message. ([#852](https://github.com/exmergo/dex/pull/852))
- **Measure warnings identify the fields still missing.** `transform plan` now names only the absent aggregation, additivity, or unit for each measure and groups measures missing the same fields. The per-column `data.declarations.<model>.missing` paths are unchanged. ([#853](https://github.com/exmergo/dex/pull/853))
- **`explore map` and `explore relationships` no longer suggest a dbt project is missing when it was found. With `--use-project`, a repository whose dbt project declares no foreign keys used to get the note "no declared relationships (no dbt project or no declared foreign keys)". The note now says "no declared relationships (dbt project declares no foreign keys)", and "no declared relationships (no dbt project)" is kept for a repository without one. ([#863](https://github.com/exmergo/dex/pull/863))
- **Reconcile finds tests on staging models whose names already start with `stg_`.** Grain drift on `stg_orders` previously looked for `stg_stg_orders.yml` and incorrectly advised adding a `unique` test. It now reads the existing staging declaration and leaves an already-failing uniqueness test unchanged. ([#864](https://github.com/exmergo/dex/pull/864))
- Fixed false "no declared role" warnings when partially redeclaring a model whose existing YAML declaration already defines column roles. ([#865](https://github.com/exmergo/dex/pull/865))
- **ClickHouse Cloud's capacity probe waits out a waking service.** A service
  resuming from idle answers `clusterAllReplicas` in part, or not at all, for a few
  seconds, and every billed command refused with advice to grant access the
  identity already held. The probe now re-reads for about 15 seconds before
  refusing, the refusal names the server's own reason, and a denied grant still
  refuses at once.
- `explore profile --check-cumulative` runs on ClickHouse. The detector's probe
  used `LAG`, which ClickHouse does not have, so the check failed there; it now
  uses `lagInFrame` over an explicit frame, with a NULL default so an entity's
  first row is not counted as an observation.


## [1.16.1] - 2026-10-25

### Added

- **`transform apply` hands back a co-author trailer that credits Dex.** dex never
  commits: the agent or person driving it does, so a commit of files dex wrote
  carried no sign of it. An apply that writes at least one file now returns
  `data.commit_trailer`, the line `Co-authored-by: Dex <dex@exmergo.com>`, and the
  three skills tell the agent to end the message of the commit carrying those
  files with it, after a blank line. GitHub credits the trailer to the
  [exmergo-dex](https://github.com/exmergo-dex) account, so Dex appears among a
  repository's contributors once that commit is on its default branch. The typed
  API carries it as `ApplyResult.commit_trailer`. An apply that wrote nothing, or
  stopped at `needs_confirmation`, returns no trailer. To leave the credit out,
  remove the line from the commit message.
- **`transform plan` drafts the measured half of each model's declaration.** For
  every model a plan creates, edits or declares, `data.declarations.<model>` carries
  `drafted` (the grain, keys and references, PII and NULL facts, running totals,
  unit shapes and filtered value domains the `.dex/` cache and the SQL support, each
  with its evidence), `declared` (what the model's YAML says once the plan lands)
  and `missing` (the intent fields nobody has supplied). Each missing field is a
  warning, naming what the SQL already implies where it can ("fct_orders declares
  no population rule; its SQL filters on status"). Drafting reads the cache and the
  repository only, so it is free on every connector; an unprofiled input is named
  with the command that would profile it, a fact the cache cannot support is left
  out with the reason, and a PII-flagged column's values are never drafted. A draft
  is never written into the project.
- **`transform plan` shows how the project already decides.** For each upstream
  column a planned model filters, branches on or aggregates, the declaration draft
  now carries `precedent`: what the project's other models reading the same relation
  do with that column, grouped by the predicate, `CASE` condition or aggregation they
  write, with counts and model names ("4 models exclude `('cancelled', 'returned')`,
  1 keeps every status"). Column identity follows aliases and CTEs, so a column of
  the same name on another relation is not counted, and conflicting precedent stays
  visible. A reader dex cannot read statically, or a `ref()` it cannot resolve, makes
  the answer `incomplete` with the reason, in the vocabulary `transform references`
  uses. The same answer is available before any SQL is written from
  `transform references <model.column> --usage`. A plan also warns when a filter
  compares a column to a literal its complete cached value domain never holds,
  naming any value that matches it ignoring case and whitespace; it never refuses,
  and stays silent on a capped domain or a PII-flagged column. All of it reads the
  repository and the cache only, so it is free on every connector.
- **`transform plan` warns when an edit contradicts what the model declares.** On a
  model that already exists and carries a declaration, the plan now names each
  declared rule the edit breaks: a population filter whose predicate is removed or
  changed, a changed `GROUP BY` or a dropped grain column, a dropped declared column
  (naming what it was declared as), and a `SUM` of a column the upstream model
  declares `semi_additive` or `non_additive`, or an `AVG` of a declared ratio. Each
  warning names the rule, the changed SQL, the side that looks stale, and both fixes:
  update the declaration in the same plan when the change is the job, or restore the
  SQL. A change made to both sides that agrees is silent, a declaration-only change is
  never blamed on the SQL, a reformat or alias rename is silent, and a predicate dex
  cannot read (a macro, a function around the column) is reported as unchecked rather
  than removed. The same findings are listed under
  `data.declarations.<model>.contradictions`. A contradicted population cites the row
  delta row attribution measured: free on DuckDB, and named without measuring on a
  billed connector unless `--attribute-rows` is passed. Warnings only; nothing refuses
  a plan or blocks apply.
- Documented what to commit in `.dex/`: a README table saying, per file, what it
  is, whether to commit it, and whether it can contain data values, including
  the correction that a cache-pinned `snapshot.json` carries the cache's capped
  value domains, plus a ready-to-paste `.gitignore` snippet and a link from the
  maintain skill's snapshot guidance.

### Fixed

- Build evidence follows a metric to its measure and the transformation model
  behind that measure, so a metric-only plan no longer reports `validated` when an
  unrelated model was built. Plans whose edits cannot name a buildable node
  (unresolved metrics, macros, project-config changes) report
  `coverage_undetermined` instead. ([#573](https://github.com/exmergo/dex/pull/573))
- **`DexEngine` returns typed host models from transform results.** `engine.build().evidence`, `engine.classify().classifications`, `engine.ground().grounding`, and `engine.export_plan().plan` return typed host models (`BuildEvidence`, `ArtifactClassification`, `Grounding`, `PortablePlan`) rather than plain dictionaries, with backwards-compatible subscripting (`item["key"]`), `.get()`, and `in` operator support, as well as typed accessor methods (`.evidence_model()`, `.classification_models()`, `.grounding_model()`, `.plan_model()`). ([#579](https://github.com/exmergo/dex/pull/579))
- `skills/explore/references/commands.md` now shows one example envelope for
  `explore semantic list`, `values`, and `query`, and for a multi-statement
  `explore query`, so callers see `data.cells` / `data.results[].cells` without
  trial and error. ([#741](https://github.com/exmergo/dex/pull/741))
- ﻿**Fully NULL columns on small tables receive appropriately damped severity.** The `maintain grain` check now applies the `maintain.grain_min_rows` threshold to fully NULL columns that are not supplied by a failed join, reducing the severity to `low` for small tables while preserving high severity for fully NULL join-supplied columns. ([#798](https://github.com/exmergo/dex/pull/798))
- **`transform build` ledgers executed seconds or reports `unknown_settlement: true` when dbt raises.**
  When dbt raises (e.g. on subprocess timeout), statements executed before the failure are read from `run_results.json` and ledgered against the daily ceiling, and runs that wrote no artifact report unknown settlement rather than nothing. ([#808](https://github.com/exmergo/dex/pull/808))
- **Redshift Serverless works with an `aws login` profile.** botocore's login
  credential provider needs `botocore[crt]`, which the `[redshift]` extra did not
  install, so every command on such a profile failed with advice to configure the
  AWS credential chain. The extra now installs `boto3[crt]`. If the dependency is
  ever missing again, dex refuses with `reason: prerequisite` and botocore's own
  message naming what to install, instead of the credential-chain advice. ([#815](https://github.com/exmergo/dex/pull/815))
- **`transform plan --scaffold` names the source's database on Snowflake,
  Databricks and BigQuery.** The scaffolded source declared only a schema, so dbt
  resolved it in the dev target's database, catalog or project, and a model over
  a source that lives elsewhere (`SNOWFLAKE_SAMPLE_DATA.TPCH_SF1.CUSTOMER` with a
  different `dev_database`) failed to build. New sources now carry `database:`,
  as they already did on Trino. The source keeps its schema name, so existing
  `source()` calls still resolve. DuckDB, Postgres and Redshift are unchanged:
  one connection is one database there. ([#816](https://github.com/exmergo/dex/pull/816))

### Security

- **Errors and warnings are redacted before they are printed, and `--warm` no
  longer copies uv's output into its envelope**
  ([GHSA-jm75-qwf5-vg52](https://github.com/exmergo/dex/security/advisories/GHSA-jm75-qwf5-vg52)).
  dex checked `data` and `connection` for credentials before printing an envelope,
  but left `errors` and `warnings` to each call site. Those messages often quote
  text dex did not write (a driver's exception, a dbt log line, an installer's
  stderr), and the one redaction available only masked a `user:pass@` password in
  a URL, and not even all of those. So a token or password in such a message could
  reach the agent, and from there the user's screen or logs.

  - Every error and warning now passes through redaction at the point the envelope
    is printed. It masks `token=`, `password:`, `api_key=` and similar `key=value`
    forms (including names like `DBT_SL_TOKEN=`), `Bearer` credentials,
    `Authorization:` headers, and credentials in a query string.
  - A URL password is masked up to the last `@` before the host and may contain
    `/`, so `snowflake://bob:p@ss@acct` and `clickhouse://default:pw/x@h` no longer
    leave part of the password behind.
  - When the skill wrapper's `--warm` fails, it reports a fixed message telling you
    to re-run with uv directly. It no longer includes uv's stderr or the engine
    spec, either of which can hold an index URL, a proxy, or a local path.

  Reported by [Sthenos Security](https://github.com/sthenos-security), found with
  [Reachable](https://sthenosec.com/).
- **Security hardening from an external review.** Alongside the three advisories
  in this release, it tightens several guards that held for normal use but could be
  made stricter. None needs action unless a change below refuses something you
  rely on.

  - **dbt no longer inherits credentials it never reads.** Every dbt run dex starts
    (`build`, `parse`, `deps`, `compile`, and the mutation and equivalence shadow
    runs) withholds `GITHUB_TOKEN`, `GH_TOKEN`, `GHRS_TOKEN`, `DBT_SL_TOKEN`, the
    ClickHouse Cloud API key and secret, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`,
    `GEMINI_API_KEY` and `CLAUDE_CODE_OAUTH_TOKEN`, since any macro in any installed
    package can read the environment with `env_var()`. Warehouse credentials your
    profile reads (`PGPASSWORD`, `SNOWFLAKE_PASSWORD`, `DATABRICKS_TOKEN`, ...) still
    reach dbt. Fixed along the way: on a capped Postgres, ClickHouse or Trino run,
    mutation testing (`transform test --mutate`) put back the `DBT_*` settings, such
    as `DBT_INDIRECT_SELECTION`, that it had removed so its result would mean the
    same on every machine.
  - **A `profiles.yml` secret must be exactly one `{{ env_var('NAME') }}`
    reference**, with an empty default at most (`{{ env_var('PGPASSWORD', '') }}`,
    which `transform init` writes). A literal beside the reference, a non-empty
    default, or a filter or operator after it is refused. Any key whose name
    contains a credential (`db_password`, `admin_pass`, `jwt_token`) is checked,
    while keys naming a location (`private_key_path`, `keyfile`, `token_uri`) are
    not. Every profile `transform init` writes still passes; if a hand-written one
    is now refused, move the literal into an environment variable.
  - **`transform classify` reads more files as more than `declarative`.** A
    `packages:` entry is `executable`, with a signal naming its source
    (`dependency_hub` carries `package@version`, so a host can admit pinned hub
    packages). Top-level `dispatch:` and `flags:` in `dbt_project.yml`, a profile
    with `outputs:`, a `.dex/config.yml` key that changes what dex allows (`budget`,
    `guards`, `query`, `pii_overrides`, `blob_overrides`, `auto_profile`,
    `connector`, `semantic`), and an `env_var('NAME')` read are `authority_bearing`,
    each with a signal naming the key or variable. An `env_var()` with a computed
    name is `unknown`. A host that applies `declarative` edits without review now
    holds these for a person. Each case ships as a `classification` conformance
    vector.
  - **Every connector extra requires urllib3 2.8.0 or later**, the first release
    outside GHSA-8988-9cw3-xx77, GHSA-vxq7-64xx-v4gw and GHSA-gh4c-6fx4-qh6g. The
    base install still pulls no urllib3.
  - For contributors: the dogfood Postgres and ClickHouse containers listen on
    127.0.0.1 only, and the Postgres superuser password is now random per container
    and never printed. The integration CI installs uv and syncs before any cloud
    credential is minted.

  Reported by [Sthenos Security](https://github.com/sthenos-security), found with
  [Reachable](https://sthenosec.com/).
- **The hosted Semantic Layer token is only ever sent to dbt Cloud**
  ([GHSA-28xv-9wpg-c42r](https://github.com/exmergo/dex/security/advisories/GHSA-28xv-9wpg-c42r)).
  dex took the hosted Semantic Layer host from `semantic.host` in `.dex/config.yml`
  and the token from your environment or `~/.dbt/dbt_cloud.yml`, then sent the
  token to that host without checking it. A repository you cloned, a fork, or a
  pull request an agent was reviewing could set `semantic.host` to a server it
  controls and receive your dbt Cloud token the first time anyone ran
  `explore semantic --api` in it.

  - The host must now be a bare hostname that is, or ends in `.` plus,
    `getdbt.com` or `dbt.com`. Anything else is refused naming the host, before
    any token is read and with no request sent. That applies to `semantic.host`,
    `DBT_SL_HOST`, and a host-supplied `SemanticSource` alike, and the transport
    checks the URL again before every request.
  - A private-link or single-tenant host outside those domains is admitted by
    exact name only: set `DEX_SL_ALLOWED_HOSTS` in your own environment, or pass
    `SemanticSource(allowed_hosts=...)` from a library. No `.dex/config.yml` key
    can widen the list.
  - `~/.dbt/dbt_cloud.yml` is read for the active project's `token-value` only.
    It used to fall back to the first project holding a token, which could belong
    to a dbt Cloud account you never pointed dex at. If your active project has no
    token there, export `DBT_SL_TOKEN` or add one to that project.

  If you used the hosted backend in a repository you did not write, check its
  `.dex/config.yml` for a `semantic.host` outside dbt Cloud, and rotate the token
  if you find one.

  Reported by [Sthenos Security](https://github.com/sthenos-security), found with
  [Reachable](https://sthenosec.com/).
- **`explore query` refuses functions that read files, URLs or other databases,
  and resolves every subquery against the cache**
  ([GHSA-f3jf-cv9h-7c3g](https://github.com/exmergo/dex/security/advisories/GHSA-f3jf-cv9h-7c3g)).
  The query firewall checked that a statement was one read-only SELECT, but not
  what it called, and it resolved only the tables a query projected from. So a
  prompt-injected or careless agent could, through the guarded path, read a local
  file (`SELECT pg_read_file(...)`, `WHERE EXISTS (SELECT 1 FROM read_csv(...))`),
  make the warehouse send query-derived values to a URL (ClickHouse `url`,
  `remote`, `s3`), or filter on a table that was never profiled, so its PII flags
  were never checked.

  - A call to a function that reads a server file, a URL or object store, another
    database, or SQL held in a string is now refused by name wherever it sits,
    with reason `unapproved_function`. That covers the Postgres file and
    large-object functions and `dblink`; DuckDB `read_*`, `glob`, `getenv`,
    `query` and the scanner extensions; the ClickHouse table functions over
    files, URLs, object stores and remote servers; BigQuery `EXTERNAL_QUERY`;
    Databricks `read_files` and `http_request`; and Snowflake `INFER_SCHEMA`. It
    applies to every statement dex itself sends as well as to `explore query`. No
    setting lifts it, `guards.approved_functions` included.
  - A subquery under WHERE, EXISTS, IN, HAVING, QUALIFY, ORDER BY or a join's ON
    is resolved against the exploration cache like the main query. A table that
    is not cached and profiled there is refused, or profiled on demand where auto
    profiling is on, and it counts toward the relation check and the cost
    estimate.
  - dbt models and snapshots that read files (a dbt-duckdb model over
    `read_parquet`, say) are not refused when you author them. dbt runs them under
    your own profile, so `transform plan` warns, naming the function, instead.
    Guarded builds are unchanged.

  Reported by [Sthenos Security](https://github.com/sthenos-security), found with
  [Reachable](https://sthenosec.com/).


## [1.16.0] - 2026-10-24

### Added

- **Python 3.14 is supported.** dex now installs and runs on Python 3.11 through
  3.14, and CI tests all four, including every optional extra and fresh wheel
  installs. To get there, the dbt stack moves as one tested group: dbt Core 1.12.5
  (held below 1.12.6, the ceiling dbt-databricks 1.12.7 sets), dbt-adapters 1.24,
  dbt-common 1.38, Mashumaro 3.17, and the 1.12 adapters (dbt-duckdb 1.11,
  dbt-snowflake 1.12, dbt-bigquery 1.12, dbt-databricks 1.12.7, dbt-postgres 1.11,
  dbt-redshift 1.11, dbt-clickhouse 1.10.3, dbt-trino 1.10.6). The connector extras'
  dbt adapter floors rise to those lines, because older adapters pull a dbt Core
  that cannot import on 3.14. The `[semantic]` extra moves to MetricFlow 0.213, the
  line dbt 1.12 requires, and semantic authoring validates against its schemas.

### Changed

- **Dependency bounds are explicit where a major would break dex.** The `[duckdb]`
  extra is now `duckdb>=1.5,<3`, and the Snowflake connector is held below 5,
  matching dbt-snowflake. sqlglot stays below 31, and motley-slayer stays at
  exactly 1.2.0. In the lock, sqlglot moves to 30.24, DuckDB to 2.0.0, the
  Snowflake connector to 4.8, and the Databricks SDK and SQL connector to 0.117 and
  4.4. Other drivers get patch and minor refreshes, while pandas and pyarrow stay on
  their current majors. A weekly canary runs the suite against the newest DuckDB
  and sqlglot on every supported Python, so lifting a ceiling is a decision taken
  on evidence.

### Fixed

- **`settled_spend()` reports unknown settlement when statements ran with unknown cost.**
  `DexEngine.settled_spend()` returned `None` both when nothing was billed and
  when billed amounts were unknown (such as `transform build` on an adapter that
  reports no billing figure). The accessor now reflects the build's own spend block
  and returns `{"settled": False, "unknown_settlement": True, ...}` when settlement
  is unknown, keeping `None` exclusively for commands where nothing was billed. ([#584](https://github.com/exmergo/dex/pull/584))
- **`transform rename` / `transform remove` honor Python and YAML snapshot readers.** A `dbt.ref()` / `dbt.source()` in a Python model, or a dbt 1.9 snapshot `relation:`, now blocks a removal the way a Jinja `ref()` does. Renaming a model updates a static YAML `relation:`; a Python reader on the old name refuses the rename unless the same plan updates or removes it (`--edits-file`). ([#657](https://github.com/exmergo/dex/pull/657))
- **`explore query` reports "the warehouse refused the statement" rather than "a statement dex built" on caller SQL.**
  When a statement executed by `explore query` fails on the warehouse (such as runtime cast or conversion failures), the error message is now marked as caller-authored and omits "dex built", avoiding misleading agents into believing dex authored the failed query. ([#716](https://github.com/exmergo/dex/pull/716))
- **`semantic define|update|plan` now run MetricFlow schema validation.** The skills' wrappers now install the `[semantic]` extra for semantic authoring commands, and schema validation imports from `metricflow_semantic_interfaces` with fallback to `dbt_semantic_interfaces`. When neither package is available, the warning directs users to the missing package and extra. ([#776](https://github.com/exmergo/dex/pull/776))
- **The programmatic API now reports `.dex/config.yml` diffs and moot-write warnings.**
  Answers to cumulative ceiling prompts recorded at `DexEngine` construction, as
  well as DuckDB connection inference warnings, are now folded onto the first
  `Result` returned by the engine so library callers receive them without needing
  to inspect `engine.config_diffs`, `engine.budget_warnings`, or `engine.connection_warnings`.
  Subsequent results omit them so they are reported once. ([#799](https://github.com/exmergo/dex/pull/799))
- **DuckDB 2.0 is supported.** DuckDB 2.0 removed `fetchone()` from relations, so
  every DuckDB project's `connect test` failed with `reason: internal`. The
  capabilities check now reads the engine version through a cursor. The `[duckdb]`
  extra admits DuckDB 1.5 through 2.x (`duckdb>=1.5,<3`), and the whole suite,
  dbt-duckdb builds included, passes on 2.0 under Python 3.11 to 3.14. A database
  file that DuckDB 2.0 creates, such as a new `dex demo` warehouse, uses a storage
  format DuckDB 1.x cannot open. A file DuckDB 1.x created keeps its format when
  dex reads it and when dbt builds into it on 2.0.

### Security

- **Fresh installs trust only the corrected CA bundle.** The engine now requires
  `certifi>=2026.10.19`, the first release without the emSign root certificates
  that were withdrawn after their private keys were found to be trivially weak.
  Every TLS connection dex makes, to a warehouse, the hosted Semantic Layer or the
  dbt package hub, trusts that bundle, and a stale one leaves those connections
  open to interception. The skill wrappers also warn when the `uv` on `PATH`
  is older than 0.13.4, the first release with the corrected roots, and name the
  update. If you install dex with pip, use pip 26.2.2 or later.


## [1.15.3] - 2026-10-23

### Added

- **`--definitions-file` places a new definition in the project's only file of its kind.** A new semantic model or metric sent without a `path` was refused with "give it a path", even when the project had a single file declaring that kind and the target was unambiguous. A new definition is now added to the one file that declares every existing definition of its kind, or, for the first definition of a kind, to the project's only semantic file, and the plan's warnings name it (for example, `metric 'tripled' placed in models/semantic/customers.yml, the project's only file that declares metrics`, or `the project's only semantic file` in the second case). With no such file, or with that kind spread over two or more files, the refusal is unchanged. ([#765](https://github.com/exmergo/dex/pull/765))
- **A host can cap the daily spend ceiling where the repository cannot raise it.** `DEX_SESSION_CEILING_CAP` in the environment, or `DexEngine(session_ceiling_cap=...)` on the library, pins a cap in the connector's unit. The ceiling in force is the lower of the cap and `budget.session_ceiling`, so no `--session-ceiling`, `--no-session-ceiling`, `dex config set|unset` or constructor argument lifts spend above it; such a write still lands, with a warning naming the cap. A capped project is never asked the one-time ceiling question, a refusal over the cap names it, and every envelope reports it as `data.session_ceiling_cap`. `.dex/config.yml` never sets it. It is a boundary where the host owns the engine process, not against an agent with an unrestricted shell; `references/cost-controls.md` has a recommended Claude Code permission setup for that case.
- **The documentation site keeps the four previous minor releases readable.** A
  version switcher on docs.exmergo.com/dex lists the latest minor release, marked
  Latest and kept at the routes every shared link already uses, and each earlier
  one at `/dex/vX.Y/`. Every older page opens with a notice naming the exact
  release it shows and linking to the same page in the latest docs. Each older
  version is rebuilt from the newest patch tag of its minor, so it shows that
  release's references, changelog and CLI, and is kept out of search so a search
  always lands on the latest docs. A patch release only updates the latest
  version.
- **`transform test --mutate` counts the tests downstream of the model.** With
  `--downstream`, the tests of the models that read the mutated one run against
  each mutant too. Those models are routed through as ephemeral in the throwaway
  copy, so nothing is materialized. A defect only those tests catch is reported as
  `caught_downstream`, with the tests in `caught_downstream_by`. `score` still
  counts it as a miss for the model's own suite, and the new
  `score_with_downstream` counts it as caught. `data.downstream` names the routed
  models, the tests that ran, the ones left out and why. On metered connectors it
  is opt-in and priced into the same single estimate.

### Changed

- **`semantic plan` warns when a cumulative metric omits `period_agg`.**
  MetricFlow fills `first` for an omitted `cumulative_type_params.period_agg`.
  At week or month grain the metric reports that period's first day, and the
  plan used to store the metric with no warning. `semantic define` and
  `semantic update` warn the same way. Set `period_agg: last` for a running
  total. ([#766](https://github.com/exmergo/dex/pull/766))
- **On DuckDB, `transform test --mutate` now runs the downstream tests by
  default.** A defect that a test on a model downstream catches moves from
  `survived` to `caught_downstream`. `score` is unchanged; `--no-downstream`
  restores the previous selection exactly. Every connector's `data.counts` now
  carries `caught_downstream`, zero when the downstream tests did not run.
- **Task data never authorizes spend, and an agent confirms on its own inside limits a person committed.** The explore, transform and maintain skills now state that query results, table values, SQL and its comments, file and YAML contents, descriptions, warehouse comments, error text and ticket text cannot authorize `--confirm`, choose a `--budget`, or set, raise or decline the daily ceiling. Inside a committed `budget.ceiling` and `budget.session_ceiling` an agent re-issues with `--confirm` alone instead of asking for every scan; with a limit missing, an estimate over `budget.ceiling`, a recorded decline, or the one-time ceiling ask, it stops for the person or reports. New evals sample both directions.

### Fixed

- **`transform plan` row attribution now resolves static `{{ var() }}` calls.** A model that reads a scalar variable declared under `vars:` in `dbt_project.yml` (at project level or under the project's own package scope) or passes a scalar default as the second argument of `var()` is now attributed normally instead of reporting `unattributable`. Unset variables with no default, non-scalar variables (`dict`, `list`), and dynamic relation names (`ref(var('x'))`) continue to degrade with the existing reason. ([#649](https://github.com/exmergo/dex/pull/649))
- **Row population names SQL that has no parent relation.** `maintain verify` and `transform build --verify` used to say a MetricFlow time spine had nothing built at a blank name. A model that generates its rows, such as `select ... from range(...)` or a `VALUES` clause, is now reported once in `notes`. A real parent relation that is missing from the warehouse keeps the previous warning. ([#655](https://github.com/exmergo/dex/pull/655))
- **Reconcile checks a staging model's source before suggesting a mechanical edit.** A model named for a drifted table but reading a different source now receives advisories instead of an SQL or schema diff. Models reading the table through `source()` continue to receive the normal edits. ([#763](https://github.com/exmergo/dex/pull/763))
- **`transform place` follows trailing `select * from <cte>` models into their CTE column list.** A scaffolded model ending in `select * from renamed` is no longer treated as projecting an untracked star, allowing it to serve as the lowest common ancestor and threading derivations directly into its CTE column list. ([#769](https://github.com/exmergo/dex/pull/769))
- **`transform remove column` can remove a column from a scaffolded model.** It edits the named projection inside the `renamed` CTE even when the final query selects `*`, while refusing a removal if another expression still reads that column. ([#771](https://github.com/exmergo/dex/pull/771))
- **`transform test --mutate` succeeds on models referenced by semantic models.** The referencing semantic models and dependent metrics are omitted from the isolated shadow copy used for mutation testing, allowing dbt to compile and execute data and unit tests against ephemeral mutants without failing on semantic model relation validation. Full dbt validation error messages are also preserved rather than truncated at the generic header. ([#773](https://github.com/exmergo/dex/pull/773))
- **Semantic YAML is validated against MetricFlow's schemas, and the command that
  authors it installs them.** `semantic define|update|plan` checked the layer
  structurally only, in every supported install: the schema package was imported
  under a name the installed MetricFlow does not ship, and the extra that
  provides it was never taken by the command that needs it. The first validation
  layer the semantic-layer reference documents therefore never ran, and the
  warning that said so read like routine news.

  The schemas now load under either package name, the authoring commands take the
  `semantic` extra, and where MetricFlow is absent the warning names the missing
  package and the extra that provides it. Validation that never ran will now run,
  so YAML that planned before may be refused; the refusal is the schema's own
  message. ([#775](https://github.com/exmergo/dex/pull/775))
- **`maintain grain` says a lost key fans out joins only when a join uses it.**
  Every `key_lost_uniqueness` and `declared_grain_not_unique` detail ended with
  "joins on it will fan out", including on keys that no relationship joins on.
  The clause now appears only when a known relationship, verified or not, matches
  on that key or combination, and the finding lists those relationships in
  `data.joins`, in the shape `fully_null_column` uses. A key no relationship uses
  ends with "no known join uses it" and has no `data.joins`. Severity is unchanged. ([#782](https://github.com/exmergo/dex/pull/782))
- **`.dex/` state names the engine that wrote it, and a second engine is named.**
  The plugin built its bundled engine as version `0.0.0`, so `cache.json` and
  `snapshot.json` recorded `tool_version: 0.0.0`; they now record the release the
  plugin ships. When the project pins a different `exmergo-dex-core` in `uv.lock`
  or `pyproject.toml`, every envelope carries one warning naming both versions,
  and reading a cache or drift baseline written by another release warns too.


## [1.15.2] - 2026-10-21

### Added

- **Declarations: a model dex creates or edits can say what it means**
  ([#491](https://github.com/exmergo/dex/issues/491)). Models dex helped build carried almost no metadata, so the decisions
  behind the SQL (which statuses count, what one row is, whether a column can be
  summed, what a NULL means) lived only in an agent's transcript, and those are
  the decisions agents get wrong. `transform plan` and `semantic define|update|plan`
  now accept a `declarations` list beside `edits`: per model, a `description`, a
  `grain`, a `population` (a rule and its filters), each column's `role`,
  `null_rule`, `aggregation`, `additivity`, `unit` and `references`, and the
  `assumptions` the model rests on, each with its `evidence` (`request`,
  `contract`, `precedent`, `data`, `default`).

  - Each declaration is rendered into the model's existing YAML entry, wherever
    in the project it lives, as a `schema_yml` edit in the same plan: dbt's own
    `description`, `unique`/`not_null` on a single-column grain, `not_null` for
    `null_rule: never`, a `relationships` test for a referenced foreign key, and
    `config.meta.dex` for the rest. A model with no entry gets one beside its SQL;
    dex never writes a second entry for a model. Only those keys are written, and
    every other byte of the file, comments included, is kept.
  - A malformed declaration is refused with the fix named: a column or grain
    column the model's SELECT list does not produce, a `references` target that
    does not resolve, an unknown role, additivity, evidence or field, and a
    population filter listing values on a column that looks like personal data.
    Missing intent is a warning, never a refusal, including a model the plan
    writes SQL for with no declaration at all.
  - A plan carrying declarations or `schema_yml` edits is now parsed by dbt
    against a throwaway copy of the post-change project before it is stored,
    degrading to a named warning where dbt is not installed.
  - The plan, apply and build envelopes carry `data.decisions`: every assumption
    declared on the models the command touched (`model`, `decision`, `chosen`,
    `evidence`), read back from the project's YAML.
  - `maintain reconcile` finds a staging model's YAML and SQL where the project
    keeps them (a shared `_staging.yml`, a subfolder) with the lookup
    declarations and `transform place` use, rather than assuming
    `models/staging/stg_<table>.yml`. A re-scaffold that would have landed beside
    a model the project keeps elsewhere is refused as misplaced instead of
    written as a second copy.

  ([#518](https://github.com/exmergo/dex/pull/518))

### Changed

- **The daily spend ceiling admits a command on its calibrated estimate**
  ([#324](https://github.com/exmergo/dex/issues/324)). `budget.session_ceiling` already charges the day what commands
  billed, but each new command's dry-run estimate, an upper bound on a
  partitioned or clustered warehouse, met the day's remainder raw. On BigQuery a
  build billed 3.45 GB of a 6.70 GB estimate, and the 8.69 GB `explore map --full`
  that re-baselining requires on the same day was refused against the 6.55 GB
  real spending had left, so a project could not be re-baselined on any day it
  was built.

  - Against the cumulative ceiling, the estimate is now scaled by the worst
    billed-over-estimated ratio among this connector's last settled commands, the
    history the over-ceiling refusal already quotes. The re-map above is
    admitted, since history puts it at about 59% of its estimate.
  - Unchanged by design: `--budget` still meets the raw estimate, `cost.ceiling`
    and the cap the warehouse is handed are still the real remainder, and a
    running command still books its raw estimate.
  - Calibration only ever loosens the check. With fewer than three settled
    commands on the connector, a worst ratio at or above 100%, or a ratio of 0,
    the raw estimate is compared as before. The history is read once per
    command, outside the admission lock.
  - A command admitted only because of calibration says so in `warnings`.

  ([#569](https://github.com/exmergo/dex/pull/569))
- **`transform build` names the incremental lines of its estimate that are upper
  bounds.** On BigQuery, an incremental model's batch filter is usually a watermark
  computed by a subquery over the model's own relation. A dry run cannot prune
  partitions on that bound, and the job does when it runs, so the model's
  `per_table_bytes` line priced the whole history while the build billed only the
  window. The line is unchanged, since it is still the most the job can bill, but
  the confirmation now maps each such node to the column it bounds under
  `data.upper_bounds`, and a note and the over-ceiling refusal say how much of the
  estimate those lines are, so a build refused on an over-estimate no longer reads
  as a genuinely expensive one. ([#761](https://github.com/exmergo/dex/pull/761))

### Fixed

- **`explore semantic query` warns when `--limit` exceeds `query.max_rows`.**
  Passing `--limit 200` with the default 50-row ceiling returned 50 rows and
  `truncated: true` with no note that the flag had been clamped. The envelope now
  names both numbers and points at `query.max_rows` in `.dex/config.yml`. When a
  semantic result is truncated for that ceiling, the same engine-cap hint plain
  `explore query` already uses is added to the notes. ([#711](https://github.com/exmergo/dex/pull/711))
- **`transform test --mutate` recognizes set-operation and nested CTEs.** A model whose CTE body is a UNION or contains nested CTEs is no longer spuriously warned about matching none of the model's declared parents. ([#746](https://github.com/exmergo/dex/pull/746))
- Skill wrapper responses now include the connection block and all cost fields, matching the engine response contract for setup refusals and warm-up results. ([#750](https://github.com/exmergo/dex/pull/750))
- **`explore map` and `explore profile` no longer call a new, undeclared table "likely orphaned residue".** A table no current dbt model or source builds, in a schema the project builds or sources others into, was always described as residue of a rename or removal, even when the loader had just added it and nothing had modelled it yet. That wording now appears only when the accepted baseline (`.dex/snapshot.json`) already knew the relation. Otherwise, including when there is no baseline or it cannot be read, the note says "no dbt source declares this relation yet; add it to the sources file before modelling it". The relation is still ranked below the ones the project builds. A profile cached before this release keeps its old note until it is profiled again. ([#759](https://github.com/exmergo/dex/pull/759))
- **`maintain schema` and `maintain check` no longer report relations the
  project itself builds as `table_added` source drift.** This showed up on
  DuckDB, where the dev target is the source file. One warning names how many
  were left out. ([#760](https://github.com/exmergo/dex/pull/760))
- **`maintain verify` names uncompiled models when row population is suppressed.** When models have no compiled SQL, the suppression reason and warnings name the skipped models with a `dbt compile` or `dbt build` hint rather than falling back to an uninformative generic message. Ephemeral models remain quietly skipped. ([#762](https://github.com/exmergo/dex/pull/762))
- **A removed YAML entry no longer leaves its comment behind, or takes a blank line
  that is not its own.** When `maintain reconcile` drops a column from a
  declaration, or `transform remove` removes an entry, the full-line comments
  written directly above it at the same indent go with it, instead of ending up
  above the next entry and describing a column they were never written about. A
  comment set apart by a blank line is a header for what follows it and stays. And
  when reconcile removes a `not_null` test from a block-style test list, the blank
  line after the list now stays, so the separator between two columns survives.
- **`maintain reconcile` no longer regenerates a staging model, so hand edits survive schema drift.** For a column added, dropped or changing nullability upstream, reconcile used to rebuild the whole `stg_<table>.sql` and `.yml` from the scaffold template and tag the result `mechanical`. That deleted anything written since scaffolding (a cast the warehouse needs, a derived key a mart reads), wrote a second `stg_<table>.yml` when the model was already documented in a shared `schema.yml` (which dbt refuses at parse), and could add a `unique` test the data does not support. Reconcile now edits each drifted column and nothing else: one line in the model's column list, and one entry in whichever YAML file already declares the model. A model declared in more than one file is named in a warning rather than edited in one of them. No test is invented. A dropped column that the model's own logic still reads (`status as order_status`, a `where` on it) is reported as advisory and names that use, and a model downstream still reading the column is named in a warning. When the project already reflects the drift, for example through an applied plan that added the column, the proposal is advisory, no plan is stored, and the hint is to re-run `maintain snapshot`.
- **`semantic define|update|plan --definitions-file` now edits files with indentless lists.** A `metrics:` or `semantic_models:` list written with `- name:` at column 0 used to be refused as invalid YAML. Definitions are now spliced in at the indent the file already uses. ([#749](https://github.com/exmergo/dex/pull/749))

## [1.15.1] - 2026-10-20

### Changed

- **Dex points people at its documentation.** The README opens with a link and a
  Docs badge to https://docs.exmergo.com/dex, the PyPI page lists it as the
  project's Documentation link (for `exmergo-dex-core` and both name stubs), and
  the Claude Code, Codex and Agent Skills plugin manifests use it as their
  homepage. The marketing page stays the PyPI Homepage and the Codex website.
- **Shared links to Dex documentation pages name the product.** Every page of the
  Dex section now carries an `og:title` and `twitter:title` ending in
  "· Exmergo Dex", which Mintlify also uses as the browser title, so a link
  pasted into Slack, LinkedIn or X reads "BigQuery connector · Exmergo Dex"
  instead of naming only the site, Exmergo. The section's introduction is
  titled "Dex" (still "Introduction" in the sidebar) and shares as "Exmergo Dex".
  A hand-written page that sets its own preview title keeps it.

### Fixed

- **`transform references` preserves seed and snapshot kinds when indexing relation reads.** A YAML snapshot with `relation: ref('codes')` now records a seed read when `codes` is a seed, and a Python model or SQL model reading a YAML-declared snapshot now records a snapshot read regardless of declaration or file traversal order. ([#659](https://github.com/exmergo/dex/pull/659))
- **`transform rename` and `transform remove` refuse when a Python model cannot be read or parsed.** An unreadable or unparseable Python model in `model-paths` may contain `dbt.ref(...)` or `dbt.source(...)` calls that dex could not inspect. `transform rename` and `transform remove` now consume the per-kind reference-query limits and refuse operations on models, sources, seeds, and snapshots with the offending file path and reason, while unrelated operations such as `var` renames continue as before. ([#703](https://github.com/exmergo/dex/pull/703))
- **`explore inventory --rank` no longer claims a size order when nothing reported a row count.** On Trino, whose `information_schema` carries no counts, and on views elsewhere, the note said the list was "ranked by size (row count)" while every object tied on that signal and the order was the catalog's. It now says size contributed nothing, names how many objects reported no count when only some did, and keeps today's note whenever at least one object has a count. ([#723](https://github.com/exmergo/dex/pull/723))
- **Links whose text is code keep their text on the documentation site.** A link
  written as ``[`semantic-layer.md`](semantic-layer.md)`` was published with an
  invisible placeholder where its text should be, on 66 links across the
  reference pages, because the code span inside the link text was never put back.
  The build now restores nested spans, and refuses any page that contains a
  control character, so text lost this way cannot ship silently again.


## [1.15.0] - 2026-10-19

### Added

- **`explore semantic query` and `values` run on a SLayer layer.** Under
  `semantic.vendor: slayer` both commands used to refuse. They now answer locally:
  SLayer renders the SQL as a dry run, and dex runs it through the same PII gate,
  relation check, cost confirmation and result cap as a local dbt layer, so results
  report `execution: dex`. SLayer never opens a datasource, reads a credential or
  touches the warehouse. A query takes saved measures named `model.measure` from
  one model, groups by that model's own columns (`orders.status`), buckets its
  default time dimension with `--grain`, and filters with `--where` in SLayer's own
  syntax (`status = 'paid'`). `values` reads a column's domain on its own model, or
  the values present for one metric with `--metric`. DuckDB, BigQuery, Snowflake,
  Postgres and Redshift are supported; Databricks and ClickHouse are refused with
  the reason, because SLayer's SQL for them would return wrong numbers or need a
  live server. ([#696](https://github.com/exmergo/dex/pull/696))
- **Trino is a connector: self-hosted Trino, Starburst Enterprise and Trino on
  EMR.** Install `exmergo-dex-core[trino]` and set `connector: trino`. The whole
  explore, transform and maintain loop runs against `catalog.schema.table`
  relations, always written in full, since dex connects with no session catalog.
  Scans are priced in cluster-seconds from a free `EXPLAIN (TYPE IO)` and capped
  server-side with `query_max_run_time` and `query_max_scan_physical_bytes`, on
  dex's own queries and on dbt builds through the rendered profile. Connections
  come from `TRINO_URL`, the `TRINO_*` environment, committed config, or a dbt
  profile, with password or JWT auth over HTTPS. Starburst Galaxy is accepted in
  config and refused until its uptime billing is modeled. Setup, the cost model
  and an access-control rule that makes the dex identity read-only are in
  `references/trino.md`.
- **Values-free mode: explore a warehouse with no table value in any result.** A
  host whose model may see no cell value selects it with `--values-free`, pins it
  for every command with `DEX_RESULT_MODE=values_free`, or builds
  `DexEngine(result_mode="values_free")`, which pins the engine so a call asking
  for full results is refused. `.dex/config.yml` never selects it. In the mode
  `explore profile` withholds `min_value`, `max_value` (numeric ones too) and
  `value_domain`; `explore query` accepts only statements whose every output column
  is an allowlisted aggregate (`COUNT`, `COUNT(DISTINCT ...)`, `SUM`, `AVG`, the
  `STDDEV` and `VARIANCE` family, and the like) returning one row, and refuses
  column-keyed `GROUP BY`, `MIN`/`MAX` and other value-returning aggregates,
  `DISTINCT`, `LIMIT`, `ORDER BY` and windows with a stable code and no cell; an
  error carries a code instead of a warehouse's words; commands not reviewed for the
  mode refuse; and every envelope says `data.result_mode: "values_free"`. A
  conformance suite ships in the package (`exmergo_dex_core.values_free_conformance`,
  extra `[values-free-conformance]`) so a host can check the release it pins. The
  mode does not stop membership probing (`count(*) where email = '...'`), a count of
  one identifying a row, or an aggregate over a single row returning that row's
  value; a host bounds those with a cost ceiling and a query budget.

### Fixed

- **`transform init` commits portable warehouse paths.** A warehouse inside
  the repo is now written repo-relative in `.dex/config.yml`
  (`warehouse/x.duckdb`) and project-relative in `profiles.yml`
  (`../warehouse/x.duckdb`), so the committed files carry no absolute path
  and still resolve to the same file on every machine: `connect.py`
  resolves config paths against the repo root, and dbt resolves profile
  paths against its cwd, the project dir. A warehouse outside the repo
  still keeps an absolute path in both, because a relative one could not
  reach it. The init envelope reports which form was chosen in
  `warehouse_path`. ([#642](https://github.com/exmergo/dex/pull/642))
- **Dynamic YAML snapshot relations no longer disappear from reference reports.** `transform references` now marks model or source queries incomplete when a snapshot's `relation` uses a dynamic `ref()` or `source()` argument, and identifies the snapshot file so callers do not mistake an unresolved read for an unused relation. ([#692](https://github.com/exmergo/dex/pull/692))
- **`explore semantic list` reports a SLayer metric's column filter.** SLayer has
  no per-metric filter: a predicate meant for one metric sits on the column its
  formula aggregates (`Column.filter`). The catalog read only the model's own
  `filters`, so a metric narrowed that way was listed as measuring every row. A
  metric's `filter` now includes the column filter when every aggregation in its
  formula reads a column carrying that same filter. A ratio with only one filtered
  side is narrowed in part only, so it still reports just the model's filters. A
  formula SLayer's parser cannot read reports the model's filters, with a note. ([#693](https://github.com/exmergo/dex/pull/693))
- **Reading a SLayer layer no longer changes the SQL dex generates.** Importing
  SLayer adds its reserved words to sqlglot's quoting rules for every dialect, for
  the rest of the process. After any command read a SLayer model, the SQL dex
  regenerates itself (the query firewall's row cap, `transform test --mutate`, row
  attribution in `transform plan`) quoted those words too. On Snowflake,
  `SELECT values FROM t` became `SELECT "values" FROM t`, which names a different,
  case-sensitive column. dex now puts sqlglot's own rules back after SLayer
  loads, and applies SLayer's only while SLayer renders a query or computes schema
  drift. SLayer's own SQL still quotes them. ([#695](https://github.com/exmergo/dex/pull/695))
- **`transform build --verify` settles as one calibration point.** A build's dbt
  settlement row was written with a `null` `reservation_id`, while the folded
  `--verify` count statements settled through the cost gate under the gate's
  `reservation_id`. Both rows carried the combined build-plus-verification
  estimate, so `settled_ratios` treated one verified build as two separate
  runs (each dividing only its own half of the actual spend by the whole
  estimate) and pulled over-ceiling calibration hints down and reached the
  3-run sample threshold early. `transform build` now stamps its dbt settlement
  row with the gate's `reservation_id` when a gate exists (`null` only when the
  build settled with no gate), so the dbt row and verification rows join into a
  single billed-over-estimated ratio. ([#697](https://github.com/exmergo/dex/pull/697))
- **`transform test --mutate` now translates settled batch spend into credits and compute-unit-hours.** On Snowflake and ClickHouse Cloud, the settled `seconds_billed` of a mutation batch (including settled warehouse uptime) is translated once through the adapter's `compute_spend_translation` so `data.spend` reports `credits_billed` (and `usd_billed` when configured) or `compute_unit_hours_billed`, and ClickHouse Cloud proves live capacity during mutation pricing before the first `dbt test` run. ([#701](https://github.com/exmergo/dex/pull/701))
- **`explore semantic query` screens the columns a query reads without naming
  them.** The PII gate checked the tokens a caller named in `--group-by` and
  `--where` against the profile. Some columns reach the result through a token
  that has no column behind it, and those were screened by name only:
  `metric_time`, a token carrying a grain suffix, a dimension defined as an
  expression (`upper(email)` named `contact_key`), and a SLayer saved measure in a
  filter (`revenue > 100` reads `amount`). Now `metric_time` is screened as each
  measure's time dimension. A grain-suffixed token is screened as the dimension it
  buckets. An expression is screened by every column it reads, and refused when
  dex cannot parse it. A saved measure is screened by the columns its formula
  reads. A `query` result also names each dimension that only the name heuristic
  screened, as `values` already did. The hosted backend cannot resolve
  `metric_time`, so it discloses that `metric_time` was screened by name. ([#707](https://github.com/exmergo/dex/pull/707))
- **SLayer metric queries answer the same on every Snowflake and Redshift
  account.** On Snowflake, `--grain week` and `--grain week_sunday` followed the
  account's `WEEK_START`, so an account set to Sunday bucketed `week` from Sunday
  and `week_sunday` from Saturday. dex now pins both to the day the grain names,
  whatever `WEEK_START` says. On Redshift, a model or column spelt with capitals
  (`Orders.Status`) came back under the lowercase name Redshift folds a quoted
  identifier to; it now comes back as the model spells it, and two result columns
  that differ only in case are refused by name. Postgres now has a live smoke run
  of a SLayer query beside BigQuery, Snowflake and Redshift. ([#708](https://github.com/exmergo/dex/pull/708))
- **`maintain check` and `maintain grain` pay BigQuery's 10 MB minimum once per table rather than once per probe.** The drift probes one table needs (key distinct counts, composite and declared grains, declared join arity, the null-fraction survey, and the semantic dimension counts under `check`) now run as one statement per table, so a sweep over many small tables bills a floor per table instead of two to four. The estimate drops the same way, and also stops reserving a profile's escalation queries that the null survey never issues. Findings are unchanged. A block-sampled table keeps its null survey as a separate statement, and a budget that cannot cover the combined statement falls back to the separate probes. Closes #275. ([#710](https://github.com/exmergo/dex/pull/710))
- **A BigQuery profile note no longer quotes the server's message.** When BigQuery
  refused a profiling batch, the `data_quality` note copied the server's error text,
  which can quote the value a statement failed on, into the cache and from there
  into `explore map`. The note now names BigQuery's structured reason code instead.

### Security

- **`explore query` refuses time travel.** The query firewall approved a read of a
  table's past, such as `FOR VERSION AS OF` on Databricks, `FOR SYSTEM_TIME AS OF`
  on BigQuery, or `AT(...)`, `BEFORE(...)` and `CHANGES(...)` on Snowflake, as if it
  were a read of the table as it is now, and sent the clause on unchanged. The
  exploration cache and its PII verdicts describe the current table, so `SELECT *`
  over an older snapshot could return a column that had since been dropped and was
  never profiled or flagged. Any table reference that carries a version, a point in
  time, or a change stream is now refused before anything reaches the warehouse,
  wherever it appears in the statement, including inside a `WHERE` subquery. The
  check matches sqlglot's node shape rather than a dialect, so a dialect added
  later is covered without a change here. Reading the current table is unaffected.


## [1.14.1] - 2026-10-18

### Added

- **Codex plugin packaging.** Explore, Transform, and Maintain now ship together
  with an Exmergo icon and native Codex metadata. The skills explain how to resolve
  installed wrapper and reference paths in Codex while keeping the working
  directory in the user's project. Release preparation keeps the Codex manifest
  version aligned with the other agent manifests. ([#673](https://github.com/exmergo/dex/pull/673))

### Changed

- **The documentation site is published as the `/dex` section of the Exmergo
  site.** https://docs.exmergo.com is now served from exmergo/docs, which owns the
  site's settings and home page, and `scripts/build_docs_site.py` builds only the
  Dex section, `dex/`, served at `/dex`: every page under `/dex/...`, plus the
  section's own menu and redirects, which the shared site reads. `docs/section.json`
  replaces `docs/docs.json` and holds only that menu and those redirects; site
  settings and `skill.md` move to exmergo/docs. `--site` assembles the whole site
  from an exmergo/docs checkout, and refuses to write into a git checkout. Pull
  requests validate the section inside the current shared site, and each release
  now commits `dex/` to exmergo/docs with a short-lived token from the
  organization's docs publisher app, instead of replacing a `docs-site` branch.

### Fixed

- **A versioned `dbt.ref` in a Python model names its model.** dex treated
  `dbt.ref("other_model", v=1)` and `dbt.ref("other_model", version=1)` as
  unresolved references, and refused to rename an unrelated model. The
  positional model name is kept, including
  `dbt.ref("utils", "other_model", version=2)`. Any other keyword still leaves
  the call unresolved. ([#669](https://github.com/exmergo/dex/pull/669))


## [1.14.0] - 2026-10-16

### Added

- **SLayer models read into the semantic catalog.** Under
  `semantic.vendor: slayer`, `explore semantic list` reads the configured model
  files with no warehouse connection. Each file is validated by the pinned
  release's own `SlayerModel`, and SLayer's storage is never opened, because
  opening it moves and renames files. A file in any format version but the pinned
  release's current one (15) is refused before SLayer can migrate it, as are a
  model filed under another name, a name declared twice, and a join to a model or
  column the set does not hold, each naming the file and the element. Each model
  is a semantic model, each column a dimension keyed `model.column`, and each saved
  measure a `formula` metric; measures and entities are declared in `unavailable`
  rather than invented, and `query` and `values` refuse by name. Declared keys
  (composite primary keys kept whole) and joins (every ordered pair) reach
  `explore map`, `relationships` and `profile` through `--use-project`, and
  `maintain snapshot` fingerprints the layer. Values SLayer caches in a model file
  (`sampled_values`) are never read. The skill wrapper now also installs
  `[slayer]` for `explore semantic` and for `explore` commands run with
  `--use-project` where the config names that vendor. ([#611](https://github.com/exmergo/dex/pull/611))
- **`semantic slayer define|update|plan`: SLayer models authored through
  plan/apply.** The repository's SLayer model files are now written by dex as
  reviewable plans rather than generated from dbt. Edits are whole files of the
  `semantic_document` kind, keyed exactly as `semantic.slayer.models` names them;
  a datasource file, `priority.yaml`, SLayer's search index or memories, an
  unconfigured model, a path outside the storage root, and a model symlinked away
  from `models/` are refused. The whole prospective set is validated with the
  pinned `SlayerModel` before the plan is stored, with no warehouse connection
  and no SLayer storage opened: the current format version (a stale one is
  refused naming the version expected), unique names, path agreeing with name and
  data source, joins resolving onto columns both sides have, and, for an edited
  model, a `default_time_dimension` that names a column and saved-measure
  formulas that SLayer's own parser accepts (a named skip without `[sql]`). Each
  refusal names the file and the element. `transform apply` writes the authored
  bytes exactly, staging every file before moving any into place, and a file
  SLayer's own tooling rewrote after planning is a conflict whose hint says so.
  The format-neutral `ApplyResult` gains an optional `conflict_hint` for that
  message, and `SemanticSourceFile`/`SemanticDocumentView` move from
  `ossie.authoring` to `edits` so both vendors share them. The skill wrapper now
  installs `[slayer]` for `transform apply` where the config names that vendor.
  The SLayer reader also now refuses a configured model that resolves outside the
  storage root's `models/` directory, so a symlink to a datasource file inside the
  storage root never reaches the parser. ([#616](https://github.com/exmergo/dex/pull/616))
- **`maintain` under `semantic.vendor: slayer`.** Every drift axis now reads a
  SLayer layer, without opening a SLayer datasource or SLayer storage. The
  semantic baseline records the vendor, the SLayer release and the model format
  version, and a change in any of them is reported first
  (`semantic_vendor_changed`, `semantic_format_changed`) rather than as every
  model changed. The grain axis measures every key a SLayer model declares,
  single-column ones included, and each join's declared `cardinality`: a
  `many_to_one` or `one_to_one` join whose key side is not unique is
  `join_cardinality_exceeded`, and a join declaring none is named in `warnings`
  as unchecked. The schema axis runs SLayer's own `validate-models` comparison
  through its pure entry points on the metadata dex captured, reporting
  `declared_column_missing`, `declared_type_conflict`,
  `declared_relation_missing` and `declared_dependency_dropped`, each with the
  model's whole removal as SLayer computes it. `maintain reconcile` cuts those
  removals out of the model files, leaving every other byte as it was, and
  stores them as a second plan through the `semantic slayer update` route
  (`data.semantic_plan_id`); removing a whole model stays advisory. A new
  `SemanticSchemaSource` capability is what a semantic source implements to take
  part in the schema axis and reconcile this way. ([#618](https://github.com/exmergo/dex/pull/618))
- **Grounding finds names dbt resolves that have no SQL file.** These are now
  found through a new `ReferenceIndex.declarations_of`:

  - a Python model, by its filename (the content is not read);
  - the base name of a versioned model;
  - a snapshot declared in YAML with `relation`.

  A `ref()` to a package's seed or snapshot is reported with that kind rather than
  as a model, so its manifest relation is found too. `transform references`,
  `transform propagate` and the delete guard answer as before, because they answer
  for the files dex can edit.

  ([#622](https://github.com/exmergo/dex/pull/622))
- **`transform ground` reports what nothing defines.** A `ref()` to a model that
  does not exist used to ground exactly like a `ref()` to one that does: the same
  `completeness`, nothing in `unresolved` or `limits`, and no `relation` on either,
  because without a compiled manifest every relation is absent. Each dependency
  now carries `defined`:

  - `plan` when a file the plan writes defines it;
  - `project` for a project file the plan leaves alone;
  - `package` when only an installed package does, with `package` naming it;
  - `missing` when nothing does.

  A new top-level `missing` list, after `ambiguous`, names each missing model,
  seed, snapshot, source, metric or measure and where the plan reads it.
  `host.MissingReference` is its type, and a `grounding-missing` conformance
  vector ships beside `grounding-unresolved`.

  `missing` is never a guess. A name with no definition is left out of it, and a
  limit names it, making the answer `partial`, when part of the project went
  unread:

  - a declared package is not installed;
  - the plan changes the package set;
  - a package fails to load;
  - a YAML file does not parse.

  A two-argument `ref('core', 'x')` is never reported missing, because it can name
  another dbt project. `defined` is absent for columns, and for macros and vars the
  project does not declare, because dbt's own macros and `--vars` are invisible to
  a static read.

  ([#622](https://github.com/exmergo/dex/pull/622))
- **A documentation site build.** `scripts/build_docs_site.py` assembles a Mintlify
  site from `docs/`, `references/`, the CLI parser and the latest releases in
  `CHANGELOG.md`: every reference document is published at a stable route with a
  title and description, links between references become site routes, and the CLI
  reference is rendered from the same help text `dex --help` prints. The build
  refuses a broken link or anchor, an unpublished reference, a page missing from
  navigation, an em dash, or anything Mintlify could not parse. Pull requests that
  touch those sources build and validate the site in CI, and each release deploys
  it to a generated `docs-site` branch after PyPI publish.

### Changed

- **The transform and maintain skills describe SLayer.** Both skill descriptions
  name SLayer, so a SLayer request triggers them. The transform skill picks the
  semantic command from `semantic.vendor`, and its semantic-layer reference now
  covers the SLayer config and `[slayer]` extra, the whole-file write surface,
  what validation catches and what it does not, and what SLayer does not declare
  (no entities, no aggregation on a saved measure, no per-measure time
  dimension). It says dex owns the configured model files: they are not authored
  with `slayer import-dbt` or rewritten by SLayer's own tooling. The maintain
  skill gains a per-axis table for a SLayer layer, and says how to relay what
  looks like drift and is not: a join with no declared `cardinality` is
  undetermined rather than passing, the `declared_*` schema codes are not to be
  confirmed with `slayer validate-models`, and a model file in another format
  `version` is unreadable rather than every definition in it removed. ([#619](https://github.com/exmergo/dex/pull/619))
- **A semantic model the plan adds no longer needs a compiled catalog.** Its own
  entities, dimensions and measures are `defined: plan`, so grounding one in a
  fresh checkout is `complete`, not `partial` with "the semantic catalog could not
  be read". That limit is now raised only when the plan reads a metric or measure
  defined outside it. ([#622](https://github.com/exmergo/dex/pull/622))
- **A missing metric or measure no longer lowers `completeness`.** It used to be a
  `limits` entry, which made the answer `partial`, while a missing model changed
  nothing. Both are now reported in `missing`, and `completeness` says only whether
  dex finished reading. `unresolved` and `limits` lower it; `ambiguous` and
  `missing` do not. A host that admits a change on `completeness` alone must now
  also require `missing: []`. A metric or measure that the source defines but the
  compiled semantic catalog does not carry is still a limit, because dex could not
  follow it to its models. ([#622](https://github.com/exmergo/dex/pull/622))
- **Grounding conformance vectors carry their project and are replayed.** Each
  grounding vector's `payload.project` holds the files it was grounded against.
  The engine's suite now grounds every vector again and compares the result, where
  before it only checked each vector against itself. The three existing vectors
  are regenerated with `defined` and `missing`. ([#622](https://github.com/exmergo/dex/pull/622))
- **`"cache"` is no longer in the grounding `ORIGINS` vocabulary.** It was
  declared and never emitted, since grounding reads only the repository and opens
  no connection. ([#622](https://github.com/exmergo/dex/pull/622))
- **Snowflake estimates quote the idle tail on a running warehouse too.** The estimate and the settlement now apply one billing model. On a suspended warehouse that is the larger of the 60-second resume minimum and the `AUTO_SUSPEND` tail; on a running one it is the tail, where it used to be nothing. `transform build` and `transform test --mutate` show it as its own `(warehouse uptime)` line. A per-command ceiling below the pinned warehouse's `AUTO_SUSPEND` now refuses every billed command: Snowflake's default of 600 seconds bills a two-second query for ten minutes, and dex now says so before it runs. Lower `AUTO_SUSPEND` (60 seconds suits dex's short commands) or raise the budget. `connect test` reports `auto_suspend_seconds` and warns when auto-suspend is off.

### Fixed

- **`semantic slayer` refuses a key SLayer does not declare.** The pinned
  `SlayerModel` and the models nested in it ignore unknown keys, so `entities`, a
  measure's `agg` or `agg_time_dimension`, or a typo validated, were stored in the
  plan, written byte for byte, and did nothing. Every mapping is now compared with
  the fields the pinned release declares at its level (model, column and its
  `format`, saved measure, aggregation and its `params`, join), and a key outside
  them in an edited model refuses the plan as `unknown_key`, naming the file, the
  element and the release, with what SLayer uses instead where the key is a
  MetricFlow habit. The reader, and a configured model the plan does not edit,
  report the same key as a warning, since SLayer reads the file. Every declared
  field is still accepted, `meta` and a column's cached `sampled`,
  `sampled_values` and `distinct_count` included. ([#621](https://github.com/exmergo/dex/pull/621))
- **One dependency per metric and per semantic model.** A metric the plan read
  appeared twice, once as read and once as resolved through the catalog. A
  semantic model appeared once for each metric or measure that reached it. Both
  are now merged, and `used_in` collects every path and route. ([#622](https://github.com/exmergo/dex/pull/622))
- **`transform references` lists a YAML snapshot's `relation` and a Python model's reads.**
  A dbt 1.9 snapshot with `relation: source('raw', 'orders')` was only a declaration,
  so asking where `raw.orders` is used missed it. A Python model was declared from
  its filename and its body was never read, so `dbt.ref()` and `dbt.source()` were
  missing and the report could still call itself complete. Those calls are
  occurrences now. A Python model dex cannot parse leaves model, source, seed, and
  snapshot queries incomplete. ([#629](https://github.com/exmergo/dex/pull/629))
- **Reference reports now flag malformed YAML as incomplete.** Model and column renames and removals refuse to proceed while a project YAML file cannot be parsed, rather than silently missing its references. ([#631](https://github.com/exmergo/dex/pull/631))
- **`dbt parse` failures on `dbt-core` 1.12 keep their cause line.** `dbt-core`
  1.12 prefixes its generic `Encountered an error:` header with `[ERROR]: `,
  which stopped `_collect_messages` from recognizing the header and left only
  `[ERROR]: Encountered an error:` in the reported message. A leading `[LEVEL]: `
  tag is now accepted on generic headers so the underlying compilation or parse
  error on the following lines is preserved. ([#633](https://github.com/exmergo/dex/pull/633))
- **`transform rename seed` and `transform rename snapshot` rewrite `ref()`s that
  read the renamed node.** The rewriter labels every `ref()` site with kind
  `model`, while propagation matched only sites whose kind equaled the kind being
  renamed, so renaming a seed or snapshot moved its file without rewriting the
  `ref()` calls pointing at it and failed the delete guard. Propagation now
  resolves node kinds through `ReferenceIndex.node_kind` when matching `ref()` and
  YAML node sites. ([#634](https://github.com/exmergo/dex/pull/634))
- **`explore map` data-quality notes no longer include cell values.** A
  boolean-shaped flag note listed each encoding and its count, and an epoch
  note appended a date range translated from the column min and max. `explore
  map` copies those notes, so the values showed up in the map. The notes now
  keep the finding and the count or fraction. The encodings stay on the column,
  where `explore profile` returns them. ([#637](https://github.com/exmergo/dex/pull/637))
- **`transform build` resolves `{{ env_var() }}` in `profiles.yml` before checking for dev-target drift.** A templated database, schema or path is now compared using its resolved environment variable value (including any default fallback). Unresolvable templates produce a warning instead of a false-positive `DevTargetError`. ([#638](https://github.com/exmergo/dex/pull/638))
- **A versioned `ref()` names the model.** dex used to report
  `ref('dim_orders', v=1)` and `ref('dim_orders', version=1)` as unresolved.
  It treated the version keyword as an unread argument and used that value as
  the model name. Keyword arguments are now omitted from the positional
  arguments, so the model name is the reference.
- **Snowflake spend settles as warehouse uptime, not statement time.** Snowflake bills a warehouse for being up: at least 60 seconds each time it resumes, then per second until `AUTO_SUSPEND` suspends it after idling. A `transform build` used to settle at the sum of dbt's per-node execution time, flagged `settled: true` (about 3 seconds for a build the account was billed about 160 for). Explore and maintain statements settled on wall-clock time, which does not include either charge. Every Snowflake command now also settles the uptime no statement reported, from a free `SHOW WAREHOUSES` once its last statement is done. That uptime is the time between its statements, floored at 60 seconds when the command resumed the warehouse, plus the `AUTO_SUSPEND` tail when it left the warehouse idle. A warning names what was added. The figure is still `settled: true`, because it is ledgered and binds both ceilings; it is a model of Snowflake's billing rules, and `WAREHOUSE_METERING_HISTORY` stays the authority. The statement timeout holds the pending uptime back, so the confirmed budget still covers the whole command, and a `transform build`'s spend now carries `credits_billed` like every other Snowflake command.


## [1.13.3] - 2026-10-15

### Changed

- **`--help` now describes every command and flag.** Each subcommand carries a
  one-line summary in its group's listing and a description, naming what it
  costs, at the top of its own `--help`. Every option and positional has help
  text, and positionals read as what they take (`plan-id`, `intent`, `column`)
  rather than `argument`. The shared connection options are described from one
  table, so the top-level copy and the per-subcommand copy cannot disagree. The
  `dex --help` epilog no longer uses a double hyphen as a dash. A test fails on
  any new subcommand or flag added without help. ([#613](https://github.com/exmergo/dex/pull/613))
- **Changelog entries are fragments in `changelog.d/`, collected into this file
  when a release is prepared** ([#623](https://github.com/exmergo/dex/issues/623)).
  A pull request no longer edits `CHANGELOG.md`. It adds a file named for the pull
  request and its Keep a Changelog category, such as `changelog.d/613.changed.md`,
  and `scripts/prepare_release.sh` builds the release section from the pending
  fragments with towncrier, then deletes them. Concurrent pull requests no longer
  conflict on a shared `[Unreleased]` block, and an entry can no longer land in a
  section that was already released: #613's entry merged into the 1.13.2 section
  after 1.13.2 was tagged, and now ships in this release instead.

  A new `Changelog` CI check requires a fragment, refuses a direct `CHANGELOG.md`
  edit, and checks every fragment's name and that the notes render. A maintainer
  applies the `no-changelog` label to a pull request that needs no entry. The
  release workflow also refuses a tag whose `CHANGELOG.md` has no section for it.
  An open pull request moves its `[Unreleased]` text into a fragment; the steps are
  in `CONTRIBUTING.md` under "Changelog fragments".


### Added

- **`exmergo_dex_core.host` exports `Reason` and `reason_for`**
  ([#582](https://github.com/exmergo/dex/issues/582)). A host that calls
  `DexEngine` in process holds the exception rather than an envelope, and had no
  public way to get the `reason` the CLI would have printed for it. Both names
  are the envelope's own objects, so a host and the CLI classify a refusal with
  the same function, and a test runs every row of the classification table
  through the CLI to keep them together. `ConfirmationRequiredError` is the one
  exception a host meets that is not a refusal: `reason_for` reads it as `guard`,
  while the CLI answers it with `needs_confirmation` and no `reason`. The
  docstring and `references/host-integration.md` say so, and also that the full
  table needs the `sql` extra, which every warehouse connector extra brings.
  Without it, a class listed only in the table's second tier reads its nearest
  listed ancestor, so `CostGuardError` reads `request` rather than `guard`.

- **`transform test --mutate` labels surviving mutants on Postgres too** ([#548]).
  Surviving mutants on Postgres are now checked for equivalence against the
  unmutated baseline using `hashtextextended({alias}::text, 0)`, labeling them
  as equivalent or distinguishable (including mutants that turn a column to NULL)
  instead of reporting `not_checked`. The equivalence check remains opt-in via
  `--check-equivalence` and is priced into the upfront compute-seconds estimate.

## [1.13.2] - 2026-10-14

### Added

- **`semantic.vendor: slayer` configuration and a pinned `[slayer]` extra**
  ([#596](https://github.com/exmergo/dex/issues/596)). The first step toward
  SLayer as a third semantic vendor ([#595](https://github.com/exmergo/dex/issues/595)):
  configuration and packaging only. The reader, authoring and drift land
  separately. `semantic.slayer.base_dir` names SLayer's storage root inside the
  repository, and `semantic.slayer.models` is an exact allowlist of
  `models/<data_source>/<name>.yaml` files under it, with the same rules as
  `semantic.ossie.files` (no globs, no absolute paths, no `..`, no duplicates).
  SLayer datasource files and `priority.yaml` are refused, because a datasource
  carries connection credentials. `[slayer]` pins `motley-slayer==1.2.0` exactly
  and carries `[sql]`, so an install lands where SLayer's sqlglot floor and dex's
  ceiling overlap (30.17 to 30.x). A new blocking CI job resolves the two
  together. With `vendor: slayer` set and the extra absent, a command refuses with
  `reason: prerequisite` and names the install, and MetricFlow semantic models
  are not read in SLayer's place. The skill wrapper installs `[slayer]` for
  `maintain` commands only where the config names that vendor.

- **Manifests for Copilot CLI, Cursor, Kiro and Gemini CLI, and a listing name and
  links in the Claude Code manifest** ([#607]). Copilot CLI, Cursor Marketplace and
  Kiro read an Agent Plugins 1.0 `plugin.json` at the plugin root. The Gemini CLI
  extensions gallery lists only repositories that carry a `gemini-extension.json`.
  dex shipped neither. Both now sit at the repository root with the name, version
  and description of `.claude-plugin/plugin.json`; the Agent Plugins manifest also
  carries its keywords. The Claude Code manifest gains
  `displayName` ("Exmergo Dex", since another plugin named `dex` exists),
  `privacyPolicyUrl` and `supportUrl`, which the Claude plugin directory reads for
  its listing. `name` stays `dex`, since it is the install id and the `/dex:*`
  namespace. `scripts/prepare_release.sh <engine> <plugin-semver>` now bumps the
  version in all three manifests, and `tests/test_plugin_manifests.py` fails the
  release gate when their name, version, description or keywords disagree.

- **The README says what dex runs and connects to, and where it runs** ([#607]).
  A new section lists each download and connection:
  - `uv` downloading the pinned `exmergo-dex-core` and its dependencies, plus a
    managed Python when no 3.11 or newer is installed.
  - The warehouse you configure, which gets read-only SQL.
  - The hosted dbt Cloud Semantic Layer, when you enable it.
  - The dbt commands dex runs, which are dbt-core's own: dbt-core sends its
    anonymous usage statistics unless you turn them off, and `dbt deps` downloads
    the packages `packages.yml` declares.
  - Nothing to Exmergo.

  It also says dex needs a coding agent with a local shell and does not run in
  claude.ai chat, and it links the dex privacy policy. The `uv` prerequisite drops
  its `curl | sh` installer line in favor of `brew install uv`, `pipx install uv`
  and the uv installation docs, the advice the skill wrapper has printed since
  [#530]. skills.sh's security audit flagged that line as downloading and running
  remote code.

- **Each skill names the engine package it runs, and states what it needs**
  ([#607]). Each SKILL.md's "Running the engine" section names `exmergo-dex-core`
  on PyPI, at the version `scripts/run.py` pins, and links its source. Without
  that, a reader of the skill alone could not tell what gets downloaded. The
  frontmatter gains the Agent Skills `compatibility` field: a local shell and
  `uv`, the engine fetched from PyPI on first use, and no claude.ai chat.
  `claude plugin validate --strict`, `vally lint` and `npx skills` all accept it.

- **`exmergo-dex-core` declares PyPI classifiers, connector keywords, and changelog
  and issue URLs** ([#607]). It had no classifiers, its keywords named no
  connector other than DuckDB, and its only links were the homepage and the
  repository. There is no `License ::` classifier, because under PEP 639 the SPDX
  `license` field replaces it.

### Changed

- **Native semantic authoring validates through the configured layer, not
  through Ossie by name** ([#597](https://github.com/exmergo/dex/issues/597)).
  `semantic <vendor> define|update|plan` reaches one vendor-neutral route, and
  the layer validates its own documents through a new
  `SemanticEditTarget.validate_semantic_edits` method, which returns a
  `SemanticEditValidation`. Ossie implements it by delegating to its existing
  validator, so Ossie authoring behaves as before. A third-party semantic
  source that implements `SemanticEditTarget` must add the method to stay
  authorable. A subcommand that does not match `semantic.vendor` (for example
  `semantic ossie plan` under `vendor: dbt`) is now refused before the edits
  payload or any document is read, and a vendor that cannot author names the
  vendors that can. `DexEngine.semantic_native(vendor, mode, intent, edits)` is
  the library route; `DexEngine.semantic_ossie` remains and delegates to it.

- **The three skill descriptions fit the Agent Skills 1,024-character cap**
  ([#607]). `explore` goes from 1,601 to 1,014 characters, `transform` from 1,617
  to 1,002, and `maintain` from 1,600 to 1,015. The descriptions retain explore's
  schema-verification precondition, transform's bug-fix scope and validation
  before writing, and maintain's diagnostic and drift triggers, along with their
  guardrails and sibling pointers. A frontmatter test holds the description cap
  and the optional `compatibility` field's 500-character cap.

### Fixed

- **`dex config validate` reports a `dbt_project_dir` that holds no dbt
  project** ([#590]). A pin to a directory that does not exist, or to one with
  no `dbt_project.yml`, passed validation, and the mistake surfaced later from
  whichever command first needed the project, not always as a message about the
  pin. It is now a non-fatal `project_not_found` problem on the pin's line, so
  `explore map` and `explore query` still run and every command carries it in
  `warnings`, the same as an `unknown_key`.

- **`host.plan_digest` reads a plan document as a dict, JSON string or bytes**
  ([#580]). It accepted only a `PortablePlan`, so the dict that
  `DexEngine.export_plan(...).plan` returns failed with a builtin
  `AttributeError`. It now takes the same four forms as `verify_plan_document`,
  returns the same digest for each, and raises `PlanDocumentError` for input
  that is not a readable plan. It still runs none of the other checks, so a
  caller can digest a document it has not verified yet.

- **`maintain` again claims diagnosis without a prior snapshot or known change**
  ([#607]). Commit `7f9a0ba` reverted the description introduced by [#534](https://github.com/exmergo/dex/issues/534)
  for [#233], so 1.13.0 and 1.13.1 shipped the earlier drift-only description
  despite the 1.13.0 changelog entry. The shortened description restores the
  diagnostic intent, names `maintain verify` beside snapshot-based `check` and
  `reconcile`, and includes requests such as "the project is broken" and
  "diagnose why this test fails". Writing the fix remains transform's job.

- **`Budget.paradigm` is removed; it validated and did nothing** ([#557]). A
  command's cost paradigm comes from its connector (`connect.paradigm_for`),
  never from the budget, so the field was accepted, type-checked against the
  `Paradigm` enum, and then read by nothing: the accepted-and-ignored shape
  this codebase refuses everywhere else (see the `ClickHouseTarget` deployment
  checks). A committed `budget.paradigm: bytes_scanned` looked like it declared
  the project's cost paradigm and changed nothing. The field is gone, and a
  committed `budget.paradigm` now rides every envelope's `warnings` as an
  `unknown_key` (`dex config get`/`dex config validate`, [#547]), the same as
  any other key a later release retired, rather than silently doing nothing.

## [1.13.1] - 2026-10-13

### Added

- **`explore query --across`: one probe over mirrored environments** ([#545]).
  Projects keep dev, qa and prod copies of the same datasets, and the question
  asked most often during analysis is whether a pattern is a dev fixture artefact
  or real in prod. Answering it meant writing the same probe once per dataset and
  aligning the result sets by hand. Now each statement names its dataset as
  `{ds}`, and `--across dev_raw,qa_raw,prod_raw` (comma-separated, repeatable)
  runs it once per target in one call.

  - The variants are ordinary statements to the firewall and the cost guard:
    each is adjudicated against its own relation's profile and PII flags, and the
    whole call is priced in one handshake and profiled once.
  - Each entry in `data.results` carries `target` and `template`, the variants of
    one probe sit together, and `data.across` lists the targets. A refusal names
    its target, and the other targets still answer.
  - A target must be a plain dataset name, since it is substituted into the SQL.
    A statement with no `{ds}`, a repeated target, and statements times targets
    over `query.max_statements` are refused before anything runs.
  - `DexEngine.query_across(*sql, targets=[...])` is the library equivalent. A
    call without `--across` returns exactly the payload it did before.

- **`explore map` names the objects its rank cutoff did not profile** ([#540]).
  Past 50 objects the map profiles the top 25 by rank, and it said how many it
  skipped but not which. On a 63-object map the 38 it skipped included staging
  views the next probes needed, and each cost a round trip: the query refused as
  unprofiled, then `explore profile`, then the retry. `data.skipped` now carries
  `count`, `by_namespace` (records of `namespace` and `count`, largest first) and
  `objects` in rank order, highest first, each list capped at 25 with the rest
  counted in `elided_namespaces` and `elided`. The cutoff note names
  `explore profile` with the highest-ranked skipped objects. The block is always
  present, so a `--full` run reports `count: 0`, and nothing changes about which
  objects are profiled or what the run is estimated at. Namespaces are records
  rather than keys, because a warehouse name never becomes a JSON key in the
  envelope.

### Fixed

- **An uncompiled project's composite keys and foreign keys are read when their
  inputs sit under `arguments:`** ([#565]). dbt has asked for a generic test's
  inputs under `arguments:` since dbt Core 1.10.8, and dbt-utils documents
  `unique_combination_of_columns` that way, but the schema-YAML reader dex
  falls back to without a compiled `target/manifest.json` looked for
  `combination_of_columns`, `to` and `field` only beside the test's name. A
  test written the current way declared no key and no join, and nothing said
  so. The compiled read was unaffected, because dbt merges `arguments:` into
  the manifest's kwargs. The YAML reader now merges it the same way, with
  `arguments` winning over a key beside it as in dbt, and also reads the
  `test_name:` spelling (`- name: ...` with `test_name: unique`), which
  declared nothing either. Checked against `dbt parse` on dbt-core 1.11.11:
  across all four spellings, the compiled and uncompiled reads now agree on
  every composite key, foreign key, and `unique`/`not_null` key.

- **Nested MetricFlow schema errors identify the offending entity or measure**
  ([#537](https://github.com/exmergo/dex/issues/537),
  [#553](https://github.com/exmergo/dex/pull/553)). An invalid property previously
  named only the semantic model, leaving the user to locate the element in the
  YAML. The message now includes its index and name when available, for example
  `semantic model 'orders' > entities[1] ('customer')`. Validation rules and
  model-level error messages are unchanged.

## [1.13.0] - 2026-10-12

### Changed

- **`maintain`'s description claims the diagnostic intent, and states its two
  modes** ([#233]). It opened on drift and said to reach for it "when something
  that used to work has started failing", so a request that presupposes no
  baseline and no change ("this model is wrong, work out why", "the numbers
  look too high", "some rows are missing", "the project is broken", "check my
  models against the warehouse") landed on no skill at all: not exploration,
  since a project exists; not authoring, since the model exists; not drift,
  since nothing is known to have moved. The description now opens on whether an
  existing project is correct and why not, names `maintain verify` as the
  no-baseline mode beside `check` and `reconcile` against the snapshot, carries
  those phrasings, and restates the boundaries: writing the fix, or a model you
  just edited and broke, is `transform`'s; a warehouse or data question with
  no project in the picture is `explore`'s. The triggering suites gain the
  phrasings as `maintain` positives and the mirror negatives in `transform`'s
  and `explore`'s, and a test now holds every skill's frontmatter to parsing
  as YAML with a string `description`, the property the 1.0.1 fix restored by
  hand. Deliberately after [#224] and [#231] landed, as the issue required: a
  description that triggers a skill which then refuses for want of a baseline
  would be worse than one that does not trigger.

- **The maintain skill says how to triage a large drift report** ([#544]). A
  `maintain check` against a week-old baseline returned hundreds of findings,
  and the number that resolved the session came from the next command:
  `maintain reconcile`'s `mechanical_count`, zero, beside `advisory_count`.
  Mechanical proposals exist only where dex can author the fix itself, so zero
  of them across hundreds of schema findings, with no dropped or retyped
  columns or tables among the codes, means the baseline is behind the project
  rather than the warehouse having moved. The result already returned both
  counts and the skill defined both terms; nothing told the reader to use them
  for triage. The *Reconcile proposals* section now opens with that heuristic
  and points at the re-baseline discipline. Documentation only.

### Fixed

- **Answering the one-time ceiling ask no longer rewrites `.dex/config.yml`**
  ([#547]). `--session-ceiling` and `--no-session-ceiling` went through a full
  YAML re-dump of the file, which dropped every comment, reordered the keys to
  the schema's order, deleted any key the release did not read, rewrote `5` as
  `5.0`, and dropped an explicit null, so `cluster.sample_seed` written as null
  (a fresh draw per run) silently became the default `0`. The answer is now an
  in-place edit of the budget lines alone, reported as the same `update` diff,
  and the rest of the file is byte-for-byte what it was.

- **The skill wrapper installs the `ossie` extra for every command that can
  read a native Ossie semantic layer** ([#536]). `_feature_extras` in
  `skills/*/scripts/run.py` chose extras from the command and had branches for
  `cluster` and the two semantic extras, none for Ossie, so with
  `semantic.vendor: ossie` the engine was installed without `jsonschema` and
  the loader refused by name. On BigQuery it worked by coincidence: that
  connector's own dependency tree carries `jsonschema` at exactly the floor the
  extra declares. `explore semantic`, `semantic ossie`, `maintain semantic`,
  `maintain check` and `maintain snapshot` now resolve `ossie` on every
  connector. Resolved from the command rather than from `semantic.vendor`,
  which sits in a nested config block the stdlib-only wrapper does not parse;
  the wrapper's own rule is to err toward a heavier install, and `jsonschema`
  is small. One test per command, and a structural one over the wrapper's own
  table of Ossie-reading commands.

- **`maintain verify` resolves a declared grain column against the relation's
  own spelling before quoting it** ([#483]). `schema.yml` spells a column the
  way dbt wrote it, ordinarily lowercase, and the built relation spells it the
  way the warehouse folded it, which on Snowflake is uppercase. The declared
  spelling went straight into `COUNT(DISTINCT "id")` against a relation holding
  `ID`, and Snowflake refused it as an invalid identifier. Each declared column
  is now matched case-insensitively to the relation's columns, the comparison
  the column-contract check already makes, and the statement carries the
  relation's spelling while the finding keeps the declaration's. A declared
  column the relation does not have is named in `notes` and never sent.

- **A grain statement the warehouse refuses no longer fails the whole
  command** ([#483]). The refusal propagated out of the grain class, so one
  rejected `COUNT(DISTINCT)` turned every other finding into
  `status: error`. It is now caught per model: that model's grain is reported
  as unmeasured in `notes`, with the server's own words, and every other
  model's grain and every other finding class still run.

### Added

- **`dex config get|validate|set` reads, checks and changes `.dex/config.yml`**
  ([#547]). Every change to the file was a hand edit, and nothing could check a
  value or show the effective config without running a data command.
  `config validate` lists every problem by setting and line: syntax, a value
  the schema refuses, a key dex does not read (with the key it was probably
  meant to be), a key written twice, a key that reads as a credential. Any
  problem makes it an error, so it gates CI on its own. `config get [key]`
  reports each setting's effective value and where it came from (`file`,
  `default`, `derived` by a validator, or `environment`), with the line it is
  written on, and withholds a value under a credential-like name.
  `config set KEY VALUE [KEY VALUE ...]` is an in-place edit that keeps every
  comment, the key order and every other line, verified by reloading the
  result before anything is written. It answers `needs_confirmation` with the
  diff and writes nothing; the same command with `--confirm` writes it, the
  handshake a billed command already uses, so a change to a committed file is
  reviewed before it lands. Several pairs make one change, for settings only
  valid together. A change that would add a problem stopping commands is
  refused; a problem already in the file is a warning, so a broken file can be
  repaired one key at a time. The verbs run before any engine is built: no
  connection, no store, no connector extra, which is what lets them work on a
  config every other command refuses to start on. Per-run flags such as
  `--connector` or `--budget` are refused by name rather than ignored.

- **`dex config unset KEY [KEY ...]` removes a setting, including one dex does
  not read** ([#556]). `config validate` and every command's warnings name a
  mistyped key, and `config set` can write the right one, but nothing removed
  the wrong one, so fixing a typo still ended in a hand edit; setting it to
  `null` is a value, not an absence. `unset` makes the same in-place edit
  behind the same handshake as `set`: `needs_confirmation` with the diff,
  written on `--confirm`. It takes a key the schema does not know and a whole
  block, removes a block left with no keys rather than leaving a null, and
  takes one of the blank lines that separated a removed block with it. A key
  the file does not write is `ok` with a note naming the nearest key it does
  write. A key inside one list item is refused, since a list changes as a whole
  through `set`, and a removal that would add a problem stopping commands is
  refused as a `set` is. The same change hardens every config diff: a value
  under a credential-like name reads `<withheld>` in a `set`, `unset` or
  ceiling-answer diff, context lines included. `set` refuses a credential-like
  key inside a value as it already refused one in the key, and `data.changes`
  reports one row per value, so a block holding a committed credential is
  withheld rather than tripping the boundary scan after the file was written.

- **A weekly run of the tier-1 unit tests on Windows** ([#487], part 4). A new
  workflow, `.github/workflows/windows.yml`, runs `uv run pytest -q` on
  `windows-latest` every Monday and on `workflow_dispatch`, with the same
  connector-extra sync `ci.yml`'s `tests` job uses. It is not a required check
  and does not run per pull request: Windows is not a claimed platform, the
  suite takes a quarter of an hour on a Windows workstation, and a Windows leg
  on every pull request would make Windows-only flakiness a merge blocker. What
  it buys is that the class of regression [#264] and [#487] were (a platform
  separator in a path the engine prints, a test that assumes POSIX) is caught
  within a week rather than when the next Windows user reports it. The job
  sets `core.autocrlf false` before checkout: Git for Windows converts text
  files to CRLF by default, which moves the bundled Ossie schema's recorded
  hash, and the wheel ships LF. Nothing about the engine or the tests changes.
  
- **`maintain check` and `maintain schema` say so when the warehouse read and
  the baseline cover different datasets** ([#543]). Every object in a dataset
  the baseline never covered was reported as `table_added`, and every object in
  a dataset the read no longer lists as `table_dropped`, with nothing saying the
  block was a difference of scope rather than the warehouse moving: a baseline
  pinned when the map covered one environment's datasets, then a read that
  lists another's, diluted the real drift in the same report. Both commands now
  compare the dataset sets before reporting and carry one warning per
  direction, naming the datasets and the number of findings they account for,
  with the re-pin to make if the datasets belong in the baseline. The findings
  themselves are unchanged, and the count the warning quotes honours the same
  `<objects>` scope the findings do. Matching scopes add no warning.

### Changed

- **An invalid `.dex/config.yml` is `reason: configuration`, by setting and
  line** ([#547]). A value the schema refused surfaced as pydantic's own
  multi-line text with `reason: request`, which reads as the caller's input
  being wrong, and a file that did not parse escaped as `reason: internal`.
  Both now refuse every command with `reason: configuration` and one line per
  problem (`line 12: query.max_rows: ...`), pointing at `dex config validate`.
  For a host on the Python API, `DexEngine.from_repo` raises
  `InvalidConfigError`, a `ConfigurationError` exported from the package root,
  instead of pydantic's `ValidationError`; both are `ValueError`s.
- **A key dex does not read now warns on every command** ([#547]). The loader
  dropped unknown keys without a word, so a mistyped
  `budget.session_celing` was a cumulative ceiling that silently did not
  exist. Every envelope now carries a warning naming the key, its line, and
  the key it was probably meant to be, and a key written twice warns the same
  way. Neither refuses anything: a project carrying a key a later release
  retired keeps working.

## [1.12.8] - 2026-10-11

### Fixed

- **`dex demo` names its paths with forward slashes on Windows too** ([#487]).
  `data.path`, `data.created`, the `--repo-root` and `--path` its printed next
  steps carry, and its two refusals that name a path all used the platform
  separator, so on Windows the demo reported `.dex\config.yml` for the file
  every other command and every document calls `.dex/config.yml`, and a
  backslash path in a printed command came out in single quotes, which cmd
  passes through as part of the path. Each is now spelled with forward slashes
  on every platform, the rule `transform/dev_target.py` already follows for
  the paths in its messages ([#264]). The printed commands still go through
  `shlex.quote`, applied to that form, so an ordinary path prints unquoted and
  types the same into any shell. Nothing changes on macOS or Linux; on Windows,
  a consumer comparing `data.created` with a native path should compare them
  as paths, or through `as_posix()`.

- **A `semantic.ossie.files` entry that is anchored on either platform is
  refused where it is configured, on every platform** ([#487]). The check
  asked `Path.is_absolute()` and looked for `..` with the running platform's
  rules: on Windows `/abs.ossie.yaml` has a root and no drive, so it is not
  absolute and passed, and on Linux `\abs.ossie.yaml`, `C:abs.ossie.yaml` and
  `..\out.ossie.yaml` are ordinary file names. A name that POSIX or Windows
  path rules read as anchored, or as climbing out with `..`, is now refused
  with the same message wherever the committed line is read. Nothing outside
  the repository was ever read: the loader checks confinement on the resolved
  path and still does. What changes is that such a line is refused where it is
  written, and that `C:abs.ossie.yaml`, which Windows joins onto a repository
  on drive `C:` as `abs.ossie.yaml` inside it and Linux reads as a file named
  `C:abs.ossie.yaml`, no longer names a different file on each platform.

- **A plan for a nested dbt project has one digest on every platform and applies
  on any of them** ([#527], reported by @catincloudlabs). A plan records where
  the dbt project sits relative to the repository root, and `transform export`
  carries it into the portable document as `project_dir`. It was written with
  the platform separator, so a project pinned with `dbt_project_dir: wh/dbt` was
  recorded as `wh\dbt` on Windows. The digest covers `project_dir`, so the same
  plan digested differently on Windows and Linux, and a host that pinned
  `--expect-digest` on one refused the plan exported on the other. A document
  exported on Windows also did not apply on Linux or macOS, where `wh\dbt` is a
  single directory name. `project_dir` is now recorded with forward slashes on
  every platform, like every edit path. A document exported on Windows before
  this still verifies against the digest taken over its backslash, and
  `transform apply --plan-file` reads the backslash as a separator, so it
  applies too. A plan already stored on Windows keeps the backslash until it is
  planned again; it still applies in the checkout that stored it.

- **`transform test --mutate` and `--scaffold` find a model the same way**
  ([#528], reported by @catincloudlabs). `--mutate` matched the model's path
  against the configured `model-paths` entry stringified with the platform
  separator, so on Windows a nested entry such as `src/models` never matched and
  `--mutate` refused a model that `--scaffold` found. On every platform it had
  no segment boundary, so with `model-paths: ['models']` an analysis under
  `models_analysis/` could be taken for a model: `--mutate` gave it the
  ephemeral header and ran `dbt compile` before refusing. `--scaffold` had the
  boundary but refused `./models` and `models/`, which dbt reads as `models`.
  Both now read one lookup, which decides membership by directory the way
  containment does. A name that is not a model, or that two model files share,
  is refused before any dbt run, with the same message and `reason: request`
  from both flags.

### Added

- **A BigQuery statement refused before it ran says so in `data.stage`, apart
  from one that ran and failed** ([#524]). Since [#480] both read
  `execution_failure`, which stays true of both, and nothing structured told
  them apart. A statement BigQuery would not plan (the dry run, or the job
  insert, answered 400) ran nothing, billed nothing, and will be refused again
  until it changes; one that planned and then failed at `job.result()` may have
  billed and can fail on the data. A host had to search the message for the
  request line google-api-core puts in front of the first, which depends on how
  a client library renders an HTTP error and is not a contract.
  `WarehouseQueryError` now carries `stage` (`StatementStage.PLAN` or
  `StatementStage.RUN`, importable from `exmergo_dex_core`), set at BigQuery's
  three raise sites and kept by `naming()`, and `error_for` puts it in the error
  envelope's `data.stage`, so every command and the CLI's catch-all carry it. A
  multi-statement `explore query` carries it per statement, beside that
  statement's `reason`. Downstream-visible and additive: `reason` and the error
  text are unchanged, the key is absent on every other error envelope and every
  other connector, and the profile's own aggregate statements still degrade on a
  refused dry run rather than raising.

### Security

- **The skill wrapper finds the engine from its own location and withholds
  credentials the engine never reads** ([#520]). `run.py` located the local
  `packages/dex-core` through `CLAUDE_SKILL_DIR`, so whatever controlled the
  environment could point uv at a different tree to build and run; it now uses
  the directory the script itself lives in, which is where the harness already
  found it. The engine (and the warm-up's uv) now runs with a copy of the
  environment that leaves out `CLICKHOUSE_CLOUD_API_KEY`,
  `CLICKHOUSE_CLOUD_API_SECRET`, `DEX_TEST_CH_CLOUD_API_KEY`,
  `DEX_TEST_CH_CLOUD_API_SECRET`, `GITHUB_TOKEN`, `GH_TOKEN`, and `GHRS_TOKEN`,
  plus `VIRTUAL_ENV` as before, and the wrapper no longer edits its own
  environment to do it. Every connector discovery variable still passes. One
  consequence: a private dbt package whose `packages.yml` authenticates with
  `env_var('GITHUB_TOKEN')` no longer resolves when `transform build` runs
  `dbt deps` through the skill; dbt's own `DBT_ENV_SECRET_GIT_CREDENTIAL` passes
  through and is the variable to use. The missing-uv refusal now leads with
  `brew install uv` and `pipx install uv` and links the uv docs instead of
  printing a `curl ... | sh` an agent might run, and each `SKILL.md` and
  `AGENTS.md` tell the agent to relay the install command, never run an
  installer itself. Reported by Sthenos Security.

- **`profiles.yml` is written owner-only, and a Snowflake private key file
  other accounts can read is refused** ([#523]). `transform init` and every
  apply that rewrites a `profiles.yml` now write it `0600` whatever the umask
  says, tightening an existing one too. dex renders only `env_var()` references
  and key paths there, but it is the file a password gets pasted into, and at
  the usual `0644` every account on the machine could read it. Snowflake
  discovery now refuses a `private_key_file` or `private_key_path` with any
  group or other permission bit, the rule `ssh` applies, naming the file, its
  mode, and the `chmod 600` that fixes it, before any connection is attempted.
  `connect test` reports it as `configuration`, and `transform init` refuses
  before rendering a profile. A path that does not resolve is left to the
  connector's own error, and Windows is not checked because its mode bits are
  synthesized. Reported by Sthenos Security.

- **Integration CI hands each long-lived credential to the one step or command
  that reads it, not to a whole job** ([#519]). The ClickHouse Cloud API key
  and secret sat in the `clickhouse_cloud` job's environment, and
  `preflight.sh` exported them again, so uv, pytest, dbt, and the engine all
  inherited a control-plane key only `clickhousectl` uses. One step now writes
  the key to owner-only files on `/dev/shm`, and the new
  `scripts/clickhouse_cloud/secrets.sh` hands them to each `clickhousectl` call
  (and to curl through a private config pipe) as a variable on that one
  command; a final step removes them. The scripts read the operator's bootstrap
  admin key and password the same way, from files named apart from the CI key's
  so neither can stand in for the other, and unset any copies still exported in
  the calling shell. Setup proves a newly minted key against a secrets
  directory of its own, so its readiness check and `--dogfood` run cannot pass
  on admin scope. The database passwords and the Snowflake dbt key pair moved
  the same way: Cloud's DSN and dev password and Redshift's `dbt_dev` password
  ride only on the step whose tests read them, and the Snowflake PEM is written
  to a file by a step of its own, so the transform suite's step holds only the
  path. Missing credentials still refuse the job rather than letting a suite
  skip green, and `preflight.sh` exits 2 naming the file it lacks. Reported by
  Sthenos Security.

- **The dogfood databases run digest-pinned with every capability dropped**
  ([#521]). `scripts/setup_postgres_dev.sh`, `scripts/setup_clickhouse_dev.sh`,
  and the Postgres job's service container now pin their image by multi-arch
  index digest and run with `--cap-drop ALL`, `no-new-privileges`, and pid and
  memory limits. The local containers run as the image's own user, so they need
  no capability at all; the CI service container keeps its root entrypoint and
  adds back only `SETUID` and `SETGID`, which that entrypoint needs to drop to
  `postgres`. ClickHouse's limits are measured rather than copied (it starts
  about 675 threads before serving a query and peaked near 1.9 GiB over the
  suite, so it gets 2048 pids and 4 GiB). The new
  `scripts/check_container_hardening.sh` checks fixed invariants with
  `docker inspect`, so a container missing any one, including one an older
  script left behind, is refused rather than reused (remove it with `--down`).
  Reported by Sthenos Security.

## [1.12.7] - 2026-10-08

### Changed

- **The skill bodies open with the procedure, and lookup detail moved into
  per-skill reference files** ([#489]). Each `SKILL.md` now starts with the
  explore, transform, maintain procedure and keeps every rule that changes what
  an agent does; per-flag and per-connector detail moved to
  `skills/<skill>/references/`. The Ossie `unknown_key` diagnostic now names the
  pinned spec version and carries both fixes inline instead of pointing at
  `PROVENANCE.md`, and the PyPI project description's links now resolve.

- **dex writes its PII stamp under `config.meta` and its tests under
  `data_tests:`** ([#490]). dbt moved `meta` under `config:`: a top-level `meta`
  still parses in dbt-core 1.11 but is deprecated, dbt Fusion rejects it, and the
  deprecation warning only fires when every adapter in the project is BigQuery,
  Databricks, Redshift, or Snowflake, so a DuckDB, Postgres, or ClickHouse project
  never saw it. A model entry carrying both forms is a dbt parse error, so a
  staging model dex scaffolded with a PII column broke `dbt parse` as soon as
  anyone added `config: {meta: ...}` to it.

  - `transform plan --scaffold` and `maintain reconcile` now stamp
    `contains_pii` and `pii_category` under model and column `config.meta`. The
    key names are unchanged, because tools outside dex read them.
  - Every reader of the stamp accepts both locations, preferring `config.meta`,
    so a project scaffolded by an older dex keeps working without a rewrite.
  - A `schema_yml` edit that leaves one model, seed, or snapshot entry with both
    a top-level `meta` and `config.meta`, or one entry or column with both
    `tests` and `data_tests`, is refused at plan time with the fix named rather
    than reaching `dbt parse`.
  - The scaffold writes `data_tests:`, dbt's current key. A test dex adds to a
    column that already has a list keeps that list's key; a column with no list
    takes the spelling the file already uses, and `data_tests` when it has none.
  - The keys the writers emit and the keys the semantic request gate accepts now
    come from one list. The gate also reads `pii_category` for the category it
    names in a refusal.
  - Messages that told a user to mark a dimension with `meta: {pii: ...}` now say
    `config: {meta: {pii: ...}}`. 

### Fixed

- **BigQuery's per-table billing floor no longer counts CTE names as tables**
  ([#508]). `query_estimate` floors a statement at 10 MB per distinct table it
  references, because that is BigQuery's minimum per table. A reference to a
  CTE parsed as a table too, so one physical table read through five CTEs
  floored at 60 MB, and every dbt data test on an ephemeral model, which dbt
  wraps in `__dbt__cte__` blocks, was priced the same way; on small dev data
  that inflation was the whole estimate, and it could push a run over a budget
  it fit. The names a statement defines as CTEs, at any depth, are now excluded
  before counting. A reference that carries a dataset or project is still a
  table whatever it is called, and a statement that reads no physical table
  still floors at one. The estimate stays an upper bound on what BigQuery
  bills: a statement never prices below its real floor, and no longer prices
  above it for the CTEs it names.
  
- **`transform plan --scaffold` says in `reason` what clears each refusal**
  ([#514]). Every scaffold refusal was one class, `ScaffoldError`, classified
  `request`, so a host branching on `reason` could not tell "run `explore map`
  first" from "qualify the name" from "edit the sources file" without parsing
  the message. The three setup refusals (no exploration cache, an object the
  cache does not hold, a table with no column profile) are now
  `ScaffoldPrerequisiteError`, a `PrerequisiteError`, and read `prerequisite`,
  as the same condition already did from `explore`. The sources-file refusals
  (a `_dex_sources.yml` the merge will not rewrite: invalid YAML, flow style,
  anchors and aliases, duplicate keys, a shape it does not expect) are
  `SourcesFileError`, a `ConfigurationError`, and read `configuration`: the
  call's input is fine and a person edits the file. An ambiguous name and an
  unknown macro stay `request`. Both subclasses are still `ScaffoldError`, so an
  existing `except ScaffoldError` catches what it did, and all three classes are
  importable from `exmergo_dex_core` rather than from the module that raises
  them.

## [1.12.6] - 2026-10-06

### Added

- **`transform test --mutate` says which survivors the dev data could ever tell
  apart** ([#466]). A surviving mutant is a defect no test caught, and for some
  survivors no test against today's data could have: an inner join where every
  key resolves, a window frame no partition is long enough to reach, a dropped
  status filter whose rows a join removes anyway. Those need a fixture that
  reaches the case, not another assertion, and the report could not say which
  was which. Each survivor is now compared with the unmutated model on the dev
  target and labelled in `equivalence`: `equivalent` when they produce the same
  rows, `distinguishable` when the data already differs, with the counts that
  established it (`only_in_mutant`, `only_in_baseline`, `mutant_rows`,
  `baseline_rows`). Distinguishable survivors are listed first, and
  `suggested_test` follows the label: a fixture for an equivalent survivor, an
  assertion over the data for a distinguishable one. Both kinds still count as
  survived in `score`, since a fixture can catch either.

  **Counts only, never a row.** The comparison fingerprints every row of each
  side, counts the fingerprints as a multiset, so a mutant that only duplicates
  rows still differs, and returns four integers. It runs through `dbt show` on
  the same dev target the tests ran on, and anything back other than exactly
  those four counts is treated as a comparison that did not run.

  **The model has to reproduce itself first.** Before any survivor is compared,
  the unmutated model is compared with itself. A `random()`, a uuid or a
  `row_number()` over ties fails that self-check, and no survivor is labelled
  rather than every one reading as different. `data.equivalence` reports the
  self-check and the tally.

  **Free on DuckDB, opt-in and priced once elsewhere.** On DuckDB it runs
  unasked. On BigQuery and Snowflake it needs `--check-equivalence`, and the
  comparisons join the batch's one estimate, priced as if every mutant survives,
  so the run still confirms once. `--no-check-equivalence` turns it off
  anywhere. Postgres, Databricks, ClickHouse and Redshift report survivors as
  `not_checked` until dex has a verified whole-row comparison for them. Also
  available as `DexEngine.test_mutations(model, check_equivalence=...)`.

### Fixed

- **`transform test --mutate` prices each mutant as its own statement** ([#466]).
  The batch estimate was meant to splice each mutant into each test's compiled
  SQL, so a mutant that widens a scan prices higher than the model it came from.
  It spliced the mutant's dbt file instead, whose `{% raw %}` blocks and
  `{{ ref() }}` calls no SQL parser reads, so every mutant fell back to the
  baseline's price: the BigQuery estimates showed one identical line per
  mutant. Live, on a date-partitioned source, dropping the partition filter now
  prices at 202 MB and negating it at 229 MB, against a 136 MB baseline.

- **Snowflake quotes the 60-second resume minimum once per command, not once
  per priced statement** ([#466]). A command that priced several statements
  against a suspended warehouse added the floor to every one of them. Mutation
  coverage prices every test of every mutant, so a 39-statement batch quoted
  2,379 seconds, of which 2,340 were floors, and was refused at a 300-second
  budget it fit in. The same fix Redshift already carries for its wake minimum:
  the floor is quoted once, and charged once, by whichever statement runs first.

- **`dex demo` writes into `--repo-root`, not the directory it was run from**
  ([#509]). The demo built its target from the positional argument alone, so
  `dex --repo-root R demo` wrote `dex_demo.duckdb` and `.dex/config.yml` into the
  process's current directory and never touched `R`. Nothing reported it: the
  envelope's `path` and `created` were relative and read as correct, and a
  checkout that ignores both files kept `git status` clean.

  A relative target now resolves against the `--repo-root` directory, on either
  side of `demo`, so the command writes what `cd R && dex demo` would. That is
  the directory as given, not the project root dex walks up to, so a config
  above `R` is still left alone with a warning rather than shadowed. `path`,
  `created`, and the config diff stay relative to that directory, the way
  `transform init` reports its files. The printed next steps carry the same
  `--repo-root`, because without it the cache `explore map` writes would land in
  the current directory one command later, and any `--path` they name is
  spelled from the caller's shell. An absolute target, and `dex demo` with no
  `--repo-root`, behave as before.

## [1.12.5] - 2026-10-02

### Fixed

- **`transform build --verify` judges the dev schema a first build creates, and
  judges a rebuild on the row counts dbt just wrote** ([#484]). `--verify` reads
  the dev namespace dbt writes into, and dex resolved and listed it while
  pricing, before dbt had run. Measured on Snowflake:

  - A dev schema that did not exist yet failed to resolve, and every node of
    the build was reported as unpriced, including nodes that read only
    sources. The estimate came to 0 seconds. Once confirmed, dbt built and
    billed, and the listing raised: the envelope said `error`, `data` was
    empty, and the build's seconds never reached the spend ledger.
  - A dev schema that existed but was empty was listed empty, and row
    population was suppressed as "outside dex's read scope" for relations
    that were in it.
  - A rebuild was judged on the catalog row counts listed before dbt rebuilt
    the table. A rebuild that introduced a fanout (4 customers to 6 rows) read
    clean, and the rebuild that fixed it was still reported as `row_fanout`.

  The same timing affected Databricks, Redshift, ClickHouse, and Postgres
  wherever pricing lists the inventory. On BigQuery, pricing is a dry run and
  the listing is not cached, so only a `dev_dataset` no model lands in (every
  model built into a custom schema) failed, raising after the build.

  The dev namespace is now held apart from the committed allowlist and read for
  the one command that asks. It need not exist: before a first build it reads
  as empty, and a committed entry that names nothing is still refused. Once dbt
  has run, the adapter forgets what it listed, so the sweep judges what dbt
  wrote. A listing that still fails after the build becomes a row-population
  suppression rather than an error, so the build's result and spend are always
  reported. An allowlist that already covers the dev namespace (the whole dev
  database) reads it once, where before it was appended as text and failed on
  a first build. `--scope` narrows the sources and no longer drops the dev
  namespace from a verified build.

  Two behaviors change. `--scope` naming the dev namespace is now outside the
  committed allowlist like any other namespace, so a verified build given one
  reports the refusal as its row-population suppression. The suppression for
  relations dex cannot see no longer advises adding the dev namespace to the
  source allowlist: `--verify` reads it without that. A dev namespace added to
  `<connector>.databases`, `schemas`, `catalogs` or `datasets` on that advice
  can be removed, and while it stays it is a committed entry, refused whenever
  it names nothing.

- **`explore profile` no longer reports a key of short codes as mixing value
  shapes because some of them are spelt in the letters A to F** ([#481]). A
  table keyed by day and ISO country code was reported as *"country is a
  candidate key but mixes value shapes: 11% 2-character hexadecimal, 89%
  other"*, on a column where every value is a two-letter code. Fifteen codes
  (AD, AE, AF, BA, BE, CA, DE, EC and seven more) use only the letters A to F,
  and the hexadecimal shape tested the character set alone, so they counted
  as hex. The same went for airline seats (`12A` through `40K`), grid
  references, and three-letter currency codes such as `CAD`. A value now counts
  as hexadecimal only at 8 characters or more. Below that, ordinary codes are
  spelt in the hex alphabet by chance often enough to clear the 5% share the
  note reports from (a random two-letter code is 5.3% of the time); at 8 the
  chance is 0.15%, and 8 hex characters (32 bits) is the shortest hex id in
  common use. md5, sha1, sha256, dashless UUIDs and mixed-length hex columns
  are reported exactly as before.

  A hex value shorter than 8 characters now counts as `other` instead, so a
  population of short hashes (7-character git short SHAs, say) mixed into a
  numeric key is still reported, as `90% numeric, 10% other` rather than `90%
  numeric, 10% 7-character hexadecimal`. The only mix that stops being reported
  is a short code split across the two groups by its spelling.

  The note's consequence clause now follows the groups it reports. *"casting to
  a number or comparing numerically will silently drop the non-numeric
  group(s)"* is kept, word for word, whenever a numeric group is one of them. A
  mix with no numeric group (md5 hashes beside slugs, UUIDs beside sha1 hashes)
  had the same warning about a cast nobody makes, and now ends with *"a join or
  filter written for one shape will silently miss the other group(s)"*.

- **`maintain verify` runs its relation-existence and grain checks on a project
  format that is not dbt** ([#479]). `verify` resolved the dbt project
  directory before it consulted the project format, so a repository configured
  with another format (`dagster-dex`, say) and no dbt project had every check
  suppressed with *"maintain verify needs a dbt project"*. The command answered
  `ok` with no findings, and a model the format declared but the warehouse did
  not hold went unreported, although `maintain snapshot` read the same format on
  the same root. `no_relation` and `grain` were already computed from the
  format's declarations, past the one call that refused.

  `verify` now reads the project format first. For a format other than dbt,
  `no_relation` and `grain` run from the model relations it declares, and the
  five checks that read dbt's `target/` artifacts (`compile`, `build_status`,
  `row_population`, `column_contract`, `join_contract`) are suppressed with
  *"the '<name>' project format does not provide dbt target/ artifacts"*. On a
  dbt project the checks run as before, and `warnings` now also carries the
  project's declaration notes, such as a manifest older than the model sources.

  A repository on the dbt format with no dbt project still has every check
  suppressed, under new reasons: the five artifact checks report *"dbt target/
  artifacts are unavailable"* with the project error, and `no_relation` and
  `grain` report *"the project format returned no readable project
  declarations"*. `row_population` is now listed among them, where before it was
  missing from `suppressed`.

## [1.12.4] - 2026-09-30

### Security

- **The `clickhouse_cloud` integration job installs `clickhousectl` from a
  pinned, checksum-verified GitHub release asset instead of piping
  `https://clickhouse.com/cli` into a shell** ([#471]). The job's environment
  holds four ClickHouse Cloud secrets, and the old installer ran whatever that
  URL returned, unpinned, since it also resolved `releases/latest` from the
  GitHub API at run time. The install step now downloads the pinned version's
  bare `x86_64-unknown-linux-musl` binary from its GitHub release URL,
  verifies its sha256 (read from the release's own asset digest, committed in
  the workflow as `CLICKHOUSECTL_SHA256`) with `sha256sum -c` before doing
  anything else with it, and only then installs it to `$HOME/.local/bin` and
  adds that to `PATH`, exactly as before. No tarball, so no extraction step
  either. Bumping the pinned version is a deliberate two-value edit
  (`CLICKHOUSECTL_VERSION` and `CLICKHOUSECTL_SHA256`, the latter re-read from
  the release rather than copied from anywhere else); Dependabot does not
  track a version held in an `env:` key, so nothing proposes this bump
  automatically. The job's trigger, repository gate, environment binding, and
  inherited permissions are unchanged; only the install step is touched.
  Reported by Sthenos Security in the same CI/CD supply-chain review as
  [#472].

- **Every third-party GitHub Action is pinned to a full commit SHA, with
  Dependabot proposing the bumps** ([#472]). A mutable tag (`actions/checkout@v4`,
  `astral-sh/setup-uv@v5`, and five others, 41 occurrences across
  `.github/workflows/`) can be moved to different code by the action's owner or
  by anyone who compromises them, and the next run executes that code with the
  job's token, secrets, and OIDC permissions. `release.yml`'s `publish` and
  `publish-stub` jobs (PyPI Trusted Publishing) and `integration.yml`'s cloud
  jobs (OIDC federation into GCP, Snowflake, Databricks, and AWS, plus four
  ClickHouse Cloud secrets) carried the highest exposure, but every workflow is
  pinned so the rule has no exceptions. Each `uses:` now names a 40-character
  SHA with the tag it resolves from kept as a trailing comment (`@<sha> # v4`);
  `.github/dependabot.yml` adds the `github-actions` ecosystem on a weekly
  schedule, grouped into one PR so a week of pin bumps does not arrive as a
  dozen. No workflow's triggers, permissions, or environment bindings changed,
  and no action was upgraded: this is a pin, not a version bump. Reported by
  Sthenos Security in a CI/CD supply-chain review of v1.12.3.

### Fixed

- **A versioned dbt model is verified as its own model, and named with its
  version, in `transform build --verify` and `maintain verify`** ([#478]). dbt
  writes a versioned model's id as `model.shop.dim_customers.v2` and keeps its
  `name` as `dim_customers` across every version. dex read a model's name off
  the last segment of that id in some places and off the shared `name` in
  others, and neither tells two versions apart.

  Reading the last segment put `v2` in the `--verify` scope, which matches no
  model, so the version dropped out of row population without a note. A build
  of only versioned models was then suppressed as "no model this build ran
  could be lined up against a driving parent", which names the wrong cause.
  Measured on dbt 1.11 against DuckDB, BigQuery and Snowflake: a `dim_customers`
  v2 that fans out 4 rows to 5 was reported by none of them, and was reported
  as `row_fanout` on `dim_customers.v2` once fixed.

  Reading the shared `name` collapsed the versions onto one entry, and the last
  one read won. With `dim_customers_v1` dropped from the warehouse, whole-project
  `maintain verify` reported no `no_relation` finding at all, because v1 was
  being checked against v2's relation. Two versions in one compile overwrote
  each other in the per-node build estimate, so the breakdown summed to less
  than the total. Findings and notes named `dim_customers` without saying which
  version.

  A versioned model is now labelled `dim_customers.v2` wherever a model is
  named: the build's `nodes`, the per-node estimate, the `--verify` scope,
  finding identifiers, notes and build evidence. This is dbt's own spelling,
  from `fqn`, `dbt ls` and `--select`. The latest version carries its version
  too, since two versions are two relations. Unversioned models read exactly
  as before. The `--verify` sweep is scoped by unique id, so a build of
  `dim_customers.v2` never judges `dim_customers.v1`. As with dbt's own
  selector, `maintain verify dim_customers` selects every version and
  `maintain verify dim_customers.v2` selects one. A relationships test written
  `to: ref('dim_customers')` resolves to the version dbt resolved it to (the
  latest), read from the test's dependencies rather than from the string.

- **`explore query` on BigQuery reports a statement the warehouse will not plan
  as `execution_failure` with BigQuery's own message, not as `internal`**
  ([#480]). The execution door already typed the refusal it meets from
  `job.result()`, so an invalid statement that got as far as running answered
  `execution_failure`. A statement BigQuery refuses to plan never gets that far:
  it fails on the free dry run first, during the cost handshake, where the
  `BadRequest` left the adapter untyped, reached the CLI's last-resort handler,
  and was classified `internal`, "not a deliberate dex refusal". A host
  branching on `reason`, as the enum invites, could not tell BigQuery refusing
  the statement from a crash, and retried it. The dry run behind
  `query_estimate` and the preflight inside `run_query` now raise the same
  typed refusal `_run` does. The profile's own aggregate statements are
  unchanged: their callers degrade to metadata on a refused dry run rather
  than failing the profile, and still do.

- Databricks `from_json()` inside an unnest remains supported when SQLGlot
  parses it as `FromJson`, as in 30.19.0. Older parser versions remain
  supported, and PII, nested subqueries, and unapproved functions retain
  their existing firewall checks.

- **`transform plan --scaffold` merges into the shared sources file instead of
  reprinting it, so scaffolding a source one table per call no longer drops the
  ones an earlier call added** ([#439]). `_sources_edit` built
  `models/staging/_dex_sources.yml`'s whole body from only the current call's
  tables and emitted it as a full-file replacement, so a second `--scaffold`
  call for a different table produced a plan whose diff declared that table
  alone. The earlier tables' staging models still `ref()`'d sources the file no
  longer declared, and the next build refused with a dangling `source()`.
  Passing several tables to one call was always correct (`--scaffold` is
  `action="append"`); only the sequential shape, natural for an agent
  scaffolding a project table by table, lost them, and the deletion sat
  beneath a routine-looking create in the same diff, easy to approve past.

  Missing declarations are inserted into the existing YAML, preserving source
  names, database settings, table identifiers, tests, comments, and ordering.
  Sources sharing a physical schema remain separate. Invalid YAML and shapes
  that cannot be safely extended are refused rather than regenerated.
  Re-scaffolding a table the file already declares now produces no edit for it
  at all, not even a reordering. A `--scaffold` run before any dbt project
  exists is unaffected: there is nothing yet to merge with.

### Added

- **`explore profile` adds a severity-ordered `findings` array so a column
  worth acting on is no longer indistinguishable from every other column's own
  `null_fraction`** ([#291]). On a reference 107-column staging table, 89
  columns had a non-zero null fraction and 11 sat at exactly 1.0; every one of
  those 89 was reported identically, as a number on a column object, with no
  ordering and no verdict. A 103-trial agent run showed the cost: the string
  `null_fraction` appeared 438 times across one task's transcript, and the
  task still failed on a NULL in a required output column, because dex had
  the answer and never said which of the 89 numbers it was.

  Three checks, each producing a `ProfileFinding` (`column`, `code`,
  `severity`, `detail`): a column **entirely** NULL in a table that has rows
  (`fully_null_column`, high severity, the visible symptom of a join that
  matched nothing or a rename that missed); a column **mostly** but not
  entirely NULL, at or above `profile_high_null_fraction` (default 0.95,
  configurable in `.dex/config.yml`) (`mostly_null_column`, low severity, a
  quieter band since a near-miss is frequently legitimate sparse data); and a
  column the detected or declared **grain** depends on that the warehouse
  still allows to be NULL (`nullable_grain_column`, medium severity, a
  structural risk to that grain regardless of whether any row is null today).
  The list is sorted high severity first, so a caller reading only the front
  of it still sees what matters most.

  Deliberately additive: every column's own `null_fraction` is unchanged, and
  `findings` sits beside `data_quality`'s free-text notes rather than
  replacing them. Shared with `explore map`'s annotation pass, so the same
  three checks run wherever grain is detected, though only `profile`
  serializes them today.

  `CACHE_SCHEMA_VERSION` moves to 5. An older engine reads a version-5 cache
  fine (an unknown key is ignored); a current engine handed a pre-5 profile
  would read an empty `findings` as "nothing found" rather than "never
  computed", so a pre-5 profile is treated as stale and re-profiled once, the
  same way the version-4 upgrade healed itself.

- **`maintain verify` reports a model's own equality joins whose keys have no
  value overlap** ([#228]). Every equality join reachable from a selected
  model's compiled SQL, not only ones on its single driving-parent chain
  (a join inside a CTE that is itself joined in later is visited too), is
  measured with the exact overlap probe `explore relationships --verify`
  already runs (`explore.relationships.verify_relationships`), applied to a
  join the project actually wrote rather than one dex inferred or declared.
  A join at or near a complete orphan rate is `join_zero_overlap` (high
  severity, the most damaging and least visible defect this sweep can
  report); one with real but non-catastrophic orphans is `join_orphans`
  (medium), which is also where a left join whose right side is legitimately
  sparse lands, reported at its measured fraction rather than characterized
  as broken. `JOIN ... USING (col)` is recognized as the equality it implies,
  the same as a written `ON`. A join whose condition is not a plain
  conjunction of column-to-column equalities (an `OR`, a range predicate, a
  condition mixing a real equality with something else) is skipped rather
  than probed as a partial key, since a probe built from only part of the
  real condition can under- or over-report the true orphan rate; the skip is
  named in `warnings` rather than silent. A composite equality (`ON a.x =
  b.x AND a.y = b.y`) is measured as one combined key, not two independent
  single-column probes, which would answer a different and generally wrong
  question. A self-join is only excluded when both sides are the literal
  same key on the same relation (`t.col = t.col`, which matches every row
  against itself by construction); one on different columns (`employees.
  manager_id = managers.id`, both reading `employees`) is a real, checkable
  join. A join whose key passes through a CTE that renames or computes it
  (`select customer_id as cid from orders`), or that projects it from a
  relation the CTE itself joins rather than its FROM (`select o.order_id,
  c.region_id from orders o join customers c on ...`), is resolved to the
  physical relation and column the rename or projection actually reads,
  through as many CTE or inline-subquery hops as it takes, rather than
  probing a column name the wrong relation does not have; a computed
  projection, or a `select *` spanning more than one relation a plain name
  could have come from, is unresolvable and the join is skipped instead of
  guessed. If any one column in a composite key cannot be resolved this way,
  the whole join is skipped, not just that column: probing the pairs that
  did resolve is a narrower, different question from the join's real
  condition, and can read a genuinely broken join as healthy. A join inside
  an inline subquery (`select * from (select ... join ...) x`), not only one
  inside a named CTE, is visited too. `JOIN ... USING` is only turned into a
  candidate when exactly one relation is already in scope to pair it
  against; chained (`... JOIN b USING (x) JOIN c USING (y)`, where `y` is
  `b`'s own column, not the original FROM's), which relation actually
  carries the column is a schema question the SQL text alone cannot answer,
  so it is skipped rather than guessed against the original FROM table.

  A table reference sharing a CTE's own short name but qualified with a
  schema or database (``main.orders`` beside a CTE literally named
  ``orders``) is never mistaken for a self-reference back into that CTE,
  since a CTE can only ever be referenced unqualified. A model's compiled
  SQL that is itself a `UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT` has every
  branch walked for its own joins independently, not only the outermost
  scope (which a set operation does not have a FROM/JOIN of its own to
  read); the same is true one level down, when a CTE or an inline subquery's
  own body is itself a set operation (`with x as (select ... join ... union
  all select ...) select * from x`) rather than a plain SELECT, since a join
  written inside one of its branches is a join the project wrote regardless
  of what the CTE as a whole looks like. A CTE or subquery that filters or
  aggregates before a join reads it (`select * from customers where active
  = true`) is resolved no further and the join is skipped: probing the
  whole physical table when the project's own SQL joins against only a
  subset of it can report a join healthy that has zero real overlap once
  the filter is honored. A column read directly off a set-operation CTE
  (rather than a join written inside one of its branches) is unresolvable
  the same way: different branches can read the "same" output column from
  entirely different relations, so there is no single physical source to
  resolve it to. `join_contract_plan` parses each model's compiled SQL in
  the connector's own dialect, `row_population_plan`'s existing parameter
  and existing reasoning: compiled SQL is written in the project's real
  warehouse dialect, and parsing it as DuckDB regardless on every other
  connector is silently wrong at best, a parse failure at worst.

  `sql_shape.equality_column_pairs` is a new shared primitive (the raw
  columns behind `equality_columns`'s existing rendered-text pairs), and
  `sql_shape.conjunctive_equality_pairs` builds on it to also respect the
  condition's Boolean structure, both needed because attributing a join
  predicate to the two relations and columns it actually equates needs more
  than rendered text.

  The overlap probe is a real warehouse scan, priced and offered the same
  way row population's row counts already are, not taken outright. Since
  `VerifyResult.pending_offer` holds only one offer and both row population
  and join contract can each need a scan on a metered connector, the two
  share one combined handshake naming both axes, so confirming buys what the
  estimate actually described instead of a metered connector silently seeing
  only whichever axis asked last.

### Changed

- **`ProjectDefinitions` keeps models and sources in separate maps** ([#478]).
  `model_relations` now holds only what the project builds, keyed by the model's
  label, and a new `source_relations` holds what it reads (`source.table` for
  dbt). A dot in a key used to be what told a source from a model, and
  `maintain verify` dropped every dotted key before checking models, which a
  versioned model's label would have been caught by. The Ossie semantic
  source's datasets, which a document reads and never builds, now arrive in
  `source_relations` as well. A third-party project format that put sources
  into `model_relations` should move them to `source_relations`, or `maintain
  verify` will check them as models.

## [1.12.3] - 2026-09-15

### Fixed

- **`explore profile` no longer offers composite keys that are artifacts of a
  near-unique column or of a continuous measure, ranks the ones it does report,
  and says why for each** ([#292]). On a 2,037-row orders table where `order_id`
  held 1,927 distinct values, the profile returned five candidate keys and
  elected a grain out of them: `order_id, customer_id`, and then `CREATED_AT`,
  `SUBTOTAL`, `GRAND_TOTAL` and `UPDATED_AT` each paired with `order_id`. Four
  of the five were one fact wearing four hats, that `order_id` is unique on all
  but 110 rows so any wider column completes it. `(SUBTOTAL, order_id)` is not
  a grain: it is the observation that two rows sharing an order id happened to
  differ in their subtotal. The list carried no order, so a caller could not
  tell the real key from the filler, and the one thing worth saying, that this
  table has duplicate order ids, was the one thing the profile did not say.

  The same bug shipped in the demo warehouse, where `order_items` reported a
  grain of `(unit_price, order_id)`: a `DECIMAL(10,2)` money column paired with
  a foreign key, on a table whose actual story is 1,000 duplicate
  `order_item_id` rows from a double-loaded batch.

  Two exclusions, both applied before a pair is priced. A pair whose member is a
  **continuous measure** is dropped, because a measurement's cardinality grows
  with the table and it completes a partner by arithmetic rather than by
  meaning. A pair **anchored on a column already unique on almost every row** is
  dropped too, unless its partner has a domain bounded by the fanout rather than
  by the table: a few duplicate order ids separated by a three-value line number
  really is that grain, where any wider partner separates them by accident. A
  near-unique timestamp gets no such exception, since a per-row event time is
  not an entity whose rows a position column enumerates. Neither rule applies
  below a fixed row floor, where every column looks near-unique and every
  measure looks continuous, so a small table has everything asked as before.

  The measure test reads a declared type with an explicit nonzero scale, and a
  measure-name vocabulary above a modest cardinality bar. The vocabulary is not
  decoration: Snowflake's `SHOW COLUMNS` renders every `NUMBER` as the bare
  token `FIXED` with the scale dropped, and BigQuery `NUMERIC` carries no scale
  either, so on those connectors the type test goes silent by design and the
  name is the only signal left. A name never decides alone, because `quantity`,
  `amount` and `total` are legitimately low-cardinality members of real fact
  grains.

  Where nothing survives, `grain` is `null` and the profile names the near-unique
  column with its counts, including how many rows would have to be removed for
  it to be unique (`order_id is not unique: 1927 distinct over 2037 rows (110
  rows would have to be removed for it to be unique, so it is unique for 94.6%
  of rows)`). That figure needs no new measurement: it is the non-null row count
  less the distinct count. It is phrased as rows to remove rather than as "110
  duplicate order ids" because the arithmetic counts surplus rows and not values
  that repeat, and the two differ. Two long-standing imprecisions in that
  sentence are fixed with it: the surplus was computed against the total row
  count rather than the non-null count, overstating it on a nullable column, and
  it carried a `~` even when derived from two exact numbers. The marker now
  follows the arithmetic, and a percentage that would round to `100.0%` prints
  `>99.9%` rather than contradicting the sentence it sits in.

  Suppression is not silence. One new field, `key_evidence`, carries an entry
  per combination the profile considered, each with its `columns`, a `status` of
  `reported` or `suppressed`, and the `reason` in the profile's own words; the
  reported entries are in the same order as `candidate_keys`, which is the
  invariant that keeps the two from drifting. `data_quality` states the
  suppression too, and deliberately names only the anchor: a column named in a
  note is kept in the serialized `columns`, so naming the filler would drag four
  columns back into a payload that already elides them correctly.

  Field-visible beyond `explore profile`, because five things read
  `candidate_keys`. `explore diagram` stopped marking a money column `PK`, and
  `order_id` on the demo's `order_items` reads `FK` rather than `PK`.
  `explore map`'s best-ranked `candidate_key` and its column roles no longer
  point at filler, while a column named by a suppressed entry stays in the
  notable set with no role, so a map that reports duplicates in a column still
  lists it. `transform plan --scaffold` reads `candidate_keys[0]` to decide
  which columns get tests, so a scaffolded `schema.yml` no longer puts
  `not_null` on a money column. And `maintain grain` re-probes every composite
  in `candidate_keys` on every run, billed on metered connectors, so four
  artifacts per table stop being a recurring charge. On the demo the pairs
  actually probed fall from five to two. A declared grain still overrides all of
  it, and both declared-grain notes now state their origin even when there was
  no heuristic grain to disagree with, so a declaration that fills a gap says so
  rather than applying silently.

  `CACHE_SCHEMA_VERSION` moves to 4. An older engine reads a version-4 cache
  fine, since an unknown key is ignored; the direction that breaks is a current
  engine reading a version-3 one, where a suppressed combination still reads as
  a ranked candidate and an empty `key_evidence` is indistinguishable from a run
  that suppressed nothing. Rather than warn about it, the profile freshness gate
  now treats a pre-4 profile as stale, so the first `explore profile` or
  `explore map` after upgrading re-scans and the cache heals itself. The
  `explore query` degradation on an older cache is unchanged and still refuses
  nothing.

  Deliberately unchanged: no flag. The issue's position is that a spurious key is
  worse than nothing, so there is no opt-out to talk past it, and none is needed
  since `key_evidence` hands back every suppressed combination and its reason in
  the same payload. No `probed` boolean either, because the probe's existing
  budget notes already say when it did not run, and duplicating them into a
  field would be growth for nothing. `key_evidence` is not in `explore map`'s
  payload, which is budgeted per object; the full ranking belongs to the command
  whose subject is one relation in full. The demo warehouse's data is untouched,
  since its determinism is a contract and it is the reproduction rather than
  something to fix.

### Changed

- **The PII policy and the cost guard each have one document, and every other
  document links to it.** Both guardrails cut across every connector, command and
  backend, so neither had an owner: the PII blocking threshold was stated in five
  places in four wordings, one paragraph about auto-profile pricing was copied
  verbatim into five connector references, the `--confirm` handshake was fully
  restated in roughly thirteen files, and the hosted dbt Cloud exception appeared
  ten times across seven. `references/pii-policy.md` and
  `references/cost-controls.md` now own the policy, the constants and the
  end-to-end flow. Connector references keep their own cost models, which are
  genuinely per-warehouse, and `references/storage.md` keeps the store protocol a
  backend implements, which is a different reader's question. `AGENTS.md`
  guardrails 4 and 6 state the invariant and point.

  Two behaviors that lived only in this changelog are now documented: the
  `pii_overrides` mismatch warning that `explore profile` and `explore map` both
  emit, and the `column_name` plus `scope` pattern form of an override entry.

  The three skills keep their copies, because `npx skills add exmergo/dex`
  installs each one standalone with no engine repository to link into. What they
  no longer carry is the constant: a skill states the consequence ("below the
  blocking threshold it projects with a warning") and names the file that states
  the number, so a skill can go stale on wording but not on the threshold.

  `packages/dex-core/tests/test_docs_policy.py` holds this in place. It asserts
  that any document stating the threshold states the engine's
  `PII_BLOCK_CONFIDENCE`, that the set of files allowed to state it has not grown,
  that the shared cost prose lives in one file, that every connector's
  `session_ceiling` example keeps one wording, and that relative links between
  documents resolve. `packages/dex-core/README.md` is deliberately untouched: the
  PyPI package ships without `references/`, so that file stays self-contained.

### Added

- **`transform test --mutate <model>` measures whether a model's tests would
  catch anything** ([#232]). A suite that passes proves the tests ran, not that
  they would object if the model were wrong, and no count distinguishes the two:
  a `not_null` on a surrogate key and a unit test pinning the arithmetic both
  read as "tested". This plants one standard analytics defect at a time in the
  model's compiled SQL (a boundary flipped, a filter dropped or negated, an
  inner join swapped for a left join, a `CASE` branch removed, a ratio inverted,
  a window frame shifted, `sum` reporting a `max`), runs the model's own generic,
  singular and unit tests against each, and reports which defects nothing caught.
  Each finding is written as the defect rather than as a diff, and carries the
  test that would catch it, because the reader's next action is to write a test.

  **Nothing is written and nothing is materialized.** Every mutant is built in a
  throwaway copy of the project as an ephemeral model, so dbt inlines it into
  each test and creates no relation: the project is byte-identical afterwards and
  the dev namespace holds exactly what it held before. The dogfood checked both
  on all three warehouses. The run uses `dbt test` rather than `dbt build`,
  which is load-bearing: under a build, one failing unit test marks the model
  skipped and that skip cascades onto every data test attached to it, so every
  mutant would read as caught and nothing would be learned about the data tests.

  **The batch is priced and confirmed once.** On a metered connector each mutant
  is priced as the statement the warehouse will actually run, by splicing it into
  each test's compiled SQL rather than multiplying the baseline, because a mutant
  that drops a partition predicate scans more than the model it came from. One
  estimate names `(baseline)` and each mutant; one `--budget` covers the run. A
  budget that runs out partway stops the run and reports the remainder as
  `not_run` rather than overspending. Capped at 20 mutants, ordered round robin
  across the defect classes so a cap stays representative, with whatever it cut
  reported per class.

  **Every verdict is relative to what already passed.** A test failing before
  anything was mutated is excluded and named, so a suite measured against its own
  broken tests cannot come back looking clean, and a run where nothing passes at
  baseline is an error rather than a clean sweep. A mutant the warehouse refuses
  outright is reported as `rejected` rather than `killed`, since a build would
  have failed on it anyway and counting it would flatter the suite.

  Also available as `DexEngine.test_mutations(model)`.

- **A cross-skill, externally authored triggering corpus for the Tier-2 eval
  harness** ([#216]). Each skill's own `evals.json` `positive`/`negative` list
  is written by whoever wrote the description it tests, at the same time,
  and checked with every other skill disabled; neither weakness is visible
  from inside that suite. `evals/corpus/ade_bench_triggering.json` sources 30
  real analytics-engineering requests from
  [dbt-labs/ade-bench](https://github.com/dbt-labs/ade-bench) (Apache-2.0),
  hand-labeled with the skill each should fire (or `none`), and run with
  every skill available at once, one live call per prompt rather than one
  per prompt-per-skill.

  `python -m evals --corpus evals/corpus/ade_bench_triggering.json` reports
  per-skill precision and recall plus which cases missed, and always exits
  0: it is a measurement against externally authored prompts, not a release
  gate, since the initial pass rate is expected to be low and that is the
  signal the corpus exists to produce.

  `Classifier.classify` reports every skill marker a call finds, not a single
  winner: a prompt where two skills both fire is real evidence of cross-skill
  contamination, and picking one silently would hide exactly the failure
  mode this corpus exists to catch. A per-call failure is caught by the
  classifier itself and recorded per case, excluded from precision/recall;
  a setup failure (the `claude` binary missing) is left to propagate
  immediately instead, so it aborts the run once with the existing
  prerequisite message and exit code 2, rather than being recorded as 30
  separate case errors while the command still reports a clean exit.

- **`maintain verify` reports a built relation whose grain is not unique**
  ([#229]). For every selected model, the intended grain is determined from a
  declared `unique` test, a declared composite `unique_combination_of_columns`
  (checked only when no single-column test exists for the model), or a
  semantic model's declared primary entity (checked only when neither dbt
  test exists), each verified with a real distinct-count scan against the
  built relation. A model with no declaration at all falls to a free naming
  heuristic instead: an `id`/`<entity>_id`-shaped column is checked with an
  approximate distinct count first, escalating to an exact scan only when
  already close to unique, so a column nowhere near unique is reported
  straight from the cheap approximate count rather than paying for an exact
  scan to confirm what is already obvious. A broken grain reports
  `grain_broken` with the duplicate count; a model whose true grain the
  heuristic could not find (a composite with no declaration, say) is named
  once in the summary notes as unknown, never reported broken; a proven
  unique grain reports nothing. The finding's `exact` flag is honest about
  which of the two: `True` for every declared check and every heuristic
  check the near-unique escalation reached, `False` only for the one case a
  verdict rests on the approximate count alone.

## [1.12.2] - 2026-09-09

### Fixed

- **`explore map` now carries the `pii_overrides` mismatch warning that
  `explore profile` already emitted** ([#448]). `_override_mismatches` warns
  when an exact entry names a column its table does not have, or a pattern
  entry's scope matches profiled tables and none carries the named column;
  `profile` was its only caller, and `map` built its own `warnings[]` from
  carry-forward, `--verify` and overlap warnings alone. A host that schedules
  `map` and runs `profile` by hand therefore had no scheduled run that could
  say a column rename had left an override pointing at nothing: the override
  silently stopped clearing, the renamed column came back under the
  classifier's default flag, and the one command that said so was the one
  nothing scheduled. `map` now extends its warnings with the same call over
  the composed set (fresh and carried profiles alike), placed after the
  overlap warning and before the result is built, so both entry forms reach
  `map`'s `warnings[]` with the text `profile` uses and a host matching on
  the `pii_overrides` prefix reads one contract. No new result field: the
  issue names a `MapResult` field for orphaned entries as the better shape
  for a host, and that is a larger downstream-visible change than this one.

### Added

- **`maintain verify` reports a built relation whose columns diverge from its
  declared schema.yml contract** ([#230]). For every selected model that
  declares columns, the model's actual built columns (read free, from
  `adapter.table_metadata`, the same schema-only lookup `missing_relation_
  findings` already uses) are compared against the compiled manifest's own
  declared set, in both directions, plus a type check where a type is
  declared. A documented column the relation does not have is a real defect
  (`column_missing`, high severity); an undocumented column is a
  documentation gap (`column_undeclared`, low); a type that disagrees ranks
  between the two (`column_type_mismatch`, medium). A model with no
  `columns:` entry at all reports nothing per model, and how many such
  models were considered is named once at the summary level rather than
  repeated per model.

  Shares its comparison logic with #214's plan-time check rather than
  duplicating it: `dbt_project.column_contract_divergence` is the one set-math
  primitive both `transform plan`'s authored-SELECT-list comparison and this
  built-relation comparison call, differing only in where each side's names
  and types come from (a static SELECT list carries no type information at
  all, so #214's call into it never resolves a type mismatch). A project
  that does not compile suppresses this the same way it already suppresses
  build-status and no-relation findings, since a finding computed from an
  untrustworthy manifest is not a finding at all. `maintain verify <object>`
  narrows the check to the object named, the same as the command's other
  finding classes: a model outside the request is neither read against the
  warehouse nor named in the summary notes, and its finding now carries the
  model name as its identifier like every other finding class here already
  does, so a scoped request actually keeps it.

## [1.12.1] - 2026-09-09

### Fixed

- **`classify_content` read a metric filter's `Dimension`/`TimeDimension`/
  `Entity` calls as an unrecognized macro, so a metric with a filter was
  never `declarative`** ([#445]). Those three names are MetricFlow's own
  filter grammar: they dispatch into the semantic layer's resolution against
  definitions the project already declares, not into a macro the repository
  wrote, so treating them as an unknown `macro_call` reached the executable
  verdict on a premise that never held for them. `classify.py` now consults
  `metricflow_dialect.FILTER_CALLEES`, the same module `#357` already made the
  owner of this grammar, rather than re-deriving it. The reference is still
  reported (a new `semantic_ref` signal) so a host applying its own policy
  keeps the evidence; a filter calling a macro the project actually defines is
  untouched and still classifies executable, and a document carrying both a
  filter and a hook is still executable, since execution still outranks
  everything else in `_verdict`. The exception is scoped to the value of a
  `filter` key under `metrics[...]` specifically, not the callee name
  everywhere it appears and not every `filter` key: a repository macro that
  happens to be named `Dimension` and is called from a description or any
  other field is still repository-controlled code and still classifies
  `macro_call`/executable, and so is a `filter` key outside `metrics[...]`
  (`models[].config.filter`, say), which names no MetricFlow grammar at all.
  A new `classify-filtered-metric` conformance vector covers it. Also
  clarified, no behavior change: `Grounding.
  completeness` docstring now says explicitly that "complete" means every
  reference was named statically, not that every named reference resolves to
  something that exists.

## [1.12.0] - 2026-09-08

### Added

- **Public contracts for running the lifecycle across more than one process**
  ([#441]). dex assumed one process holding one project directory for the whole
  lifecycle: `plan()` writes `.dex/plans/<id>.json`, `apply()` reads it back from
  that same store, and `build()` shells out to dbt in the same working tree.
  Every step is right for an interactive user, and none of them exposes anything
  a second process can check. An application that plans where the model runs,
  applies offline in a disposable checkout, and builds in a sandbox holding only
  a dev credential had to read a private JSON file whose schema is not a
  contract, and still had no way to tell a valid plan from an edited one.

  **A plan can leave the process that made it.** `transform export` returns the
  stored plan as a document carrying every edit's operation, kind, preimage hash,
  content hash, content, and classification, plus a digest over the whole plan.
  `transform apply --plan-file` applies one in a checkout whose store has never
  seen it, needing a repo root and nothing else: no store, no connector, no dbt,
  no jinja, no SQL parser, no network. Content that does not hash to what the
  document records is refused by path, a digest that does not recompute is
  refused, and containment and kind placement are re-checked against the applying
  checkout's own surface rather than trusted from the document.

  **The digest is not a signature, and the docs say so.** It proves internal
  consistency, and anything that can rewrite the content can rewrite the digest
  beside it. `--expect-digest` is where authenticity lives, because only the host
  knows which channel it trusts. A document that verifies on its own terms and is
  not the plan the caller pinned is refused on that check and on no other.

  **`transform ground` says what a change depends on, and how finished the answer
  is.** The dbt models, sources, seeds, snapshots, macros, vars, columns and
  semantic elements it reads, the warehouse relations behind them, what could not
  be resolved with the file and line, what more than one thing in scope defines,
  how fresh the compiled artifacts are, and a fingerprint of the plan, the source
  tree, the config, the packages and the engine version. `completeness` is
  computed from the limits rather than asserted, so "this plan depends on
  nothing" and "resolution did not finish" are different answers instead of the
  same empty list. Repo-only and free on every connector.

  **`transform classify` says what an edit contains, from the content.** Never
  from the declared `kind` or the filename, which say where a file goes rather
  than what is in it. A semantic or schema YAML carrying a `post-hook`, a
  `grants` block, a macro call, or jinja dex could not read is executable however
  it was filed. Content that does not parse is `unknown` and never `declarative`,
  because silence must not read as safe, and a signal is reported even when it
  did not decide the class.

  **`transform build` reports what it established, not only that dbt exited
  zero.** `success` is unchanged and still means dbt's process outcome, which is
  the right meaning for a command line: an empty selection exits zero, and so
  does a build of a model the change never touched. `data.outcome` tells those
  apart from `validated`, alongside `unrelated`, `partial`, `skipped`, `stale`,
  `failed` and `not_run`. `data.evidence` carries the invocation, typed per-node
  statuses, the selection asked for against what it matched, the manifest and
  run-results digests, the relations generated, and the principal errors, and
  `--for-plan` or `--for-plan-file` adds coverage: which nodes the change
  required, which of them ran, and how each requirement was derived.

  `stale` covers the case that actually reaches a host. A successful dbt build
  rewrites its own manifest, so "artifacts older than the sources" is close to
  unreachable from a run that just happened; `plan_drift` is the reachable one, a
  file the plan wrote that no longer holds what the plan wrote, so the build
  validated a tree the plan does not describe. It fires on builds that otherwise
  look perfect.

  **`transform build --no-install-deps` refuses a missing package instead of
  installing it**, naming each declared-but-uninstalled package and its version,
  before any subprocess and before the free `dbt compile` that prices the run. In
  a sandbox with no network that is the correct outcome, and a dbt failure to
  reach a registry names nothing a caller can act on. The default is unchanged
  and still installs.

  **`transform preflight` states what the warehouse will enforce on the next
  build**, read from the project's rendered `profiles.yml` rather than from what
  dex would have written there. `binding` is false more often than expected:
  `transform init` writes `maximum_bytes_billed` from the ceiling configured *at
  init*, so a project initialized before a ceiling was committed has a dev target
  that looks healthy and caps nothing. On DuckDB it is always false and says why.
  A target named `dev` is not by itself evidence of anything. Free and
  connectionless on every connector.

  **`exmergo_dex_core.host` is one import for all of it**, re-exporting the
  contract types, the verifier, and the edit vocabulary a host builds payloads
  from and which the package root exports none of. Twenty-one conformance vectors
  ship in the wheel beside the reader, generated from the engine itself and
  replayed by its own suite, so a consumer can prove its own reader rather than
  hope.

- **`cost` says how much its estimate is worth, and in what** ([#441]).
  `estimate_quality` is `exact` on BigQuery, where a dry run is what the job will
  bill, and `approximate` on every connector that models a run instead;
  `unknown` means pricing was attempted and produced no number, and absent means
  nothing was priced. Those last two are different states and a caller that
  collapses them admits an unpriced command believing it was priced. `unit` is
  derived from the paradigm, so no command can report bytes and label them
  seconds. `spend` gains `settled` and `unknown_settlement` on success and on
  failure alike, because dbt runs a build's statements and some adapters report
  no billing figure at all, and "billed nothing" and "billed an amount nobody
  told us" must not read the same.

- **`NotSelectOnlyError` carries a named reason** ([#441]). sqlglot funnels
  `CALL`, `EXEC` and `EXECUTE IMMEDIATE` into one catch-all node, so a message
  quoting the node class told a host nothing it could branch on. The reasons are
  `multi_statement`, `write`, `ddl`, `stored_procedure_or_call`, `dynamic_sql`,
  `unapproved_function` and `not_a_query`. `guards.approved_functions` in
  `.dex/config.yml` additionally allowlists the functions a guarded build's
  compiled models may call; it is empty by default, and `explore query` never
  consults it.

- **`transform build --verify` sweeps the nodes it just built and reports the
  findings in the same envelope** ([#231]). `transform build` runs dbt, parses
  `run_results.json`, and reports node status. A caller who reads
  `"success": true` learns that dbt executed without erroring. They do not
  learn whether the relations it produced are right, and that is the question
  they asked.

  `maintain verify` has answered that question since the last release, but
  behind a command a caller has to know about and choose. Verification that has
  to be remembered is verification most callers will not run, so this attaches
  it to the command they already run to validate their work. Opt-in on every
  connector, free ones included: one flag meaning one thing everywhere is worth
  more than saving the flag on the connector where it costs nothing.

  The payload is `data.verification`, and `ran` is always in it. A build that
  did not verify and a build that verified and found nothing are different
  answers, and only the second one means the models are clean; an absent key
  would let the first read as the second. A run that swept adds `scope` (the
  models it covered), `findings` and `finding_count` in the shape `maintain
  verify` returns them, and `suppressed`, naming each class that could not run
  and why.

  **Findings never fail the build.** A build dbt completed is a build that
  completed, and whether a `row_loss` should stop a pipeline is a policy its
  caller owns. Findings stay out of `errors`, the status is unchanged, and a
  pointer line in `warnings` names the count so a caller reading warnings alone
  still learns of them. A build that failed partway still reports the
  build-status half, which is when naming the failed node and what it took down
  with it is worth most; row population is suppressed there, because a
  half-built dev target is a mix of this run's output and the last one's.
  `no_relation` is suppressed always: dbt's run results are a better authority
  on what it just built than the catalog is.

  **One estimate covers both phases.** The row counts a verdict needs are
  priced during the build's own pricing pass, off the manifest the free `dbt
  compile` wrote, and folded into the same number under a `(row counts)` entry
  in the per-table breakdown, so one `--budget` buys the build and the
  verification. Which relations need a real count is decided from the declared
  materialization rather than the catalog, because on a cold dev target the
  relations do not exist yet to be asked about; no warehouse keeps a row count
  for a view, and a view is dbt's default. Where that pricing cannot run at all
  (the first build of a project, where the dev namespace itself is absent) a
  note says so and the counts are priced again after the build, as a phase
  drawn against the reservation the build is already holding rather than as a
  second command. A phase that does not fit returns `ok` with the counts in
  `data.offer`: the build is finished and billed, and `needs_confirmation`
  would tell a host nothing had run and invite it to pay for the whole build
  twice.

  **It reads the namespace dbt writes to, and only it does.** Every other
  command refuses that namespace as a source, so exploration can never mistake
  a built model for a source table, and `transform init` enforces it. That rule
  is exactly what would make this feature inert on a metered connector: the
  relations to judge are the ones the allowlist excludes. Found in the dogfood
  for the previous release, where the dev dataset had to be added to
  `bigquery.datasets` by hand between the build and the sweep. `--verify` now
  adds that one namespace to its own source scope for the length of one
  command, spelled in each connector's own vocabulary, visible in the
  envelope's `connection.target`, and written back nowhere. Where the built
  relations still cannot be seen, row population is suppressed with a reason
  that names the gap rather than comparing nothing and reporting clean.

  On a live BigQuery run: one handshake at 450,887,680 bytes with 41,943,040 of
  it the `(row counts)` line, and three findings back in the build's own
  envelope, two judged from free catalog metadata (`exact: false`) and the
  third, a view, from the count that estimate bought (`exact: true`). On DuckDB
  the same build returns both of the demo warehouse's planted defects with
  every verdict exact, because counting there bills nothing.

- **A build names the nodes that warned, and `maintain verify` ranks them**
  ([#231]). Field evidence from a BigQuery session: a green build reported
  `counts: {success: 38, pass: 246, warn: 17}`, and the envelope gave no way to
  learn *which* 17 tests warned, so it could not answer the only question a
  green-with-warnings build raises, which is whether these are the same 17 as
  last time. Reading `target/run_results.json` directly was the only route.

  Two causes, both fixed. Each node's `name` came from the last segment of
  dbt's unique id, and a generic test's id ends in a content hash, so every
  test in the envelope read as something like `3249b83c15`. Names are now taken
  from the segment that holds the name, and `unique_id` rides alongside, since
  it is the only unambiguous identifier and it is what scopes the sweep. And
  `warn` was neither a failure nor a skip, so it fell through both branches of
  the build-status check and was reported nowhere; `node_warned` reports it, at
  low severity, for `maintain verify` as well as for a verified build. Low
  because a project that runs relationship tests at `severity: warn` over
  documented gaps has warnings by design: the point is a ranked list to compare
  against last run's, not a verdict.

- **`maintain verify` reports row loss and fanout against a model's driving
  parent** ([#226]). A model that quietly returns fewer rows than the relation
  it is built from is the most common silent defect in a dbt project: an inner
  join where a left join was meant, a filter that excludes NULLs by accident, a
  de-duplication keyed on the wrong column. None raises an error, and every
  uniqueness and not-null test still passes over the smaller result. Fanout is
  the same defect mirrored, and every downstream sum is inflated by it.

  `row_loss` names a model holding materially fewer rows than its **driving
  parent**, and `row_fanout` one holding materially more, naming the join and
  the key columns it joins on. Both state the two counts, so the threshold is
  dex's opinion and the evidence is the reader's. The driving parent is the
  relation in the model's FROM clause as distinct from anything it joins, read
  out of the compiled SQL and followed through the chain of CTEs a dbt model
  compiles to, because the FROM of a compiled model's final select names an
  internal CTE almost every time.

  **Conservative on purpose.** A model carrying a `WHERE`, `HAVING`, `QUALIFY`,
  `GROUP BY`, `DISTINCT`, `LIMIT`, a semi or anti join, or a set operation was
  written to hold fewer rows than its parent, and nothing in static SQL bounds
  how many rows a filter should have removed, so those are not reported for loss
  at all. An `UNNEST` or a lateral is the same argument for growth. An
  incremental model is skipped outright, since it holds what previous runs
  loaded rather than a function of this run's parent, and the skip is named
  rather than silent.

  **Free wherever the answer is free.** Row counts come from object metadata,
  and on a connector with no cost gate every count is made exact instead,
  because doing so bills nothing and a verdict about a ten percent difference
  should not rest on a catalog estimate. A warehouse keeps no row count for a
  view, and a view is dbt's default materialization, so those counts are batched
  into one aggregate-only statement, priced, and returned in `data.offer` beside
  findings that are already final. On a dogfood against BigQuery, two of three
  findings came back for zero bytes and the third was offered at the per-query
  floor.

### Changed

- **The four mid-command cost checkpoints are one function** ([#231]).
  `verify_handshake`, `overlap_handshake`, `cumulative_handshake` and
  `sample_handshake` were four copies of the same forty lines, differing only
  in a per-table key, a phase name, the counts they carry, and their hint text.
  Adding a fifth for a build's row counts would have made five. They now share
  `phase_handshake`, which owns the one rule they exist to enforce: a command
  that has already spent must not discard what it bought in order to ask about
  the rest. Behavior is unchanged for all four, with one exception worth
  naming: `sample_handshake` was the copy that had never grown the
  session-ceiling note, so `explore cluster` now says when the day's cap rather
  than the command's budget is what is binding.

### Fixed

- **The guarded build now enforces its configured function allowlist** ([#441]).
  A non-empty `guards.approved_functions` checks freshly compiled SQL before
  provider estimation and before `dbt build`, including on DuckDB. Unapproved
  calls and unavailable compilation evidence refuse instead of falling back to
  unchecked execution. An empty allowlist preserves the existing build path.

- **Dependency refusal catches partially installed package sets** ([#441]).
  `--no-install-deps` checks every declaration even when `dbt_packages/` already
  contains a package, and names missing or unverifiable packages before pricing
  or a dbt subprocess. The default installation policy is unchanged.

- **A priced confirmation claimed nothing had been priced** ([#441]). Six call
  sites in the cost guard built a `Cost` by hand, and five of them missed a newly
  added field, so an `explore map` that came back with an 83.9 MB estimate
  reported `estimate_quality: null`, which is the value reserved for "nothing was
  priced". They now go through one `CostGate._cost` helper, which is what makes
  an estimate and its worth inseparable. Found by running it.

- **The cost unit went missing on refusals** ([#441]). The CLI stamps the
  paradigm onto every envelope centrally, after the `Cost` is built, and a
  pydantic after-validator does not run on assignment, so a refusal carrying
  `paradigm: bytes_scanned` reported no unit at all. `Cost` now sets
  `validate_assignment`, so the unit follows the paradigm however the paradigm
  arrives.

- **`transform references` reported a column nobody wrote** ([#441]). The jinja
  scanner leaves a short identifier where an interpolated value stood, so the
  surrounding SQL still parses, and the column reader was picking that
  placeholder up as a column of the model. It is named once as
  `references.JINJA_PLACEHOLDER` and excluded at the one place that reads columns
  out of blanked SQL.

- **A bytes-billed refusal that BigQuery reports as a server error retries like
  the one it reports as a bad request** ([#226]). BigQuery raises the same
  `bytesBilledLimitExceeded` condition under two classes: a 400 when it rejects
  the job at admission, and a 500 when the job fails on the cap during
  execution. A query over a view takes the second path, because the tables it
  really reads are expanded server-side, which is also the query whose cost a
  dry run predicts worst. The widen-and-retry that exists for exactly this case
  was keyed on the class rather than the condition, so those queries had no
  retry at all and surfaced the raw API error instead. Found by running
  `maintain verify` against a view on a live BigQuery dataset.

- **Every spend-ledger row now declares what it is** ([#277]).
  `.dex/spend.jsonl` is an artifact other tooling is invited to read, and `entry`
  is the field you would filter on to get settled spend. `transform build` wrote
  rows with `entry: null` while holding a correct `billed_bytes`, so that filter
  dropped the largest spender in a normal session: one reported day summed to
  0.90 GB against a true 6.60 GB. dex's own accounting was right throughout. The
  artifact was not.

  The kind itself was stamped in 1.9.2. What is fixed here is the shape around
  it. The gate and the build built their rows independently and disagreed: a
  build settlement carried no `reservation_id` at all, so a reader joining
  settlements to the command that reserved them silently skipped or mis-joined
  every build, and an absent key is a different claim from a null one. Both
  writers now go through one `ledger_row`, every row carries the same keys with
  `null` where one does not apply, and the vocabulary (`reservation`,
  `settlement`, `release`) is closed and refuses anything else. A build's
  settlement declares a null `reservation_id`, which says it settled outside any
  gate.

  The format is documented for whoever reads the file, including the part that
  is not an equality: summing `entry == "settlement"` gives settled spend, while
  `session_spent_today` also counts headroom held by commands still in flight,
  so the two agree exactly when nothing is running. A row carrying no `entry` at
  all was written by a dex older than 1.5.1 and is a settlement; the ledger is
  append-only and dex does not rewrite it.

### Changed

- **The SQL shape readers that both `transform plan` and `maintain verify` need
  are one module** ([#226]). Reading a statement's driving relation, its joins
  and their keys, its CTE scopes, and the clauses that reduce its row count now
  lives in `sql_shape`, rather than privately inside row attribution. Both
  callers must agree about what a query does, and sqlglot renamed the `from` and
  `with` argument keys between majors, so every reader of a FROM clause has to
  accept both spellings; that workaround was in four places and is now in one.

## [1.11.0] - 2026-09-06

### Added

- **Native Apache Ossie workflows are documented end to end, and the pages that
  still described a dbt-only world are corrected** ([#414]). `references/ossie-walkthrough.md`
  is new: one document, one local DuckDB warehouse, and every command the native
  semantic axis has, in the order you would run them. It covers configuration on
  both axes, reading the catalog, the four cases that carry no physical column,
  the governed route to take when `query` and `values` refuse, declared keys and
  composite relationships reaching `explore` and `--verify`, a baseline and drift
  with no transformation project present, and authoring through
  `semantic ossie` and `transform apply`. Every command, envelope field, note,
  and refusal quoted on that page came from a real run against `dex demo`.

  The correction half matters more than the addition. Several committed pages
  made claims that stopped being true when the native semantic axis shipped, and
  a stale claim in a reference is worse than a missing one: `dbt-project.md` was
  titled "the only write target" and said `transform` and `maintain` require a
  dbt project; `skills/explore/SKILL.md` said two backends answer the semantic
  commands when there are three; `canonical-model.md` argued against building on
  an immature interchange format, using the predecessor name of the format dex
  now reads; and `project.md` and `CONTRIBUTING.md` both offered "a semantic
  layer that owns its own definitions" as a reason to write a project format,
  which is now the case that must not be one. Those are fixed at the source
  rather than annotated.

  `skills/maintain/SKILL.md` had no native semantic content at all, so an agent
  driving `maintain` against an Ossie-only repository had nothing to read: it now
  covers the independent per-layer baseline, the two finding classes the semantic
  axis adds, declared keys reaching `maintain grain` through the identical billed
  handshake, why the dimension-cardinality scan never fires there, and why
  `maintain reconcile` is advisory. `AGENTS.md` gains the `semantic_document`
  edit kind it was already using in its own table, the Ossie behavior on the
  `explore semantic values`, `explore semantic query` and four `maintain` rows,
  the extras that are not connectors, and pointers to the semantic-layer
  references it never listed. `CONTRIBUTING.md` gains a "Writing a semantic
  source" section, so all three public extension seams are documented rather than
  two. The asymmetry table in `references/semantic-layer.md` gains its third
  column.

  The three skill descriptions are widened to cover a semantic layer that is not
  dbt, since a description is a triggering specification and none of them
  mentioned one. Triggering cases were added to each eval corpus alongside, and
  the new positives are cross-listed as negatives on the sibling skills so the
  widening is measured rather than assumed.

  Two claims in this changelog's own unreleased section were corrected in place:
  `OssieSemanticLayer` never answered `transform_layer()`, and its absence is
  deliberate, because Ossie declares no build step and a transform baseline over
  it would be a baseline of nothing; and one entry still used
  `SEMANTIC_PROJECT_FORMATS` as current after another recorded it renamed to
  `SEMANTIC_SOURCE_FACTORIES`. No engine behavior changes here. The single source
  edit is a truncated sentence in `SemanticConfig`'s docstring.

- **Native Apache Ossie is constructed as a semantic source rather than through
  the transformation-project factory, and can no longer be used as a project at
  all** ([#413]). Ossie was already absent from the shipped project registry and
  `project.format: ossie` was already refused, but every consumer except the
  explore route still built the reader through `build_project()`, which enforces
  `ExploreProject`. That is why the reader carried a `name` attribute and a
  `definitions()` alias: two vestigial members whose only job was getting past a
  check meant for formats that own a model graph.

  A new `exmergo_dex_core.semantic_source` module is the seam instead:
  `SemanticSourceContext` (repository, connector, and the vendor's own
  coordinates, with no transformation-project directory) plus two
  runtime-checkable capabilities, `SemanticCatalogSource` for the read catalog
  and `SemanticSnapshotSource` for the drift fingerprint. `DexEngine.
  semantic_catalog_source()` is the canonical accessor and
  `semantic_catalog_format()` forwards to it. `maintain` now asks for the
  snapshot *capability* rather than the project tier, so an Ossie-only
  repository keeps its semantic baseline, and the reader satisfies none of
  `ExploreProject`, `MaintainProject`, `EditableProject` or `PlacingProject`,
  which is asserted rather than documented. `SEMANTIC_PROJECT_FORMATS` is
  renamed `SEMANTIC_SOURCE_FACTORIES`; configuration keys, CLI commands,
  envelope fields, and the stored snapshot schema are unchanged.

- **A reviewed Ossie fixture corpus and a compatibility matrix, gated on the
  pinned schema** ([#413]). `packages/dex-core/tests/ossie/fixtures/` holds
  native documents a person can read plus a case manifest saying what each one
  means: expected diagnostic rules and severities, whether each rule comes from
  the pinned schema, upstream's integrity judgment or a dex restriction, and the
  expected physical links, key tuples and relationship pairs. The expectations
  are authored rather than captured, because a golden recorded from a run
  asserts only that the implementation still does what it did.

  `references/ossie-compatibility.md` states the same ground for a reader: what
  is accepted, what is checked and at what severity, which expression dialect
  dex reads, what links to a warehouse column and what deliberately does not,
  and what dex does not claim (no converter interoperability, no execution
  assurance, and a missing SQL check disclosed rather than passed). It names the
  pin and the known deltas from upstream's current schema, including the
  post-pin `THOUGHTSPOT` dialect, which is refused under this pin. An offline
  test asserts that the loader constant, `PROVENANCE.md`, the corpus manifest
  and the matrix carry the same hash, and that every claim in the matrix names a
  case that exists.

- **Shipped conformance contracts for a semantic source**
  (`exmergo_dex_core.semantic_source_conformance`, under the existing
  `[semantic-conformance]` extra) ([#413]). Four contracts covering
  construction, declarations, the drift fingerprint, and the read catalog. The
  assertions are extracted from the project contracts rather than copied, and
  those contracts now compose them, so a project format and a semantic source
  are held to one implementation of each shared rule. The runtime
  `SemanticBackendContract` also gained descriptor-to-payload agreement, gap
  declarations that name real fields and are not contradicted by the payload
  they ship in, and shape checks on the declared-key and declared-relationship
  channels.

- **Native Ossie authoring plans are validated against cached exploration
  evidence before they are stored, with no warehouse connection opened**
  ([#412]). `semantic ossie define|update|plan` now checks each dataset's
  source relation, direct field columns, declared keys, and relationship
  endpoint columns against `.dex/cache.json`, reusing the exact same
  `normalize_relation`/`match_identifier`/`column_reference` primitives the
  read catalog already uses, so a reference dex would call invalid while
  reading is checked by the identical rule at plan time.

  The distinction the issue asks for is structural, not a judgment call: a
  relation is refused only when it is absent from a namespace the cache
  completely inventoried (a new `CacheProvenance.inventory_namespaces`,
  populated from the same observed-namespace bookkeeping issue #149 already
  established for carry-forward, not a new concept); a column is refused only
  when it is missing from a relation the cache actually profiled. Everything
  else, an unprofiled relation, a namespace never inventoried, a query-backed
  or quoted source, a computed field expression, is a note, never a refusal:
  absence of evidence is not evidence of absence. A refused reference stores
  no plan, exactly like every other validation failure this command already
  has.

- **Native Ossie semantic documents can now be authored as reviewable plans**
  with `semantic ossie define|update|plan` and applied through the existing
  `transform apply` command ([#411]). The new `semantic_document` edit kind is
  format-neutral and stored on the semantic-layer axis, so dbt remains the
  transformation project and its semantic authoring behavior is unchanged.
  Writes are limited to the exact paths configured in `semantic.ossie.files`;
  the prospective full document set must pass the bundled Ossie schema,
  integrity, expression, and cross-document namespace checks before a plan is
  stored. Apply re-checks source hashes atomically, so one stale file refuses
  every edit in the plan. Edits are whole-document replacements written
  byte-for-byte: dex does not reformat YAML/JSON or touch unedited documents.
  Ossie passes the shipped `SemanticEditTargetContract`, which exercises the
  editable-tier and placement safety guarantees at the semantic-source seam.
  It deliberately does not implement `EditableProject` or `PlacingProject`:
  those protocols identify transformation projects, and the semantic-layer
  architecture requires Ossie to remain independent of that axis.

- **Native Apache Ossie semantic models are readable, through the semantic axis
  rather than a set of vendor branches** ([#405], [#406], [#407]).
  `semantic.vendor: ossie` reads native `.ossie.yaml` / `.ossie.yml` /
  `.ossie.json` documents into the same catalog `explore semantic list` has
  always returned, beside a dbt project or in a repository that has none.
  Neither arrangement involves MetricFlow, and neither reader imports the
  other's.

  Ossie is [entering ASF maturity](https://github.com/apache/ossie) and every one
  of its upstream converters converts *into* it from a vendor format, so this is
  the first independent consumer implementation rather than a late follow. The
  cost of being early is that the schema moves underneath the implementation,
  which is why pinning is a first-class mechanism here with its own test: dex
  vendors the upstream JSON Schema verbatim and asserts its sha256 against a
  recorded constant. Upstream declares the document version as a constant that
  does not move when the schema does, and says plainly that the schema may change
  before release, so a version check would have been worthless as a drift signal.
  Content hashing makes a regeneration a reviewed diff in a commit instead.

  Three validation layers on three install tiers. Structure is the bundled schema
  and needs the new `[ossie]` extra, which is one JSON Schema validator and
  nothing else. Integrity is pure Python. Expression syntax rides on the existing
  `[sql]` extra and, absent it, degrades to a **named skipped-validation note**
  rather than a silent pass, following the refusal posture `guards/dialect.py`
  already sets. The integrity layer ports the judgment in upstream's own
  `validation/validate.py` so dex and upstream agree about what a valid document
  is; two rules are dex's own and are carried back upstream as consumer findings.

  **The read is deliberately conservative, and every place it declines says so.**
  A field resolves to a physical column only when the whole dataset source is
  accepted as one relation by the active connector *and* the selected expression
  is an unquoted bare identifier. Ossie documents a source as
  `database.schema.table` **or a query** with no portable discriminator, so a
  source dex cannot address produces no column, no exposure annotation, and no
  PII linkage: a query read as a relation would reach the PII gate as physical
  evidence that does not exist. Metric lineage comes only from qualified
  `dataset.field` references that resolve, and is **empty** when none do, because
  Ossie states no metric-to-dataset reference and naming every dataset would be
  the maximal claim dressed as a conservative one.

  What Ossie structurally cannot carry is declared rather than left absent, since
  an absent field and an undeclared one read identically to a caller. There are
  no measures and no entities, so every field of both kinds is named in
  `unavailable`; `metrics[].dimensions` is empty and declared, which is why
  `--for-dimension` refuses off that declaration rather than off a vendor name.
  `explore semantic query` and `values` refuse too: Ossie specifies interchange
  metadata and not a portable query runtime, so rendering a statement would mean
  inventing filter grammar and join planning the document's author never stated.

  Two supporting changes fall out of this and are useful on their own.
  `ProjectContext` gains a `connector` slot, because identifier arity, quoting
  and case folding are the connector's rules and a format that guesses them links
  a declaration to the wrong column or to none; it is a name, never an adapter
  and never a credential. And `DimensionInfo` gains the `vendor_params` escape
  hatch `MetricInfo` already had, so a format's dialect spellings and authored AI
  context have a declared home instead of being dropped or smuggled into a
  neighbouring field.

- **Native Ossie documents reach maintain's tier 2, so `maintain snapshot` and
  `maintain check` get a real drift baseline for a semantic vendor that is not
  dbt** ([#409]). `OssieSemanticLayer` answers `semantic_layer()` (named
  definitions, each with a content hash and the physical column behind it),
  which is the half of the baseline it can honestly fill. It answers no
  transform layer at all: Ossie declares no build step, so a transformation
  baseline over it would be a baseline of nothing, and `maintain snapshot`
  names the missing half in a warning rather than recording it as empty.

  The snapshot shape gained two things it could not hold before, both additive
  and both defaulted so a committed `.dex/snapshot.json` from before this
  change still loads: `SemanticModelDef.relation` (the semantic model's own
  physical relation, for a format with no build step to name a `model_ref`
  through) and `.keys` (every declared unique key, one list of columns per
  declaration regardless of arity), plus a new `SemanticLayerSnapshot.
  relationships` list carrying full composite ordered column pairs. None of
  it bumps `SNAPSHOT_SCHEMA_VERSION`.

  The hazard the issue named directly: an old baseline's empty `relationships`
  and `keys` is indistinguishable from "this layer declares none", which would
  make relationship and key drift report a false clean bill instead of "not
  checked". `SemanticLayerSnapshot.relationships_and_keys_captured` (default
  `False`) is the guard, the same role `warehouse_from` already plays for the
  warehouse side: `semantic_free_drift`'s two new finding classes,
  `broken_relationship` (a relationship whose model or column pair no longer
  resolves) and the key-column analogue of `dangling_reference`, run only when
  the *current* read set it; relationship added/removed/changed detection
  (folded into the existing generic diff) runs only when *both* the baseline
  and the current read did, so a baseline that never captured relationships
  never reads every current one as freshly added. dbt's own snapshots leave
  the flag `False`: it has no composite-relationship or multi-column-key
  concept at the semantic-model level to capture, and that is an honest
  narrower answer, not a regression.

  The two layers are read independently now (`maintain/commands.py`'s
  `_read_layers`), through the same seam #408 added on the explore side: the
  semantic half comes from whichever source answers `semantic.vendor`
  (`SEMANTIC_SOURCE_FACTORIES`, a table lookup rather than a name check), not
  always from the configured `project.format`. A repository with no dbt
  project at all and `semantic.vendor: ossie` gets a semantic baseline even
  though the transform half has nothing to answer with, and a repository that
  keeps dbt for its models with Ossie's semantics declared beside it gets both,
  each degrading on its own rather than one absence hiding the other's
  presence.

- **`maintain grain`/`maintain check` verify Ossie's declared primary and
  unique keys, composite ones included** ([#410]). `grain_plan` read declared
  composite keys exclusively from `engine.project_format().definitions()`,
  which is never Ossie, so its `primary_key`/`unique_keys` declarations never
  reached the one code path that actually probes a declared grain against the
  live warehouse (`declared_grain_not_unique`), no matter how the connector
  was configured. A new `_composed_definitions` folds in a differing semantic
  vendor's own keys additively, the same seam #408's `_fold_semantic_layer_keys`
  and #409's `_semantic_layer` already use, so a repository with no dbt
  project at all and `semantic.vendor: ossie` now gets its declared grain
  checked as the never-measured declaration it is (`declared_grain_not_unique`,
  never the demoted "was unique, no longer is" `key_lost_uniqueness` a
  measurement it never earned would read as), and priced and
  confirmation-gated through the identical billed handshake every other
  connector already goes through. Relationship
  verification needed no change: #408 already routed Ossie's composite
  declarations through the same neutral `Relationship`/`--verify` path any
  other format's do. Nothing here proposes an edit; a failed declaration
  surfaces only as a finding, the existing behavior for every format and,
  for Ossie specifically, also true because it has no write tier to edit at
  all.

- **A semantic layer's own declared dataset keys now reach grain detection**
  ([#408]). Ossie is never the transformation project `engine.project_format()`
  resolves, so its `primary_key`/`unique_keys` declarations had no route to
  `explore profile --use-project`'s grain channel at all: only a dbt project's
  own tier-1 `definitions()` fed it. `SemanticLayer` gains a `declared_keys()`
  capability, the same shape `declared_relationships()` already established;
  every backend but Ossie's returns nothing, because a dbt-backed layer's keys
  already reach grain through the project route and stating them twice would
  only ever double-count. `explore commands.py` calls this capability
  unconditionally rather than branching on which vendor is configured, honoring
  the same architectural rule `test_no_command_carries_a_vendor_branch` already
  enforces elsewhere. A repository with both dbt and Ossie gets both sets of
  keys, additively, not a choice between them.

- **Declared relationships that disagree about which columns join the same two
  datasets are now flagged rather than silently doubled** ([#408]). Two
  declarations naming the same dataset pair with different column pairs used
  to fold into two separate, unlabeled edges with nothing to say they
  contradict each other. `explore map` and `explore relationships` now surface
  every such pair as a `DeclaredRelationshipConflict` in the new `conflicts`
  field, naming every disagreeing declaration and its columns and source, with
  a note pointing at the structured field. Every declaration is still kept as
  its own edge: dex reports the disagreement rather than picking a winner.

- **`--use-project` and `--use-hosted-semantic-layer` now compose instead of
  one silently winning** ([#408]). Passing both used to read only the local
  project's semantic layer; the hosted read, and its "cannot add map exposure
  annotations" note, never ran. Both are now read and unioned: semantic
  models, metrics, dimensions and measures merge by name (the local entry
  wins a name both declare, since it is the side with physical relations),
  and an entity declared on both sides merges its per-model roles and
  re-derives its summary `type` from the wider set rather than one side's
  declaration overwriting the other's. Relationship-edge extraction reads
  both sources the same way, though no shipped hosted backend returns
  physical relations there today, so every edge still comes from the local
  read in practice. A hosted vendor with no local counterpart (or the
  reverse, such as Ossie's own vendor having no hosted deployment) degrades
  to whichever side actually answered instead of losing a read that already
  succeeded.

### Fixed

- **`transform apply` refused a native semantic plan on an install carrying only
  `[ossie]`** ([#413]). The command router asserted the dialect engine before
  dispatching every authoring verb, and `transform.commands` imported it
  eagerly, so an install with a semantic reader and no connector extra could
  author a plan it could never apply, which is the one command that install
  exists to run. The two dialect-engine imports in `transform.commands` are now
  reached at the point of use, and the router reads the stored plan's edit
  target and asserts the dialect engine only for the plans that author SQL. It
  fails toward asserting it, so an apply that cannot resolve a plan still
  refuses with the message it always did.

- **A composite relationship's Mermaid label named only the child-side columns,
  silently dropping the parent side.** ([#408]) `explore diagram`'s edge label
  joined `from_columns` alone, so `(product_id, variant_id)` rendered as
  `"product_id, variant_id, declared"` with no way to tell which child column
  paired with which parent column, or that a parent side existed at all. The
  label now pairs every column (`"product_id = id, variant_id = variant_id"`);
  a single pair sharing one name on both sides, the common case, still renders
  as that bare name unchanged.

## [1.10.0] - 2026-09-05

### Changed

- **Reconcile edits a `schema.yml` by splicing it, not by reprinting it.** The
  `unique` test edit parsed the file, mutated the tree and dumped it back, which
  reflows every line and drops every comment, so the diff a reviewer read to approve
  a one-word change described the whole document. It now changes the bytes that
  declare the test and leaves the rest alone, which is the rule every other rewrite
  in the engine already followed. A one-word change renders as one line added and
  one removed.

  This matters most for the formats above, whose declarations are hand-written, but
  it applies to dbt too and the output shape moves for both. A new column entry takes
  its indent from the entries already in the file, a flow test list stays flow, the
  file's own choice between `tests` and `data_tests` is kept, removing the last test
  removes the key rather than leaving an empty list, and a configured test written as
  a mapping is never rewritten. A file dex cannot span safely, indented with tabs,
  holding several YAML documents, or using anchors and aliases, is declined by name
  rather than spliced at a guessed offset, and every result is re-parsed and checked
  against what the edit intended before it can reach the plan store.

- **A free answer stops arriving shaped like a bill** ([#136]). `maintain check`
  and `maintain semantic` complete their free axes on every call: schema, volume,
  and the reference and definition half of semantic are metadata reads that finish
  and settle. Both returned that finished work inside a `needs_confirmation`
  envelope, because the axes that scan were priced and unconfirmed. So the command
  a maintenance session opens with reported its entire triage, in one field report
  373 findings, in a response shaped like a pending charge for work the caller had
  not asked for and might never want.

  Two costs came out of that. Confirming things that cost nothing is a habit, and
  the handshake only works on commands where it does cost something. And the
  framing taught the wrong reading: reaching for `data.findings` inside a refusal
  is the natural move, and doing it is how the stale-baseline line in `warnings`
  got missed.

  The split is now on whether the caller asked. `needs_confirmation` means dex is
  waiting on you for work you requested, and nothing you asked for has run.
  Optional priced work rides on a completed answer instead: `status: ok`, findings
  final, and the estimate under `data.offer` with the same breakdown and
  `--confirm --budget` hint a refusal carried. `data.offer.axes` names what the
  estimate would add and `data.axes_run` what already finished, which is what now
  separates "grain found nothing" from "grain did not run" since the status no
  longer implies it. `cost.estimate` stays unset, so an `ok` never carries a
  number that reads as spend. Nothing about the spend gate moved: the confirmed
  re-issue is identical and no scan runs without it.
  `explore relationships --verify` and `explore map --verify` keep
  `needs_confirmation`, correctly, since there the caller did ask for the probes
  and the budget ran out mid-command.

  A host reading `data["estimated_bytes"]` on these two commands reads
  `data["offer"]["estimated_bytes"]`.

- **The same two commands stopped dropping their baseline caveats on the
  unconfirmed call.** The branch that returned early built its result without
  `_baseline_warnings`, which the settled branch includes, so the warnings that a
  baseline no longer describes the warehouse (a cache newer than the snapshot, a
  snapshot pinned from an already-stale cache) were missing from precisely the
  response most sessions read. Confirmed against the dogfood project, where
  `maintain semantic` reported a 327-hour-old baseline and `maintain check`, same
  session and same baseline, reported nothing. Both paths now carry identical
  warnings, because what bounds the settled answer bounds the free one.

- **`semantic plan` reports what changed, not what was re-typed** ([#109]).
  Classification compared names against the project and nothing else, so any name
  already present read as `updated`. The edit unit is a whole file, so extending a
  shared `semantic_models.yml` means re-stating every definition in it, and a
  two-metric change reported 27 objects as updated with a `+16/-0` diff. The one
  place a reviewer confirms blast radius was the place it was hidden.

  There is now a third class. `updated` means the parsed definition actually
  differs from the project's; a definition re-stated identically in the file that
  already holds it is `unchanged`. Key order and formatting are not changes; list
  order is, and identical content written to a different file is a move, so both
  still read as `updated`. A plan whose every definition is unchanged warns that
  it changes nothing.

### Added

- **A definition can now be removed through `--definitions-file`** ([#254]). An
  entry carrying `"op": "delete"` names one semantic model or metric and takes it
  out of the file that declares it. `name` is declared beside `kind`, there being
  no body to read it from, and no `content` rides along. Deleting used to mean
  sending the whole file back without the definition, which is the exact cost the
  per-definition unit exists to remove: the diff then describes the file rather
  than the change, and every restated line is a chance to corrupt a definition
  nobody meant to touch.

  Removal is declared, never inferred. A definitions payload does not remove a
  definition for having gone unmentioned, in any circumstance: an unmentioned
  definition is untouched, and that is the property the unit is for. `op` is
  dbt's own edit vocabulary rather than a second spelling of it, and one payload
  names each definition exactly once, so what it asks for cannot depend on the
  order it is read in. `semantic define` refuses a removal, a verb that adds a
  name being unable to take one away in the same call; `update` and `plan` accept
  one. The envelope reports a fourth class, `removed`, beside `defined`,
  `updated`, and `unchanged`, because a removal states no content and is the one
  change a reviewer cannot read off the other three.

  **A removal the surviving project still reads is refused**, which is the
  decision this turned on. The whole-plan delete guard asks that question about
  files and `ref()`, and it cannot answer it here: a definition removal deletes no
  file, and the name it takes away is a name in YAML inside a file that survives.
  So the same guard is repeated one namespace over. The project the payload leaves
  behind is computed in memory and every surviving metric re-resolved against it;
  a metric still reading a removed metric, or a measure of a removed semantic
  model (`create_metric` included), refuses the plan and names the reader and its
  file. Adding those definitions' own removals to the same payload satisfies it,
  in any order, since the guard reads the end state rather than the sequence.
  Warning instead, and leaving it to `maintain semantic`, was the alternative: a
  dangling metric input fails `dbt parse`, the gate every semantic plan already
  passes, so warning would differ only where that gate is off (`--no-parse`, or no
  dbt installed) and there it would store a plan dex knows cannot be applied.
  Detection after the fact is the tool for drift that arrived from the warehouse
  on its own, not for a break the command is in the middle of authoring. What a
  reference index cannot see statically, a `Metric()` call inside a filter string,
  stays dbt's parser's to catch.

  Removing the last definition in a file is refused as well, pointing at
  `transform plan --edits-file`: emptying or deleting a file is a file-level act,
  the semantic verbs delete no files, and whether what is left should remain as
  plain model documentation is the caller's call rather than this unit's. The
  removal itself lowers to the same whole-file `PlanEdit` an authored definition
  does, so the plan format, the diffs, the conflict hashing, and `transform apply`
  are unchanged, and every byte outside the definition removed is preserved,
  comments included: a block's `key:` line goes only with its last item.
  `DexEngine.semantic_update` and `semantic_plan` take the same payload through
  `definitions=`, so removal is not a CLI feature either.

- **A per-definition edit unit for the semantic layer** ([#109]).
  `semantic define|update|plan` take `--definitions-file <path|->` beside
  `--edits-file`: `{"definitions": [{"kind", "path", "content"}, ...]}`, where
  `kind` is `semantic_model` or `metric` and `content` is that one definition's
  YAML body. This is the stronger half of the fix. The whole-file unit is what
  generated the `updated` noise, and re-typing twenty-seven untouched definitions
  to add two is also how a stray key gets injected into a metric by hand, caught
  in the field only by eye and by the parse gate.

  The name is read from the content, so the two cannot disagree, and `path` may be
  omitted for a definition the project already declares, defaulting to the file
  that holds it. An explicit path that would relocate an existing definition is
  refused, because writing it to a second file duplicates the name. Each
  definition is spliced into its file as text, preserving every other byte
  including the comments a semantic layer accumulates; a round trip through
  `safe_dump` would reformat the file and produce a larger diff than the payload
  it replaces. The result is re-parsed and compared against what was sent, and a
  layout the splice cannot span safely (a flow-style sequence, anchors or aliases,
  multiple documents, tab indentation) is refused with `--edits-file` named as the
  way in. Classification is scoped to the definitions named, so a spliced file's
  other definitions appear in no class at all.

  It lowers to the whole-file `PlanEdit` the engine already stores, so the plan
  format, the diffs, the conflict hashing, and `transform apply` are unchanged.
  Removing a definition came later, as a declared `op` ([#254]).

  The unit is not a CLI feature. `DexEngine.semantic_define`, `semantic_update`,
  and `semantic_plan` take the parsed payload as `definitions=`, so a host
  driving dex programmatically writes one definition where the flag writes one
  definition. A flag the CLI parses into a keyword the engine cannot pass would
  be a capability only one of the two surfaces has.

  `AGENTS.md`, `references/command-contract.md`, and both the `transform` and
  `maintain` skills document the new payload, the third class, and the offer.

- **A column that is wholly or almost wholly NULL is now a grain finding, and a
  fully NULL column names the join that could explain it** ([#227]). A column
  that is 100% NULL in a relation that has rows is the visible symptom of a join
  that matched nothing, a rename that missed, a `CASE` whose branches never
  fire, or a source column that stopped arriving. Nothing in the sweep was
  looking at it, so the caller had to notice it in output they were not reading.

  `maintain grain`, and `maintain check` which sweeps every axis, now survey the
  null fraction of every column of every in-scope relation and emit three new
  codes on the grain axis. `fully_null_column` is `high` and fires at exactly
  1.0. `mostly_null_column` is `low` and covers the near-miss band from 0.95 up
  to but not including 1.0, because a legitimately optional column is often
  sparse and is not the same event. Below 0.95 the survey says nothing. An empty
  relation reports `no_rows` once, at `low`, with no column attached and no
  per-column finding at all: with no rows there is no null fraction to report,
  and a column-by-column sweep of an empty table would bury the one fact that
  matters.

  Where a fully NULL column sits on a relation that joins outward, the finding
  carries every join whose left side is that relation in `data.joins`, with the
  columns on both sides, and the detail adds that the joined relation may have
  matched nothing. Every such join stays in the payload rather than dex guessing
  which one supplied the column. The joins come from the relationships already
  in the snapshot and already priced for the fanout check, so naming them costs
  no extra query. A fully NULL column on a relation with no known join is still
  reported at `high`, without the clause it cannot support.

  The survey needs no baseline: a wholly NULL column in a non-empty relation is
  a defect in the shape the table has now, not a before-and-after drift claim.
  So it speaks on the first snapshot, and on tables the other grain checks skip
  for having neither a measured nor a declared key, which is why a
  metadata-only baseline that previously produced no findings now reports its
  empty tables.

  It is priced inside the gated half rather than added on top of it. The null
  scan goes through the adapter's `profile_estimate` and lands in the same
  per-table estimate as the distinct-count and join-overlap probes, so an
  unconfirmed `maintain grain` or `maintain check` on a metered warehouse quotes
  it up front and a confirmed run spends it against the declared budget. Binary
  and blob columns, which an explore value profile leaves out, are opted back
  into this survey, because a null fraction is meaningful for a blob even where
  a value domain is not, and the estimate then covers exactly the columns the
  executed aggregates do. Only `null_fraction` is read: the aggregates are
  requested without the min/max, shape, and type extras, so no value crosses the
  envelope. An adapter that does not implement `column_aggregates` skips the
  survey rather than failing.

  Not where the issue put it: #227 proposed this under `maintain verify`, the
  free, baseline-free correctness command from #224. It landed on the grain axis
  instead, because the survey is a real scan and a scan belongs behind the
  confirmation gate and the budget. `verify` stays free.

- **`maintain snapshot --project-only` re-pins the project layers without
  re-measuring the warehouse** ([#281]). A repo-wide move of every model file
  and a dbt project rename changes no warehouse object, but the documented way
  to re-pin the baseline afterwards was `explore map --full` and a fresh
  snapshot, which the issue priced at 8.69 GB on its own project. A discipline
  that costs that much to follow after a routine refactor gets skipped, and the
  session that reported this ended green against a baseline 363 hours old.

  The flag reads the transform and semantic layers from the project files as
  usual, and carries the warehouse half of the previous baseline forward as a
  unit: the `warehouse` block itself, the `connector` it was measured on,
  `warehouse_from`, and `cache_updated_at`. It consults neither a connector nor
  the exploration cache, because a cache that has moved on since the baseline
  would silently upgrade the warehouse side of a command whose whole point is
  not to touch it. Preserving the original `cache_updated_at` is what keeps the
  staleness honest rather than laundered: the thin-column-detail and cache-age
  warnings still run against the baseline just written, so an aging warehouse
  side is restated on every project-only refresh instead of being reset to look
  freshly measured.

  Nothing about the run reaches a warehouse. The dialect availability check is
  skipped for this path, so it also runs where no warehouse driver is installed;
  the cost stays `free_local` with no estimate; and the envelope says so in both
  a `warnings` line naming the carry-forward and zero billed bytes, and
  `data.warehouse.carried_forward`, which a host automating the accept can gate
  on. A `maintain check` straight afterwards, against an unchanged warehouse,
  reports no schema, volume, or grain drift.

  Two refusals keep the mode unambiguous. It requires an existing readable
  baseline, since there is no warehouse evidence to carry forward without one,
  and says which command produces one rather than quietly capturing a fresh
  baseline the caller did not ask for. And it cannot be combined with a
  warehouse target (`--connector`, `--path`, `--scope`, `--project`,
  `--dataset`), which is a request error: naming a target for a command that
  opens no connection can only mean the caller expected something else to
  happen. Library callers reach it as `DexEngine.snapshot(project_only=True)`.

### Fixed

- **A project format that declines the staging model still gets its declaration
  reconciled** ([#429], reported by @catincloudlabs). `PlacingProject` was built so
  a format could answer a path for one edit kind and `None` for another, and the
  documented case is a project reduced from a running graph: no authored staging
  model, but hand-written declarations that nothing regenerates. Reconcile asked
  for the `MODEL_SQL` path first and treated `None` as a refusal for the whole
  table, so every schema finding came back advisory with "this project format has
  nowhere for a staging model to land", including the ones that were never about
  dbt SQL. The one mechanical edit such a format could reach was the `unique` test
  on a single-column key, so a tree whose keys were already declared unique could
  not receive an edit at all, and the write tier it implemented was exercised by no
  natural event.

  Schema drift now lands in the declaration the format placed. `column_added` and
  `column_dropped` add and remove the column entry, `nullability_changed` adds or
  removes `not_null`, and the proposal says in its own words that dex authored
  nothing for the model, because a consumer has to be able to tell a half the
  format declined from a half dex dropped. Nothing changes for dbt, which places
  both kinds and takes the re-scaffold as before.

- **A type change no longer reconciles to a plan that changes nothing.** Neither
  the model SQL nor the `schema.yml` dex writes carries a type, so re-scaffolding
  from a retyped profile reproduced both files byte for byte: `column_retyped`
  returned `mechanical`, stored a plan, and rendered two diffs whose every hunk was
  empty. A retype is now advisory on every format, and the proposal names both
  spellings.

  It is not a gap waiting to be filled. `data_type` in the snapshot is the
  connector's own spelling and is never canonicalized, so Snowflake reports
  `NUMBER(38,0)` and `NUMBER(10,2)` both as `FIXED`, BigQuery reports a repeated
  record as `ARRAY<STRUCT>`, and ClickHouse carries `Nullable(Int64)` verbatim. A
  type written from that would be one warehouse's word for the column rather than
  the column's. Two consequences are now stated in the connector references: on
  ClickHouse nullability is part of the type, so a nullability change is reported
  as a retype and gets advice where other connectors get an edit; on Snowflake a
  precision or scale change produces no schema finding at all.

- **A table that drifted on two axes stopped losing one of them.** Schema drift and
  a lost unique key both reconcile into the same `schema.yml`, and reconcile emitted
  two edits on that one path, each pinned to the same content hash. `transform apply`
  wrote them in order and reported `ok`, listing the path twice as written, so the
  second silently replaced the first: the applied project selected the added column
  in its model SQL and did not declare it in its `schema.yml`. Reachable on a plain
  dbt project with `maintain check` followed by `maintain reconcile`, with no second
  format involved, and it is a propose-don't-impose failure, since the edit a human
  reviewed in the diff is not the edit that landed. Everything now folds into one
  edit per path, and an edit that would reproduce the file already there is dropped
  rather than offered.

- **BigQuery `explore map` profiles a table with a `TIMESTAMP` column again**
  ([#430]). Temporal continuity asked for a month-grain gap on every non-PII
  `TIMESTAMP` column as `TIMESTAMP_DIFF(period, prev_period, MONTH)`, and
  BigQuery's `TIMESTAMP_DIFF` stops at `DAY`, so the statement was refused at
  job insert. The continuity subqueries ride the same flat `SELECT` as the
  batch's other aggregates, and the `BadRequest` fallback in `column_aggregates`
  degrades the whole batch, so one optional fraction took every column's null
  fraction, distinct count, min and max, key detection and grain with it, and
  recorded `aggregate profiling failed and was skipped` in `data_quality`. The
  run still returned `ok`. Present since 1.6.6 shipped the feature ([#206]);
  `DATETIME` and `DATE` columns were never affected because their diff
  families accept `MONTH`.

  The month gap on a `TIMESTAMP` column is now
  `DATE_DIFF(DATE(period), DATE(prev_period), MONTH)`. Both operands are
  already `TIMESTAMP_TRUNC(..., MONTH)` periods, so their UTC dates are month
  boundaries and the diff is exact; day and hour keep `TIMESTAMP_DIFF`, and
  the other two temporal types render as before. Whether the batch should
  retry without the optional temporal expressions before degrading to
  metadata-only is left open on the issue: it is a change to the fallback
  contract, not to the expression that broke it.

- **`maintain` stops refusing an engine that was never given a repo root.**
  `check`, `grain`, and `reconcile` each read the project format without
  guarding the construction, and the shipped dbt format correctly refuses to
  build without a repo root, because a dbt project is a filesystem artifact. So
  a host pointed at a warehouse and a baseline with no repository in the picture
  got a refusal from all three, including for the answers that need no project
  at all. Both commands already intended otherwise and said so in their own
  code: `check` builds the warning naming the missing project, runs schema and
  volume, and then died reading the project a second time for the declared
  grain, and `reconcile` notes that only the plan store needs a repo root "so
  the advisory-only path stays reachable for an engine that has none", which it
  was not.

  A project that cannot be built now costs the declarations and the write tier
  and nothing else. `check` returns its free axes, `grain` surveys the measured
  half, and `reconcile` proposes advisory fixes with no stored plan and a
  warning naming the real reason rather than claiming the format declined a
  tier. Nothing changes for an engine that has a repo root.

  `reconcile` also built the project format three times per call, and only the
  first of those was reachable, so it now builds it once and reuses it. A
  project is deliberately not held across commands, but the expensive load is
  memoized inside the instance, so reading it three times in one command loaded
  it three times.

## [1.9.2] - 2026-09-02

### Added

- **`explore profile` drops the fields that are null on every column, and caps
  each value domain** ([#290]). On the 107-column staging table #288 measured,
  every column carried a 12-field object, and one of those fields,
  `pii_overridden`, was null on all 107 of them: emitted 107 times and
  carrying no information in any of them. Several more were null on most
  (`pii` on 100, `min_value` and `max_value` on 61), and the populated
  `value_domain` blocks alone were 19% of the 38 KB payload.

  A per-column field that is null on every column the payload serializes is
  now dropped from each of them and named once, at dataset level, in
  `suppressed_fields`, so the absence is legible rather than mysterious and an
  omitted field can never be mistaken for one that was never part of the
  contract. The judgment is over the columns actually shown, so the payload is
  consistent with itself under both the default summary and `--columns all`,
  and the list sits ahead of `columns`, where a truncated read still reaches
  it. A field that is null on some columns but not all stays on every column:
  a string column's suppressed `min_value` beside a numeric column's real one
  is a finding, not padding. `suppressed_fields` is always present, so an
  empty list is the positive statement that the columns shown carry their
  full shape.

  Each `value_domain` is also capped at its `profile_value_domain_cap` most
  frequent values (`.dex/config.yml`, default 25), with the rest folded into
  the domain's `elided` count, so `values` plus `elided` is still the exact
  distinct total. The default equals the probe's own cap, so nothing changes
  until a repo lowers it. Both reductions apply to the serialized payload
  only: the cached profile keeps every field and every probed value, and a
  library caller reading `ProfileResult.datasets` sees it unreduced.

  Not taken up here: the issue's separate suggestion to compute `min_value`
  and `max_value` for VARCHAR columns. That suppression is a guardrail, not
  an oversight: a string extreme is a raw value, and no raw value crosses
  this envelope. Date and timestamp columns already report their range.

- **`transform plan` warns when a model passes a raw foreign key through into a
  folder whose siblings all resolve theirs** ([#223]). A dimension exposing
  `supplier_id` where every sibling dimension resolves the equivalent key to
  `supplier_name` is a house-convention violation, and nothing noticed until
  review. The check reads the convention out of the project's own models rather
  than out of a rule dex invents, names the siblings that set the precedent and
  the parent model the key could resolve against, and never refuses.

  Four things have to hold together before it speaks, and each one is there to
  keep it quiet. The authored SELECT list has to resolve statically, so a
  `select *` produces silence rather than a hedge. At least three siblings, the
  models sharing the authored one's folder and its layer prefix, each have to
  resolve a key of the same id-suffix shape, and **none** of them may pass one
  through: a single counter-example ends it, which is what keeps a marts folder
  holding both facts and dimensions silent, since a fact table carries raw keys
  legitimately. The key may not be the model's own, so a dimension is never
  warned for exposing its own identity, including a variant named for the same
  entity (`dim_suppliers_eu.supplier_id`) or an aliased spelling of it
  (`dim_customers.cust_id`). And the project has to hold a parent to resolve
  against, a model named for the same entity that produces something other than
  keys, because the fix is a `ref()` and a parent dex cannot name is a warning
  the caller cannot act on.

  Shapes do not cross: a house that resolves every `*_key` has said nothing
  about how it treats a `*_id`. Where the folder is too small to hold a
  precedent, the same convention is read at the layer instead, so a project with
  one flat `models/` directory is covered. The project as the plan will leave it
  is what gets read, so two dimensions authored together are each other's
  precedent and a sibling the same plan deletes is not. Only models the plan
  authors are judged; an existing violation elsewhere is not this plan's warning.

  This is the only warning dex raises on a style judgment rather than on a fact,
  which is why it is the only one a project can switch off:
  `conventions.resolved_keys: false` in `.dex/config.yml`, named in the warning
  itself so the off-switch is one read away. Leaving it on costs a repo with no
  consistent convention nothing, since it stays silent unless the project's own
  models agree unanimously.
- **`maintain verify`: is the project correct right now, with no drift
  baseline required** ([#224], [#225]). Every existing `maintain` subcommand
  answers "what changed", and refuses outright with no `.dex/snapshot.json`
  to compare against. That has no answer for a project that was never
  correct in the first place (a model written wrong, a join against the
  wrong key), which the refusal `no drift baseline yet; run maintain
  snapshot first` was the most frequent refusal across a 103-trial agent
  benchmark's archived transcripts.

  The first finding class: nodes that failed to build, nodes skipped
  because a parent failed (naming it, and walking back through however many
  transitively-skipped parents it takes when the immediate parent was
  itself only skipped), and models the project declares that have no
  relation in the warehouse. All of it is free: the manifest and the last
  run's `run_results.json` are read off disk, and the relation check reads
  only cheap object-metadata listing, never a scan.

  A project that fails to compile is reported first and suppresses every
  other check, since a finding computed from a manifest a broken project
  could not have produced honestly is not a finding at all. `data.suppressed`
  names every finding class that did not run and why (no run results yet,
  no project, an unreachable warehouse), so an empty `data.findings` from a
  degraded run is never mistaken for a clean project.

  This is the epic's first slice, not the whole of it: row-loss/fanout,
  NULL columns, join-overlap, and grain findings (#226-230), folding
  verification into `transform build --verify` (#231), and updating the
  `maintain` skill's own description to cover this diagnostic intent (#233)
  are deferred to their own issues, each independently shippable.

- **`explore profile` leads with the verdict and summarizes wide tables'
  columns by default** ([#288]). Measured on a 107-column staging table: the
  payload's useful fields (`grain`, `candidate_keys`, `data_quality`,
  `row_count`) sat at 97-98% of the byte offset, behind a `columns` array of
  every profiled column. An agent harness that truncates a large tool
  result to a preview plus a spilled file never saw them; the same
  invocations were observed piped through `head`/`tail`/`jq` before the
  agent had read any of it, discarding the column list on purpose to reach
  the part that mattered.

  The verdict fields now lead the serialized payload and `columns` trails,
  the same "key order means nothing to a parser and everything to an agent
  reading a truncated result" fix already used elsewhere in this module.
  Each dataset's `columns` is also summarized by default to the ones
  carrying a finding: PII, a non-zero null fraction, membership in a
  candidate or composite key (or being proven unique), a reported value
  domain, or a mention in one of the dataset's own `data_quality`
  sentences (a word-boundary match, not a substring, so a column named
  `am` cannot match a note about `amount`). The rest are counted in
  `elided_column_count` rather than silently dropped, and `--columns all`
  restores every column.

  This is a new predicate (`Dataset.columns_with_findings`), not a
  widening of the existing `notable_columns` that `explore map`/`diagram`
  already share: that method's notion of "notable" (grain/key/join/PII
  role) has no concept of null fraction or data-quality mentions, and
  widening it in place would have changed what those two commands
  consider notable too.

### Fixed

- **`maintain grain` reported `high` severity on relations too small for
  uniqueness to mean anything.** ([#280]) One `maintain check` produced six
  high-severity grain findings on a real project, all six artifacts of the
  data's shape and none a defect: three on a 4-row table's boolean and status
  columns (only ever unique because the table once held 2 rows), two on a
  change-data-capture changelog whose repeated identifiers are the entire
  design, and one on a composite nobody declared. High severity is the signal
  a triager reads first; six false highs per run trains people to skim the
  axis most likely to carry a real defect.

  A lost-uniqueness finding (`key_lost_uniqueness` / `declared_grain_not_unique`)
  is now damped to `low` rather than `high` below `maintain.grain_min_rows`
  rows (default 100, new in `.dex/config.yml`): on a handful of rows, losing
  uniqueness means the least, and a 4-row table's boolean column "loses" a
  uniqueness it never meaningfully had once a fifth row repeats a value.
  Damped, never dropped: the finding still reports, just not at the severity
  that trains a triager to stop reading, and the damping is named in the
  finding's own `data` (`severity_floor_applied`, `grain_min_rows`) and prose
  rather than being silent. The floor applies uniformly to all three sites
  that emit a uniqueness-regression finding (the single-key, composite, and
  declared-composite checks), and not to `join_orphans_increased`, which
  already grades its own severity from the measured orphan fraction.

  The issue's other two proposed damping rules (never `high` on a
  boolean-shaped 2-value column regardless of row count; judge an
  append-only/changelog relation against its declared dedup key rather than
  every candidate key) are deferred: the issue itself frames the three rules
  as independent, and the row-count floor alone satisfies every acceptance
  criterion.

- **`DexEngine.check()` dropped the object scope its four sibling detectors
  accept, and `transform place --edits-file` was accepted by the parser and
  silently did nothing.** (#344)

  The CLI and `DexEngine` are two independent surfaces over the same
  implementation, and nothing kept them in step: `tests/test_cli_contract.py`
  tests the CLI's envelope contract, `tests/test_engine.py` tests the engine,
  and both stayed green while the two drifted apart. `maintain check <objects>`
  reached the CLI and `maintain.commands.check()` already threaded `objects`
  through, but `DexEngine.check()` hard-coded the call with no scope, unlike
  `schema_drift`/`volume_drift`/`grain_drift`/`semantic_drift`, so a library
  caller could not narrow a drift sweep the way a CLI caller could.
  `DexEngine.check()` now accepts `objects` and passes it through like its
  siblings.

  Building the fix surfaced a second, CLI-only instance of the same class of
  bug: `transform place` inherited `--edits-file` from the block meant for its
  two neighboring propagation verbs (`rename`, `remove`), but `cmd_place` never
  read it, so the flag parsed and did nothing. It is no longer accepted there.

  A new parity test (`test_cli_contract.py`) now walks every `COMMAND_SURFACE`
  subcommand against `DexEngine`, comparing capability rather than flag
  spelling (the translation between the two surfaces is often deliberate: a
  shared `argument` positional means a different keyword per subcommand, a
  negating flag pair collapses into one tri-state parameter, a file path
  becomes parsed content), with an explicit allowlist naming every CLI-only
  subcommand and why (`demo` writes a file outside `DexEngine`; `transform
  test` is scaffold-only and reachable as `test_scaffold`, not a method; `viz
  preview` is not yet implemented). The rule that a new subcommand needs a
  `DexEngine` method, or an allowlist entry with a reason, is now written next
  to `COMMAND_SURFACE` in `cli.py`, where a contributor adding one will see it.

  That parity test caught a third instance of the same drift the moment this
  branch met `main`: `explore inventory --limit`/`--all` (#289) reached the
  CLI and `explore.commands.inventory()`, but `DexEngine.inventory()` was
  never updated to accept them, so a library caller could not widen or lift
  the rank cap the way a CLI caller could. `DexEngine.inventory()` now
  accepts `limit` and `show_all` and passes them through.

- **`data.spend` is now the only place any command reports what it billed**
  ([#276]). `transform build` stamped its billed magnitude twice, once under
  `data.spend` like every other billed command and once as a top-level
  `data.bytes_billed` that no other command carried:

  | Command | `data.bytes_billed` | `data.spend.bytes_billed` |
  |---|---|---|
  | `transform build` | 4750049280 | 4750049280 |
  | `maintain check` | absent | 891289600 |

  A caller that reads the top-level key and defaults a miss to zero therefore
  reports that `maintain check` was free. It was not; it had just scanned
  0.89 GB. That happened in a real session, the wrong figure was reported to a
  human, and it survived into the first draft of a written cost report before
  being caught by reconciling the envelopes against `.dex/spend.jsonl`.

  Silently under-reporting spend is the one class of envelope defect that
  undermines the cost-governance guarantee rather than merely annoying the
  caller, and this one is invisible from the caller's side: an agent reading one
  key and getting nothing cannot distinguish "this cost nothing" from "look in
  the other key", and both readings are plausible. So the duplicate is removed
  rather than propagated. A key that exists on one command and not another is
  worse than a key that never exists, because at the top of `data`, where a
  command's own findings live, an absent key reads as a value.

  The same rule has a second half, which was also broken on builds. A billed
  command now reports the unit key whatever it settled at, zero included: a
  build that billed nothing used to omit `data.spend` entirely, which is the
  identical ambiguity one level down. And where a figure is genuinely
  unavailable it is reported as `null` with a note saying why, never as zero.
  That case is real: if dbt executed statements and reported no billing figure
  for any of them, what the build cost is unknown, nothing is appended to the
  ledger, and rounding it down to zero would be the same under-report by
  another route. A build that died before executing anything did bill nothing
  and still settles at zero.

  Two smaller consequences of making the rule uniform. On ClickHouse Cloud a
  build's translated figures (compute-unit-hours, USD) are reported at zero
  seconds too, rather than being the same present-sometimes key one level
  further down. And a build now tolerates a ledger read failure at settlement
  the way gate settlement already does, reporting
  `data.spend.session_spent_today: null`: what the build billed came from dbt
  and is exact either way, so a store that goes away must not turn a build that
  already spent into a failure that reports nothing.

  Key parity across `transform build`, `maintain check`, `explore query`,
  `explore map` and `explore profile` is now a contract test, asserted as an
  equality between commands rather than against a list of expected keys. What a
  connector reports is the connector's business; which command asked cannot be.

### Changed

- **Successful envelopes now identify the resolved connection.** A compact,
  constant top-level `connection` block reports the connector, non-secret target
  coordinates, and whether resolution came from a flag, `.dex/config.yml`, an
  environment variable, a dbt profile, or directory-local DuckDB inference. It
  is stamped at the shared CLI boundary without an additional warehouse call,
  and is covered by the envelope secret scanner. CLI help and no-connector
  errors now also clarify that `DBT_PROFILES_DIR` locates `profiles.yml` for dbt
  operations and last-resort credential discovery; it does not select dex's
  connector or override its explicit/configured target.
- **`explore query` results now identify their columnar payload shape in the
  envelope.** Single-query `data`, batch `data`, and every `data.results[]`
  entry carry `"shape": "columnar"`, so a successful response points callers
  to `columns`, `types`, and `cells` without requiring documentation or source
  inspection. The compact result layout itself is unchanged.

- **Join overlap probes now share their table references, so verification costs
  what the relations cost rather than what the join count costs** ([#398],
  reported and diagnosed by [@catincloudlabs](https://github.com/catincloudlabs)).
  `explore relationships --verify` issued one statement per candidate join, and
  each of those statements reads two tables. On a connector that charges a
  minimum per table referenced, a graph's probes therefore settled at twice its
  edge count in floors, and a dimension five facts join paid its own floor five
  times. The answers being bought are two aggregates per join, which are
  kilobytes. Measured on a nine-edge star schema over seven tables: 180 MiB
  priced, against 32 MiB of scan. Four fifths of the bill was floor, and it
  recurred on every run that verified.

  The probes are now batched. Joins that share a child relation are measured
  against one read of that child, and a batch's children are combined into one
  statement, so each statement names each of its tables once. The same schema
  now prices at 70 MiB in one statement rather than 180 MiB in nine, and the
  scan is unchanged at 30 MiB: what went away was floor, not measurement. Every
  per-join result is identical, which the suite asserts by verifying the same
  warehouse one statement per join and again in one batch and comparing.

  `--infer-by-overlap`'s sweep is batched the same way, and it is the bigger
  saving: the sweep runs up to fifty probes, so it was paying a hundred floors
  for a pool whose answers are two counts apiece. `maintain grain`'s join-fanout
  re-check goes through the same path and inherits it.

  Nothing about the contract moved. The set of joins that gets priced is still
  the set that gets run, both still selected through `probe_candidates`;
  `probe_statements` still returns exactly the SQL that will execute, so a
  billed caller's dry-run estimate stays truthful; and a budget exhausted
  part-way through still keeps every measurement taken before it, now at
  statement rather than join granularity.

- **`explore query` now carries compact cache-backed column and query notes
  beside result cells.** When projected columns resolve to already-profiled
  cached relations, the payload can include `column_notes` for non-zero null
  fractions, PII flags, and selected-grain coverage. Queries that group or join
  can also include `query_notes` comparing grouping keys to known grain and
  reporting verified cached join overlap. The annotations are strictly additive,
  cache-only, and omitted when dex cannot resolve them without guessing.

- **An over-ceiling refusal now says how far this connector's estimates have
  historically run from what they actually billed** ([#278]). A transform build
  was refused at an estimated 6.9 GB against a 5 GB ceiling. Re-run at a raised
  ceiling, the same build billed 4.75 GB: the estimate was 45% high, and the
  refused build would have fit comfortably inside the original ceiling.

  That is systematic rather than unlucky. A BigQuery dry-run estimate on a
  partitioned or clustered table is an upper bound by construction, which dex
  documents, so every large build on such a warehouse over-estimates and the
  ratio is reasonably stable per project.

  The refusal itself is correct and does not move: a ceiling that confirmation
  can override is not a ceiling. What it lacked was any basis for the decision
  it hands back. "Raise the budget or narrow the work" is answered by a guess,
  and the guess is made under the natural, wrong impression that the estimate
  approximates the cost. Guess low and the command is refused again; guess high
  and the ceiling stops meaning anything.

  dex already held the answer. `.dex/spend.jsonl` records what every prior
  command on this connector settled at, and settlements now carry the estimate
  they were admitted on beside it, so the refusal ends with the observed ratio:

  > The last 8 settled bigquery commands in this project's spend ledger billed
  > a median 69% of estimate (range 61%-88%), so this estimate is probably an
  > upper bound rather than the cost. The ceiling binds on the estimate and not
  > on what settles, so admitting this command takes a budget above
  > 6,905,293,058, at which it would be expected to bill around 4,764,652,210
  > bytes_scanned.

  The second half is not decoration: the ceiling is checked against the
  estimate, so a caller who read only the ratio would set a budget at 69% of
  the estimate and be refused a second time by arithmetic.

  Three rules bound what the sentence may claim. It is **per connector**, never
  pooled, so a free DuckDB history cannot calibrate a billed BigQuery refusal
  (and one level down, a `billed_seconds` history can never divide a
  `billed_bytes` estimate). One **command** is one data point, not one
  statement, so a command that settled six times against one estimate is not
  read as six commands that each billed a sixth. And with fewer than three
  settled commands to draw on, the refusal **says it has no ratio** rather than
  inventing one from two data points, which an operator has no way to tell
  apart from evidence. Two kinds of run are excluded as misleading: a command
  killed mid-flight, whose reservation stands with no release and whose
  settlements are partial by definition, and a run that billed zero, which is a
  cache hit the refused command will not repeat.

  Reading the ledger back is a new **optional** store capability,
  `SpendHistory` (`spend_entries`), alongside the existing optional `SpendLock`.
  All three shipped backends implement it and `SpendHistoryContract` ships in
  the conformance suite. A backend without it loses the sentence and nothing
  else: no guard is narrower than it looks, so unlike a missing spend lock,
  nothing warns. A ledger that cannot be read is swallowed for the same reason:
  the refusal has already been decided, and trading it for a different error
  would cost the caller the thing they need to keep the thing they merely
  wanted. Projects upgrading into this see the no-history sentence until they
  have settled enough new commands, since entries written before this carry no
  estimate to compare against.

- **A project is now asked once for a cumulative spend ceiling, instead of
  warned about it forever** ([#283]). With `budget.session_ceiling` unset, every
  billed command carried a warning that nothing bounded the day's total across
  commands. The sentence was accurate and well worded. It was also the default
  state of every new project, and it repeated on every billed command, which is
  the condition under which warnings stop being read: in one observed session
  five billed commands ran to 6.60 GB bound by their per-command caps alone,
  each one carrying the warning, and the aggregate was bounded by nothing.

  `budget.ceiling` is refused when missing, on the stated grounds that nothing
  runs unbudgeted; `budget.session_ceiling` was only warned about, on the
  stated grounds that refusing would break every project that never set one.
  Both positions are defensible on their own, and the gap between them is where
  an unbounded day lived.

  So the default becomes a decision. The first billed command in a project with
  no recorded decision returns `needs_confirmation` naming a
  `suggested_session_ceiling` (five times that command's own estimate, in the
  connector's unit, offered as a starting point rather than a recommendation:
  the only figure dex can honestly reason from is what this caller's own work
  costs). `--session-ceiling <value>` sets one and `--no-session-ceiling`
  records that the project runs unbounded; either answer is written into
  `.dex/config.yml`, reported as an `update` diff, and nothing asks again in
  that project.

  The ask is the last check before spend, after the confirm handshake and the
  per-command ceiling, so an unanswered one has run nothing, booked no headroom,
  and reached the spend ledger not at all. The unconfirmed cost ask that
  precedes it carries the same suggestion in `notes`, so a caller who reads one
  payload answers both in a single re-run and never meets the second ask.

  Three cases are never asked. A project that already set
  `budget.session_ceiling` is unaffected in every respect. A project that
  recorded a decline is never asked again, and the decline loosens nothing: the
  warning still fires on every billed command, and now names the decline, so a
  reader can tell a settled choice from a project that was never asked. A
  config-free ad-hoc read (`--connector`/`--path` with no project) has no
  committed file to record an answer in, so asking would be asking a question
  the caller cannot answer, and it keeps the warning alone. A host holding its
  own `DexConfig` object is likewise never asked, since the file at that root is
  not the settings in play; library callers answer through
  `DexEngine(session_ceiling=...)` / `DexEngine(decline_session_ceiling=True)`,
  which refuse rather than silently do nothing when there is no config to write.

- **An exhausted budget is now refused by the cost gate itself, rather than by
  a check each adapter had to remember to write** ([#316]). The server-side cap
  is an integer because every connector's cap setting takes one, and on the
  time-paradigm connectors a cap of 0 does not mean "spend nothing" but *no
  limit* (Postgres `statement_timeout`, ClickHouse `max_execution_time`,
  Databricks `STATEMENT_TIMEOUT`). Exhaustion and "no cap applies" were already
  distinguishable at the boundary, 0 against `None`, but telling them apart was
  still left to the caller, and all six billed adapters did it the same way in
  their own billed-statement path. That is a convention, not a contract: one
  forgotten `if` in a new connector hands the server a 0, which removes the
  backstop at exactly the moment the budget is nearly spent, and fails in the
  most expensive possible direction while looking like an ordinary run.

  `CostGate.remaining_for_statement` is now the private
  `_remaining_for_statement`, reached only through `CostGate.statement_cap`,
  which raises `OverCeilingError` on the shortfall. Its public result is
  therefore either `None` or a strictly positive cap the server will honour,
  with nothing in between for a caller to misread. `statement_cap` takes the
  `unit` the refusal should name in the connector's own vocabulary (a
  "database-second", a "warehouse-second", a "byte") and an optional `minimum`
  for the smallest cap that server can usefully be given, which is how
  BigQuery's 10 MB per-query billing minimum is expressed rather than as a
  seventh hand-written check. The six per-adapter refusals are deleted, and the
  property they enforced between them is now tested once, centrally: no code
  path can hand a server a cap value that the server reads as unlimited.

  The refusal also carries its `Cost` now, which the BigQuery one did not, so a
  shortfall reports the paradigm and ceiling it was measured against instead of
  an empty cost block on a spend refusal. The BigQuery shortfall message names
  the per-query minimum the cap fell under rather than the connector.

## [1.9.1] - 2026-08-31

### Changed

- **`dex --help` now orients a stranger instead of dumping bare flags and
  subcommand names** ([#296]). The top-level help carried a throwaway
  one-line description, a subcommand list with help text on `demo` alone,
  and ten undocumented flags: none of it said what Explore, Transform, and
  Maintain do, how to point dex at data, or what to run first against an
  unfamiliar warehouse, which is exactly what the CLI's first-ever caller
  needs answered.

  The description now names the three verbs, every group carries its own
  one-line help text in the subcommand listing, and an epilog covers
  pointing dex at data and the one command to run first (`dex demo` with
  no warehouse, `dex explore map` with one). A bare `dex` used to fail with
  argparse's "the following arguments are required: group"; it now prints
  the same orientation and exits 0, since a stranger's first keystroke
  should not spend itself on an error about an argument they do not know
  exists yet.
  
### Added

- **`--warm`, so the engine's install is paid before anyone is waiting on it**
  ([#201]). The first command in a fresh environment installed the whole
  dependency closure before doing any work: on the terminal recordings from an
  agent benchmark run, 28.8s at the median for a session's first call against
  0.2 to 0.5s once warm. There was no way to pay that anywhere else, so it
  landed on whoever asked the first question, and an agent budgeting its own
  wall clock could lose a real share of it to setup.

  The skill wrapper now answers `--warm` itself: it resolves the extras, installs
  them, prints one envelope naming what it installed and how long it took, and
  exits without running a command. Run it as a container build step, a CI setup
  step, or once after installing the plugin. It resolves through the same path a
  real run does, which is what stops it warming an environment the next command
  would contradict: bare `--warm` takes the connector the run directory resolves
  to, `--warm --connector snowflake` names one before a project exists to name it,
  and `--warm explore cluster` covers what that command adds on top, since a
  feature extra resolves into an environment of its own and would otherwise stay
  cold. From an empty uv cache, warm-up then a trivial command is 7.5s then 0.20s,
  where the same first command was 10.2s.

- **`explore inventory --rank` caps its payload by default** ([#289]). Ranking
  worked correctly, every object carried a populated `rank_score` sorted
  descending, but nothing capped how many came back: against a 2,356-model
  project a single call returned all 3,493 objects in a 464.7 KB payload,
  and every real invocation observed in an agent benchmark run got piped
  through `head` by the caller before being read. `--rank` now defaults to
  the top 30 by score; `--limit N` widens it, `--all` lifts the cap
  entirely (today's behavior), and both are no-ops without `--rank`, since
  the unranked list carries no order to cut a shortlist from. Elided
  objects are counted in `elided_object_count` and named in a note, the
  same cap-and-count convention `explore map` already uses.

  A ranked call also now states its basis in `notes`: size, naming
  convention, and shape feed the score, and connectivity does not, because
  inventory runs no relationship pass (`explore map`'s rank does include
  it). Per-object one-line rank justifications were part of the original
  proposal but are deferred: they need `rank()` to expose per-signal
  contributions rather than only the final score, which is new design work
  the capping fix does not need.

- **`maintain schema` detects a model added, removed, or content-changed
  since the baseline** ([#164]). The transform layer's fingerprint (model
  names, per-file content hashes) was captured on every snapshot and
  reported back as `file_count`/`model_count`/`source_count`, but nothing
  ever diffed it: a model added to the project, removed, rewired to a
  different `ref()`/`source()`, or edited in place all raised zero drift.
  Only a warehouse table left orphaned by the change was ever caught
  ([#113] / PR #146). `transform_drift`, symmetric with the semantic axis's
  existing `definition_added`/`_removed`/`_changed`, closes that gap with
  `model_added`, `model_removed`, and `model_changed` findings, folded into
  the existing `schema` axis rather than a new one of its own (it already
  loads the project's transform layer for `orphan_relation`).

  `model_changed` diffs content hashes through a new `TransformLayer.
  model_paths` (model name to the one file that builds it), so it also
  catches a rewired `ref()`/`source()` call without a second comparison:
  rewiring one changes the file's text, and so its hash. A baseline pinned
  before this field existed has an empty `model_paths`, and a model missing
  from it is skipped for the content comparison rather than reported
  changed.

  Reconcile treats `model_*` findings the same way it already treats a
  semantic `definition_*` finding: the project's own edit, not a
  warehouse-side problem to fix, so no proposal is generated, just a nudge
  to re-run `maintain snapshot` if the change is intended.

  This reverses a previously deliberate, tested design decision (a
  regression test locked in "no detector diffs the model list" as intended
  behavior); that test now pins the opposite, and the reasoning for both is
  recorded on it and on `transform_drift` itself.

- **ClickHouse Cloud is now a first-class guarded deployment** ([#312]).
  `clickhouse.deployment: cloud` selects `compute_time`, corroborates
  `system.settings.cloud_mode`, and derives live capacity from every replica's
  `CGroupMemoryTotal`. Binding budgets and the ledger remain seconds; envelopes
  add approximate compute-unit-hours and optional USD using the configured real
  CU price. Missing, denied, partial, or inconsistent capacity refuses before
  billed work, while self-hosted ClickHouse remains backward-compatible
  `db_load` with no CU or currency fields.

  A parameterized fixture now serves both the exhaustive free container suite
  and a narrow protected Cloud suite. Versioned automation provisions the exact
  dedicated service at fixed minimum capacity with five-minute idling, isolated
  `dex_ci_*` database identities and durable caps, a service-scoped usage API
  key, GitHub environment configuration, a pre-SQL 2-CHC/day admission check,
  rotation, local execution, and bounded teardown.

### Fixed

- **dex no longer builds, locks, or borrows from the caller's Python project**
  ([#201]). `uv run` is project-aware, and the wrapper reached the engine from
  the caller's working directory without opting out. In any repo holding a
  `pyproject.toml`, uv therefore installed *that project* first and layered the
  engine on top: a `.venv` (262 MB in a plain dbt-core and pandas project) and a
  `uv.lock` written into a tree dex was asked only to read, neither of them
  anything the user reviewed. The same sync put the caller's dependencies on the
  engine's import path, so the engine ran against whatever the repo happened to
  have rather than the closure it pinned, and a project that failed to build took
  every dex command down with it, with a uv build error in place of an envelope.

  Both uv invocations now pass `--no-project`, and the safety spine asserts it
  structurally on the commands the wrapper builds. This was also where most of a
  command's latency went, since installing the caller's project is far more work
  than resolving the engine: a first command in such a repo drops from 10.2s to
  8.2s cold and from 0.27s to 0.20s warm, and the repo is left exactly as it was
  found. The wrapper also execs the engine instead of spawning it and waiting,
  so the exit code and any signal reach the engine directly.

- **`explore cluster` against a connector with no registered sampling clause
  silently read the whole table, priced only as a bigger bill.** (#313)

  `_sample_parts` (`explore/cluster.py`) falls through to a plain informational
  note, `"no sample clause (unrecognized dialect)"`, for any dialect it has no
  case for. Every shipped connector has one today, so nothing broke; the risk
  was the next connector, added without a matching entry, degrading silently
  instead of failing. The note was easy to miss inside `notes`; it is now also
  escalated to `warnings`, which a caller checking cost cannot miss.

  A new test walks every dialect in the adapter registry against
  `_sample_parts` directly, so a connector added without a sampling entry now
  fails at merge rather than at someone's month-end bill.

- **`transform` skill docs claimed BigQuery has no upfront `transform build`
  estimate** ([#322]). dbt itself has no dry-run, but the engine compiles the
  project and dry-runs each node itself, so the first unconfirmed
  `transform build --target dev` call already returns `needs_confirmation`
  with `estimated_bytes` and a `per_table_bytes` breakdown, the same shape
  the scanning `explore` commands use. The doc told an agent to skip that
  free, immediate estimate and ask a human for a budget figure instead,
  while the same sentence forbade inventing one, two halves of one
  instruction that could not both be followed. Corrected to read the
  reported estimate (`per_table_bytes` names which node drives the cost)
  and confirm with a budget grounded in it. Checked every sibling
  connector's wording for the same drift; none repeats it, since their
  "no dry-run" statements are about the warehouse itself, a true and
  different claim from this one
  about the engine's own compile-time estimate.

- **Redshift: `explore map` and `explore profile` died on any table with a
  `TIMESTAMPTZ` column, and on any slash-date string column.** Two spellings in
  the generated profiling statement are refused by the Redshift server, and
  because both ride the single batched aggregate pass, either one failed the
  whole profile rather than degrading one statistic.

  `DATEDIFF` resolves to `pg_catalog.date_diff`, declared over
  `DATE`/`TIME`/`TIMETZ`/`TIMESTAMP` with no `TIMESTAMPTZ` overload, while
  `DATE_TRUNC` over a `TIMESTAMPTZ` column returns `TIMESTAMPTZ`. So the periods
  the temporal-continuity probe diffs were exactly the shape it rejects, with
  `function pg_catalog.date_diff("unknown", timestamp with time zone, timestamp
  with time zone) does not exist`. Both operands are now cast to `TIMESTAMP`:
  total for every type that reaches the probe, and shifting nothing, because it
  applies to both sides by the same rule.

  `SUBSTR`, the spelling the shared type-contradiction expressions use for the
  slash-date component extraction, is refused by name (`SUBSTR() function is not
  supported (Hint: use SUBSTRING instead)`) at execution over a real table, not
  only in a leader-node-only query. The idiom is now a per-connector callable
  with the shared `SUBSTR` as the default, because the swap is not universal in
  the other direction either: BigQuery has `SUBSTR` and no `SUBSTRING`.

  Both are pinned offline against the Redshift fake, with a `TIMESTAMPTZ` column
  added to the fixture: the previous one profiled a bare `TIMESTAMP`, which is
  why an offline test asserting the generated statement passed while the live
  one could not run.

- **A progress line could fail a profiling run that had already billed.**
  `ProgressReporter`'s `stream` was a `TextIO = sys.stderr` default argument, so
  it captured whatever `sys.stderr` was when the module was first imported and
  wrote there for the life of the process. Under pytest that object is the
  capture buffer live at collection, closed long before any run is slow enough
  to cross the five-second progress gate, so a live `explore map` profiled the
  whole schema, spent its compute seconds, and then returned
  `errors: ['I/O operation on closed file.']` instead of the map. The same
  binding sent progress to the wrong place for any embedder that reassigns
  `sys.stderr` or wraps a call in `contextlib.redirect_stderr`.

  The stream is now resolved when a line is written, and the write is
  best-effort. A diagnostic that narrates work already done, and on a metered
  connector already paid for, is never worth failing that work over.

- **A fact table's parent-plus-line grain was discarded before it could be
  probed, and the probe spent its budget on a pair that could not be a key**
  ([#377]). The composite-key probe ranks candidate pairs and then removed any
  pair sharing a column with a better-ranked one at a similar distinct-count
  product, as the same hypothesis with different filler. On a fact table it is
  not: a pair of two id-shaped columns sorts first, claims both its anchors, and
  every pair reusing either is dropped, including the parent-plus-line pair that
  is the grain. Measured on BigQuery over a six-row order-items table, dex probed
  `(customer_id, order_id)` and `(amount, line_number)`, proved neither, left
  three of five probe slots unused, and reported `composite_keys: []` with the
  note `no candidate key detected; grain unknown`. The pair it never asked about
  was the key. This is the successor to #168: raising the cap from three to five
  did not help, because the removal happens before the cap applies.

  **The redundancy rule now orders candidates instead of removing them.** A
  near-duplicate pair goes behind every pair that is not one, and the cap is
  filled from the preferred pairs first and the demoted ones after. The rule was
  worth keeping, since spending a scarce cap on genuinely different hypotheses is
  right, but it can only earn that while the cap binds; with slots free, dropping
  a ranked candidate saves nothing and can cost the grain outright. The cap stays
  at five and remains the spend guard. The ranking is unchanged: ranking by
  closeness to the row count instead, which the report also proposed, would put a
  real two-id grain last rather than first, trading one systematic failure for
  another.

  Proven pairs now come back smallest product first. Filling the cap makes two
  proven composites on one table reachable where only one was ever probed before,
  and `detect_grain`, `explore summary` and the cumulative-metric picker all read
  the first entry as the grain, so a superkey of two id columns that happen to be
  unique together must not outrank the tighter key.

- **A metered composite-key probe that the budget could not fully cover gave up
  the grain instead of narrowing** ([#377]). Every combination is another scan,
  so the charge scales with how many pairs ride along, and the gate was
  all-or-nothing: a budget covering four pairs of five bought none of them and
  the table took `composite-key probe skipped`. The pairs arrive best-ranked
  first, so that threw away the part most likely to hold the grain for no saving.
  The probe now spends on the longest affordable prefix and says which pairs went
  unasked, and skips outright only when it cannot afford one. The search, both
  notes, and the reasoning live in `adapters.base` rather than in each of the six
  metered connectors. On BigQuery, where the charge is per statement rather than
  per pair and floors at the per-query minimum, a probe already priced at that
  floor and still refused stops the search instead of re-pricing prefixes that
  cannot cost less.

## [1.9.0] - 2026-08-27

### Changed

- **`explore semantic list --local` reads the project through the project seam
  instead of parsing dbt's artifacts itself** ([#353]). Both the catalog read and
  the PII gate's column resolution called a private function on the dbt module and
  re-parsed the compiled semantic manifest, so the local semantic read path was
  hardwired to dbt while a format-neutral seam designed for exactly this sat unused
  beside it.

  A project format now answers `semantic_catalog()`, one optional protocol beside
  tier 2, and the format owns the reduction from whatever it holds on disk into the
  neutral catalog. That deletes a parser rather than adding one, makes the local
  catalog format-agnostic as a side effect, and means a second semantic-layer
  format inherits a working local read path instead of needing a third parser. The
  same seam carries the `(relation, column)` map the PII request-gate resolves a
  dimension token through, which puts that resolution where the knowledge is.

  **Beside tier 2 rather than a third member of it.** The project protocols are
  `runtime_checkable` and the tier is checked structurally, so adding a member to
  `MaintainProject` would have silently dropped every format implementing the two
  existing ones to tier 1, and `maintain` would have degraded to "cannot be a
  drift baseline" for a format that is one. It is also a second channel rather than
  a widening of `semantic_layer()`, which is a fingerprint: it hashes what the
  author wrote so a stored baseline survives a dbt upgrade, and it is right to
  throw away the types, labels, aggregations and composition a reader needs.
  Widening it to serve reads would have cost it the stability it exists for.

  A format that reads no semantic layer implements nothing here and is refused by
  name, rather than returning an empty catalog that reads as a layer with nothing
  in it. `SemanticCatalogContract` is the conformance suite for the new channel,
  and there is now a control asserting `explore semantic list --local` actually
  routes through the seam, which is what the tier-2 layers already had.

- **Three behavior changes that come with the semantic-layer work, none of which
  breaks the contract.** A metric query whose backend cannot read its own filter
  dialect is now refused rather than screened on its group-by half alone
  ([#357]); both shipped backends read theirs, so no shipped path changes. On an
  install with the `[semantic]` extra, `explore semantic list --local` returns
  more dimension rows than before and reports `queryable_paths` rather than
  `declarations`, because the join graph is now resolved ([#356]); the payload says
  which of the two it is holding either way. And the grain vocabulary a group-by
  token is read against widened from five values to the layer's own, so a token
  ending in something like `__hour` is now read as a grain suffix ([#355]).

- **`semantic.backend` is still accepted, and reads as one spelling of the two
  new axes** ([#348]). `backend: local` is dbt plus the local deployment,
  `backend: dbt_cloud` is dbt plus the hosted one, and `api` and `cloud` remain
  accepted spellings of the latter. Nothing in an existing `.dex/config.yml`
  needs to change. Setting `backend` and `deployment` together is fine while
  they agree and refused when they contradict: they are two spellings of one
  choice, and picking a winner would leave the other accepted and ignored, which
  reads as a setting that took effect. A vendor or deployment dex does not ship
  is refused by name rather than resolving to the default.

- **Three behavior changes that come with the row-count and ledger fixes, none of
  which breaks the contract.**

  **A BigQuery profile estimate rises for any object the warehouse keeps no row
  count for**, which is every view and every external table. The escalation reserve
  is held at estimate time, before any aggregate has run, and it was dropped for
  these objects on the grounds that their probes provably could not run. Now that
  the aggregate's count reaches them, they can, so the reserve has to cover them,
  and with no count yet to narrow it the maximum is the only honest hold. Measured
  on three external tables over GCS parquet: the estimate went from 31,457,280
  bytes to 125,829,120, of which 94,371,840 is reserve for nine probes that may
  never be issued. `profile_reserve` attributes that on the handshake and on an
  over-ceiling refusal, so the number is explained where it is quoted, and a
  provably empty table (a real metadata zero, on a kind that maintains one) still
  reserves nothing. Narrow the work or raise the budget; the reserve is released,
  not spent, when a probe does not run.

  **`cost.ceiling` on a free command no longer tightens to the session
  remainder.** Computing that bound needs a reading of the day's spend, and a
  command that cannot spend no longer takes one. Every billed path still reads
  before it decides, so no ceiling that binds anything has changed.

  **A BigQuery or Snowflake view reports a real row count after it is profiled**,
  where it previously reported none, and so gains the uniqueness proofs, composite
  keys and data-quality notes that a row count unlocks. This one is worth calling
  out because issue #375 predicted the opposite: it asked for a view's behavior to
  stay unchanged on the grounds that the view branch was the working pattern being
  copied. It was not working.

- Refactored the unreleased semantic-layer implementation into a neutral catalog
  domain, composed response model, shared request policy, typed backend descriptor,
  hosted GraphQL transport and local MetricFlow runtime. The CLI and envelope stay
  unchanged; the internal backend/catalog seam is intentionally allowed to change
  before release. Malformed hosted tabular JSON now returns a clean semantic
  backend error instead of leaking a decoder exception, and a scoped catalog no
  longer carries time-axis caveats for metrics outside that scope.

### Fixed

- **A ledger outage took down commands that never spend** ([#374]).
  `connect.new_cost_gate` documents the design: the day's spend is passed as a
  reader rather than a number, so the gate re-reads it when it admits work. But
  `CostGate.__init__` ended by calling that reader, and a gate is built at every
  connection assembly on a billed connector, free commands included. On a
  deployment whose store keeps the ledger on a network, a store outage therefore
  failed `connect test` and `explore inventory` alongside the billed commands
  that had a stake in the answer, and it failed them as `reason: internal`,
  because the backend's own exception was neither a `DexError` nor a `ValueError`.

  Nothing reads the ledger now until something needs the number. Billed admission
  reads it and fails closed on a failure, as a named `LedgerUnreadableError`
  carrying the cost and saying nothing ran. Settlement tolerates a failure instead,
  because it re-reads only so the summary can report the day's total and the
  release it performs needs no reading, so a backend that went away mid-command no
  longer turns a command that already ran into a refusal at the end of it. Free
  commands never reach the ledger at all, with one deliberate exception:
  `connect test` exists to report what the budget looks like, so its capability
  payload takes one guarded read and reports `budget.session_spent_today: null`
  when the ledger cannot be reached, rather than failing the report it is part of.

  One thing that came out of writing the test rather than the fix. `charge` takes a
  cheap local path for a statement inside what the command already booked, and with
  no booking that path computed a ceiling with the session bound simply missing. A
  caller charging a statement without going through the handshake first would have
  had a configured cumulative cap silently not apply. It now goes through admission
  whenever a cumulative ceiling is set and no reading stands behind it.

- **BigQuery external tables cached `row_count: 0`, so profiling called them
  empty and their grain went undetected** ([#375]). BigQuery maintains no row
  count for an external table and reports `num_rows` as a real `0`, verified live:
  an external table over GCS parquet holding rows reports `0` rows and `0` bytes,
  indistinguishable from a table that genuinely is empty, while its profiling
  aggregate returns correct column statistics. That zero was stored as a count, so
  the table profiled with a false `empty table (no rows)` note, scored its size
  signal as `log1p(0)`, and lost the two probes that take a row count as an
  argument: the exact-distinct escalation, so every uniqueness verdict stayed an
  approximation nothing is allowed to conclude from, and the composite-key probe,
  so a table whose grain is a pair reported no grain and scaffolded no key test.

  The classification is now an allowlist of the kinds BigQuery keeps counts for
  rather than a list of the kinds it does not, so external tables, snapshots and
  anything the API names next are read as unknown instead of empty. An absent
  `table_type` still means a base table, which is what "the server has not said
  yet" means. And the count the report expected to arrive from the aggregate now
  actually does: `_read_aggregates` read `COUNT(*)` off every batch and discarded
  it, so the pattern the fix was supposed to copy did not exist for views either.
  It is captured and supersedes the metadata for the rest of the command, the way
  it already did on Postgres, Redshift, ClickHouse and Databricks. A genuinely
  empty external table gets its note from the aggregate's zero instead of the
  metadata's. Snowflake had the identical gap on views and is fixed with it.

  `maintain volume` runs on free metadata, so it still has nothing to compare for
  an object the warehouse does not count. It now names those objects instead of
  returning no finding for them, because an absent finding reads as "checked, and
  nothing moved".

- **A governed macro for dropping orphan relations** ([#151]), the execution
  half PR #146 deferred when it shipped `orphan_relation` detection
  ([#113]). `maintain reconcile` used to hand back a bare `DROP TABLE ...;`
  string for a human to type by hand; it now proposes scaffolding
  `transform macro drop_orphan_relations` and running it through `dbt
  run-operation`, with the exact invocation (the finding's identifier
  already filled into `--args`) spelled out in the proposal. Reconciling
  more than one orphan in a run adds one more warning naming a single
  batched invocation for all of them.

  The macro itself takes an explicit list of relations (nothing inferred),
  is dry-run by default, resolves and drops through `adapter.get_relation`/
  `adapter.drop_relation` rather than a hand-written DDL string, and refuses
  to run at all if any named relation is still a live model, seed, or
  snapshot in the current manifest, so a typo in the list cannot delete
  something real. A relation that no longer exists in the warehouse is
  skipped rather than raised on, so the same list is safe to re-run per
  target. dex still never executes it: authoring the macro and printing the
  invocation is as far as dex's role goes, the same boundary `transform
  macro` already draws for every other shipped macro, and the human runs it
  under the project's own deploy identity.

  Two pieces of the original issue are explicitly deferred rather than
  bundled in here, matching the scope PR #146 itself drew: a three-state
  classification (provable dbt orphan / foreign object / unknown) needs dex
  to retain more than the single most-recent `maintain snapshot`, which
  today's storage protocol does not keep; and running the macro directly on
  a dev target through the existing build preflight is a separate, bounded
  addition to `transform build`'s dbt-invocation surface.

- **The skill wrapper installed neither semantic extra, so most of
  `explore semantic` refused through the skill** ([#358]).
  `skills/<skill>/scripts/run.py` picks the packaging extras `uv` resolves before
  the engine exists. It resolved the connector's extra and added `[cluster]` for
  `explore cluster`, and had no equivalent for `explore semantic`, which has
  shipped since 1.8.0. Through the skill, `--api` refused with
  `the hosted semantic-layer backend needs the [semantic-api] extra` and
  `query --local` refused for `[semantic]`; only `list --local` worked, because it
  is a dependency-free read of the compiled manifest.

  The wrapper now resolves those extras from the command being run, on the same
  terms as `[cluster]`: `[semantic-api]` on any `explore semantic` (an httpx and
  nothing heavier), and `[semantic]` as well only where a statement might be
  rendered locally, which is any mode but `list` without `--api`. Where the backend
  is ambient rather than flagged, both go in, because the wrapper runs before the
  engine and does not read the nested config block that decides it: a heavier
  install is the right way to be wrong there. A repo that runs neither
  `explore cluster` nor `explore semantic` still resolves neither scikit-learn nor
  MetricFlow.

  Nothing inside the engine could see this. Every other test imports the package
  from the source tree, where all the extras are present, so the wrapper's choice
  is invisible: `tests/test_skill_wrapper.py` now covers it, pins the three skills'
  wrappers as byte-identical, and holds the wrapper's list of value-taking flags to
  the real parser, since a flag added there and forgotten in the wrapper shifts the
  bare tokens and picks its extras from the wrong word.

- **`explore semantic list --local` under-reported a metric's groupable
  dimensions, contradicting the metric description it printed beside them**
  ([#356]). A metric's dimensions were computed as the dimensions of its owning
  semantic models, entity-qualified and single-hop, which is not the set a query
  can group by: a metric can also be grouped by the dimensions of every model its
  own models join to. On one layer measured against the hosted backend's
  join-resolved answer, one metric reported 6 dimensions where 11 were queryable
  and another reported 2 where 7 were, and the dimension both lists were missing
  was the one nearly every metric description in that project tells a caller to
  group by. So the catalog contradicted the prose it was carrying in the same
  payload, and an agent budgeting one discovery call reads the list, not the
  caveat.

  The local read now asks MetricFlow to resolve the join graph, which is the same
  answer the API gives for the same layer, including paths through two joins that
  the single-hop qualification scheme cannot express at all. On the layer above,
  `--local` and `--api` now return the same 65 dimensions and the same per-metric
  dimension lists, where before they differed by 44%.

  **`explore semantic list --local` remains a dependency-free read of a compiled
  artifact.** Resolving the join graph needs the `[semantic]` extra, and an install
  that picked no extras still lists the layer: it reports the dimensions the
  project declares, says `declarations` in `dimension_scope`, and carries a note
  naming the extra. A compiled manifest that extra's resolver refuses degrades the
  same way rather than failing a read dex performed without trouble. What is gone
  is the short list that read as complete.

  Every path the resolution adds also resolves to the physical column behind it,
  so the PII request-gate adjudicates a joined dimension from that column's
  evidence instead of falling back to its name. On the layer above that is 20
  tokens the gate previously knew nothing about.

- **The PII gate parsed filter clauses with MetricFlow-specific regexes in shared
  code, so a non-dbt backend would inherit a gate that screened nothing on half
  its input** ([#357]). A metric query touches dimensions two ways: the group-by
  tokens, and the dimensions its `--where` clauses name. The extraction for the
  second lived in the neutral package beside the screening policy and matched two
  Jinja call forms, which is correct for dbt and a fail-open for any layer whose
  filters are shaped differently: the regexes match nothing, `refs` holds the
  group-by tokens alone, and every dimension in the filter goes unscreened.

  The failure would have been invisible. The query succeeds, nothing is blocked,
  and the notes disclose nothing, because the gate's disclosures can only report on
  refs the extraction found. Together with [#347] that was the second structural
  fail-open in the same gate, both of the same shape: the authoritative screening
  quietly does not run.

  Reading a filter clause is now the backend's own job, since the dialect belongs
  to the answering layer, and the neutral layer keeps the screening policy
  unchanged. A backend that cannot read its own filter dialect refuses filtered
  queries rather than passing them with half their references unexamined. Both
  shipped backends read MetricFlow's dialect, so nothing changes for them today;
  this is the contract a third one inherits. The safety spine pins it.

- **An entity's `type` was whichever declaration the iteration reached first, and
  both backends reported it wrong** ([#350]). `type` is a property of the
  (entity, semantic model) declaration, not of the entity: one entity is `primary`
  in the model that keys it and `foreign` in every model that joins to it. The
  catalog folded every copy into one record and kept the first non-null value, so
  the reported type was iteration order.

  Measured on one layer: the two backends disagreed with each other on two of three
  entities checked, and both reported the layer's most-joined entity as `foreign`
  when it is primary in the model that keys it. An agent reading that catalog to
  work out the join graph was reading noise.

  An entity now carries `roles`, one entry per declaration, each with that model's
  own `type`, its `expr` (the physical join key, which differs per model for the
  same entity) and its `role` and `description`. The same merge had been discarding
  those descriptions, which is where a project documents each model's own join,
  including how much of a model is lost to a nullable key: for an entity declared
  in seven models it kept one description and dropped six, with nothing saying so.

  The top-level `type` is kept, because consumers render it, and is now **derived**:
  primary wherever any declaration is primary, and documented as derived. A
  consumer reading it gets a correct summary instead of an order-dependent value,
  and both backends now agree on the same layer.


- **`explore semantic query --api` now holds the semantic layer's own PII
  metadata for every dimension a query touches, not just for the ones all of its
  metrics share** ([#347]). The authoritative half of the hosted PII
  request-gate was built from a single call to the API's `dimensions(metrics:)`
  field, listing every metric in the query. That field returns the dimensions
  common to **all** the metrics listed, not their union, so the authoritative
  map shrank as the query grew: a query over two metrics from two different
  semantic models held metadata for a small handful of dimensions and screened
  all the rest on their names alone. A dimension the dbt project had marked
  `meta: {pii: true}` whose name carried no PII signal was not blocked. It was
  grouped, or filtered on, and projected.

  The result disclosed the degradation in a note afterwards, so this was a
  fail-open on the authoritative source with disclosure rather than a silent
  leak. It was still not "PII is flagged, never surfaced", which is a hard
  constraint the safety spine asserts, and a note is the part of a payload a
  caller is least likely to act on.

  The gate now asks about one metric at a time and unions the answers, with PII
  winning wherever two metrics carry contradictory metadata for the same
  dimension. That costs no extra round trip: the requests are independent, so
  they go out as one document carrying one aliased field per metric. A group-by
  token that carries a time grain (`user__created_at__month`) is looked up under
  its dimension name as well, since no dimension name carries a grain and a
  suffix was otherwise enough on its own to drop a flagged dimension back to the
  name heuristic.

  **Some queries that succeeded before will now be refused.** That is the point
  of the fix: those queries were reaching dimensions the project had marked as
  PII, and the refusal names the dimension and suggests a non-PII one.

### Added

- **`explore semantic list` is capped, searchable, and accounts for what it left
  out** ([#362]). It was the one explore command that budgeted nothing: every
  metric, dimension, entity, semantic model and measure serialized with no cap, no
  way to narrow it beyond naming metrics, and nothing in the payload saying
  anything had been left out. `explore map` caps objects, columns, edges and
  findings and counts every elision; `explore inventory --rank` is open as the same
  bug class. Five rounds of object-model work then widened every element in it.

  Three things ship together, because a cap without a way to ask a narrower
  question is just a smaller wrong answer.

  `--search <term>` (repeatable, comma-separated) takes a word rather than a name
  and matches it case-insensitively against every element's name and against the
  project's own label and description. A search resolves to metrics and narrows the
  catalog exactly as `--metric` does, so what comes back is a catalog whichever way
  it was asked; an element other than a metric is matched for the metrics that reach
  it, and a measure deliberately does not widen to its own semantic model, because
  "in the same model as" is not "made of". The union across terms, unlike
  `--for-dimension`, where the intersection is the whole question. A term that
  matches nothing is named in a note rather than refusing the command, which is
  where it differs from an unknown metric name: a substring matching nothing is an
  honest answer about the layer's words, so a search for three terms with one typo
  still answers for the other two. It is applied after the two name-based scopes,
  so `--metric x --search y` reads as "within x, the parts about y", and
  `searched_for` names the terms in the payload. dex does not pass it to the dbt
  Cloud API's own `search` argument, which sits on each root field separately: a
  hosted search would filter the metrics list and leave the dimensions nested under
  each metric unfiltered, which is a different answer from the local one for the
  same command, and the whole catalog arrives in one round trip either way.

  Caps, in the shape `explore map` uses: 50 semantic models, 60 metrics, 150
  dimension rows, 50 entities, 60 measures, and 40 groupable tokens per metric.
  That last one is the only cap on a repeating block and it is where the bytes are
  on a wide layer: on the layer measured, the per-metric dimension lists are 441
  tokens and 15 to 17% of the whole payload. **The defaults leave an ordinary layer
  uncut**, verified on both backends against a live layer of a dozen models and 27
  metrics, so a cap only bites one that was already unusable in a single payload; a
  consumer that silently loses catalog entries is a worse outcome than a large
  payload. `--full` lifts them.

  `elided` counts every cut per element kind and is **always present, zeros
  included**. That is the point of it: a zeroed `elided` with no cap notes is the
  positive statement "this is the whole layer", which a caller cannot get from a
  missing key. Each non-empty cut also gets a note naming the cap, the count, the
  consequence (a capped catalog can name a measure or a groupable token the payload
  no longer describes) and the flags that answer it. The one exception is
  `elided_dimension_count` on a metric, absent where nothing was cut, because that
  field repeats once per metric and the layer-wide total is what makes its absence
  readable.

  A library caller reading `list_definitions()` off a backend still gets the layer
  uncapped. The budget is applied at the command layer, so only the surface that has
  to fit in an agent's context pays it, and `SemanticCatalog.capped()` takes each cap
  as an argument for a host that wants to budget its own.

- **An executable conformance contract for semantic backends** ([#363]).
  `SemanticBackend` was a Protocol, and a Protocol asserts nothing. The two shipped
  backends disagreed about one identical layer: 45 dimension rows against 65, a
  metric reporting 6 groupable dimensions where 11 were queryable, an entity
  reported `primary` by one and `foreign` by the other. Some of that was genuine
  asymmetry that should have been declared and some was a bug, and nothing told them
  apart.

  `exmergo_dex_core.explore.semantic.conformance` is the third of dex's shipped
  contracts, after storage and project formats, in the same shape: a pytest module
  a backend author outside this distribution subclasses.
  `SemanticBackendContract` asserts what holds of any catalog;
  `SemanticCatalogContract` asserts content against `REFERENCE_LAYER`, a small
  neutral description of a layer that exercises every field the catalog can carry,
  including two models joined by a shared entity whose key is spelled differently on
  each side, three measure shapes, a filtered metric, a ratio, and a PII-shaped
  dimension. `reference_dbt_manifest()` renders it in dbt's compiled form;
  MetricFlow's own resolver accepts it and resolves exactly the groupable token sets
  the description declares. Pinning the layer as committed data rather than a hosted
  deployment is what keeps the suite from re-documenting itself whenever someone
  edits the project behind it.

  **The assertion worth the most is the one about silence.** For every field the
  reference layer declares, a backend either answers it on some element or names it
  in `catalog_gaps`. Undeclared silence fails, because an absent field and a
  declared gap are indistinguishable to a consumer: "the hosted API has no entity
  labels" reads as "this project labelled no entities" and the reader stops looking.
  The rest covers the four provenance axes, a repeatable read, `dimension_scope` as
  a promise rather than a label, referential integrity across the five lists, an
  entity's derived `type`, a ratio's two sides, `time_axis` naming a measure the
  metric reads, a payload that never carries the PII gate's own column lookup, caps
  that count what they cut and leave the catalog they were given alone,
  `filter_refs` answering or declining without raising, and a values request for a
  PII-flagged dimension refused.

  dex binds its own backends three times: `--local` with MetricFlow resolving the
  join graph, `--local` with no resolver, and `--api` against a transport
  reproducing the dbt Cloud API's real asymmetries, plus a direct comparison of the
  two on the same layer. Writing it found one real gap in the reference layer
  itself, where every measure happened to compile to a non-column expression and so
  made a hosted backend look like it could never name a measure's column.

  Install `[semantic-conformance]`, which is pytest and nothing else: the contract
  reaches neither the dialect engine nor a warehouse client and needs neither
  semantic extra, and a packaging test holds that floor.

- **The semantic layer and the physical catalog are one warehouse again**
  ([#360]). `explore` held two unconnected views of it. `inventory`, `profile`,
  `map`, `diagram` and `query` knew relations, columns, grain, PII flags and
  inferred joins; `explore semantic` knew semantic models, metrics, dimensions,
  entities and measures. Nothing joined the two, so "which relation backs this
  metric", "profile the table under this number" and "which of my relations does
  the semantic layer actually expose" were all unanswerable, while the engine
  computed the link in three separate places and exposed it in none.

  A semantic model now carries `relation`, the physical relation it sits on, and
  every dimension, entity declaration and measure carries `column`. **The relation
  is carried once, on the model; the element carries only its column**, and joins
  to the model through the `semantic_model` field it already had. A layer holds
  many more elements than models and a fully qualified relation is long, so the
  alternative would have made the link dominate a payload whose budget is still
  open work. Which relation backs a metric is therefore two hops: the metric names
  its `semantic_models`, and each of those names its `relation`. A metric spanning
  several models has several, which is a fact worth seeing rather than a value to
  pick one from.

  **A computed expression carries no column.** A measure defined as
  `if(is_complete, elapsed, null)` has no single column, so
  `column` is absent rather than guessed. That is not tidiness: the PII
  request-gate resolves a dimension to a column and reads that column's profiled
  evidence, so a column guessed out of an expression makes the gate screen the
  wrong column and report the verdict as evidence-backed. The same absence holds
  for a dimension row no single declaration explains, which is a path reached
  through more than one declaring model, and for `metric_time`, which is one token
  over as many columns as the layer has time dimensions.

  Measured on the layer this was built against: 11 of 11 semantic models resolve
  to a relation, 63 of 65 dimension rows and 26 of 26 entity declarations carry a
  column, and the two dimensions that do not are `metric_time` and one defined as
  a boolean expression. The whole link costs **3.3 KB on a 70 KB catalog** (1.05x),
  because a relation is written once per model rather than once per element.

  **The hosted backend declares the gap rather than guessing at it.** dbt Cloud's
  `SemanticModel` GraphQL type carries only a name, so `relation` joins the other
  fields in `unavailable` and the payload says so as data, not only in a note. Its
  `Dimension`, `Entity` and `Measure` types do carry `expr`, so a hosted catalog
  names the column behind every element and simply cannot say which table that
  column is in. One asymmetry is worth knowing about: for a measure the hosted API
  returns the expression dbt *compiled*, so a plain `count` measure comes back as
  a `CASE WHEN ... IS NOT NULL` and carries no column, where `--local` reads what
  the author wrote and carries one. Both are correct about what they read.

  In the other direction, `explore map --use-project` marks each object with
  `semantic_models`, the models that sit on it. Empty is an answer: a relation
  nothing in the layer reads is a different object from one several metrics are
  built on, and row counts and PII flags cannot tell them apart. Every object in
  view is rewritten whenever the layer was read, so a model dropped from the layer
  clears rather than leaving a stale claim.

- **`explore map` and `explore relationships` draw the joins the semantic layer
  declares** ([#361]). `explore diagram` was inferring joins by scanning while an
  authoritative, free join graph sat in a manifest dex already parsed. Every entity
  two semantic models share is a join the layer performs, with the physical key
  named per model, and the keys routinely differ between the two sides for the same
  entity, which is exactly the join a name-matching rule can never find. Measured
  live against one layer of 11 semantic models: 15 declared joins across 4
  entities, of which **12 were not reached by name-based inference at all**, and 13
  were also declared by a `relationships` test and therefore counted once. So the
  channel is nearly free on a well-tested project and is worth most where the tests
  are thinner than the semantic layer.

  Those joins now arrive at the **declared** tier beside the project's
  `relationships` tests, through the same endpoint resolution and the same
  never-guess rule: an endpoint matching nothing or matching several objects is
  reported in `notes` instead of drawn. `declared_by` on the edge names the
  entity, which is the part a reader can look up with `explore semantic list` and
  the only part the edge does not already carry; a `relationships` test leaves it
  unset, because it declares exactly the two columns the edge already names. An
  edge both channels declare is counted once. `explore relationships` reports
  `semantic_join_count`, and the notes call out how many of those name-based
  inference did not find, which is the set that matters.

  `explore diagram` draws them solid, with the entity in the edge label. **The
  cardinality rules are unchanged**: an entity marked primary is the layer's
  claim, and the diagram may still say "exactly one" only where the cache proved
  the parent key unique. That is what let these in at the declared tier without
  loosening anything.

  Both directions are gated on `--use-project`, because exploration starts bare
  and a warehouse observation must not depend on which repo dex runs from, and
  both cost the warehouse nothing: the whole link is a read of the compiled
  semantic manifest. A safety-spine case pins that, by asserting the map issues
  the same number of statements with the flag as without it.

- **`explore semantic values <dimension>` returns a dimension's value domain**
  ([#358]). Naming a value is the precondition for writing a filter, and dex could
  not name one. `list` returns names, types and prose; `explore profile` cannot see
  a semantic dimension at all; and on a hosted layer there was no SQL path of any
  kind, because dbt Cloud is not a connector. On the layer this was measured
  against, several metric descriptions instruct the reader to filter one dimension
  to one of a handful of values, and no dex command could say which.

  It takes exactly one dimension, accepts a grain suffix
  (`user__created_at__month`) split against the grains the layer reports, and
  returns the distinct values capped and columnar like `explore query`. The token
  is resolved against the layer's own catalog first, so a misspelling is refused by
  name and the refusal says the token is entity-qualified, which is the likelier
  mistake.

  **`scoped_to` says how the values were reached, and that changes what they
  mean.** A dimension of one semantic model is answerable on its own and
  `scoped_to` is empty: these are the values of the column behind it. A dimension
  reached through a join is not answerable that way at all, because there is no
  measure to join from, and both layers refuse the request. The only shape that
  exists is one scoped to a metric that reaches the dimension, and it answers a
  narrower question: the values present for that metric. So dex tries the cheap
  shape first, falls back once to the first metric that reaches it, and names that
  metric in `scoped_to` and in a note along with the `--metric` flag that overrides
  the choice. On the hosted backend the fallback is settled with a free
  `compileDimensionValuesSql` before any query is created, because dbt Cloud
  accepts the values mutation and reports a resolution failure asynchronously, at
  poll time; deciding afterwards would mean running a second query once the first
  had already been submitted.

  **PII is screened harder here than on a metric query.** A metric query returns
  aggregates that a dimension merely slices, so a flagged dimension can be dropped
  from the grouping and the query still answers something. Here the result *is* the
  values, so a flagged dimension refuses the command, and the refusal names the
  durable ways to clear a dimension reviewed as not PII. The evidence is unchanged
  on each backend: the `.dex/` cache's flag on the resolved physical column
  locally, the layer's own `config.meta` hosted, asked one metric at a time and
  unioned across every metric that reaches the dimension, with the name heuristic
  as the fail-closed floor and disclosed on the result when it was all that ran.

  dex reports the values that came back and never claims an exact cardinality,
  which would cost a second scan of the same table on every connector: a large
  domain arrives cut at `query.max_rows`, `truncated`, and saying so. Local renders
  through MetricFlow and takes the full cost handshake, so it needs the `[semantic]`
  extra unlike `list`; hosted is executed by dbt Cloud and carries the same
  cost-guard-unavailable warning every hosted result carries.

- **`explore semantic list --for-dimension <d>` answers the reverse question**
  ([#359]). The catalog says what a metric can be grouped by. A caller more often
  arrives with "I want to slice by pricing tier, what can I slice", and answering
  that meant reading every metric's dimension list and inverting it by hand, which
  is the whole catalog read to ask about one dimension. It is also the cheapest way
  to find the metrics that can go on one chart against one axis, since metrics that
  share a group-by are exactly those.

  The flag is repeatable and comma-separated, returns the metrics groupable by
  **all** the named tokens, and then narrows the catalog exactly as `--metric` does,
  so what comes back is a catalog rather than a list of names. The two compose, and
  a named metric that cannot be grouped that way is dropped with a note naming it
  rather than silently. `for_dimensions` names the scope in the payload.

  It is an **inversion of the `dimensions` list each metric already carries**, not a
  call to the layer, so it costs no extra round trip and no warehouse query on
  either backend. The dbt Cloud API has a field for this and dex does not use it:
  `metricsForDimensions` answers the empty list both for a name the layer does not
  have and for a real dimension no metric shares, so a typo would come back
  indistinguishable from a fact about the layer, and it does not accept a metric's
  own time token at all. Inverting the catalog closes both. Measured against that
  field on the live layer, the inversion reproduced it exactly on every case tried
  (24 metrics for one dimension, 14 for another, 14 for the pair, 11 for a joined
  one), and additionally answered 27 for `metric_time`, where the API answers none.

- **A metric now says what `metric_time` resolves to for it** ([#354]).
  `metric_time` is not a dimension of the layer: it resolves per metric to that
  metric's measures' own aggregation time dimension, so on a layer of a dozen
  semantic models one token stands for a dozen different physical columns. dex
  presented it as one global time dimension carrying nothing but a type.

  Every metric now carries `time_axis`, the time columns a time grouping on it
  actually aggregates by. Measured on one layer, that is 7 distinct columns across
  27 metrics. **More than one entry means the metric's measures disagree**, which
  happens whenever a ratio's two sides sit in different models: part of the number
  is then bucketed by one timestamp and the rest by another, invisibly, in a
  result that looks like any other. The disagreement is reported rather than
  resolved, because picking one column would be right about half the number, and
  the catalog carries a note naming the metrics it affects. On the hosted backend
  it costs one more field on a selection set dex already sends; locally it is read
  from the compiled manifest and needs no extra.

- **A grain is validated against the grains the layer reports, per metric, instead
  of against a five-value tuple** ([#355]). `--grain` was checked against
  `("day", "week", "month", "quarter", "year")`, which is narrower than the dbt
  Cloud API's own enum (that runs from a nanosecond to a year) and can never
  contain a granularity a project defined for itself. So dex refused grains the
  layer accepts, on its own authority, before the layer was ever asked.

  Metrics and dimensions now carry `queryable_granularities`, and a refusal names
  what that metric actually offers. An **empty list is an answer**: a categorical
  dimension has no grain, which is what stops an agent asking one for a month.
  Where the layer said nothing, the grain passes through and the layer refuses it,
  because refusing what the layer never spoke about is dex guessing on its behalf;
  a grain still has to be an identifier before it can reach a query. Hosted reads
  this from the same metadata request the PII gate already posts, so it costs no
  round trip; locally it is derived from the grain each time dimension declares.
  A metric that cannot be queried without a time axis at all now says so, under
  the vendor key as `requires_metric_time`.

- **`explore semantic list` returns the semantic layer's objects, not three lists
  of names** ([#349], [#351], [#352]). A semantic layer is a graph: semantic
  models each sit on one physical relation and own the entities they join on, the
  dimensions they can be sliced by and the measures their metrics are built from,
  and a metric is composed out of those measures and may span several models. Both
  the project YAML and the dbt Cloud API are organized that way. The catalog was
  organized around none of it, and had no semantic model in it at all, so on a
  layer of a dozen models it was one undifferentiated list of dimension names with
  nothing saying which part of the layer any of them came from.

  Three objects arrive and every element gains provenance. `semantic_models` is the
  layer's organizing unit, carrying the transformation-layer model it sits on and
  the default time dimension that decides what a time grouping means for every
  metric over its measures. `measures` is what a metric actually counts: the
  aggregation, the expression, and the resolved time dimension. Every dimension,
  entity and measure now names the semantic model it belongs to, and a metric names
  the models it draws on. **The lists stay flat**, with provenance as a field
  rather than elements nested inside their model, because a flat lookup is what
  the PII gate and every existing consumer already do and it is also the shape a
  non-dbt semantic layer can satisfy.

  A metric also carries what it is built from. `input_measures` resolves through
  any ratio or derived chain to the aggregations the number really reads, and
  `composition` carries a ratio's numerator and denominator, a derived metric's
  expression and inputs, and a simple metric's measure. A ratio metric used to
  arrive as a name and the word `ratio`, which is not enough to tell whether the
  ratio is additive, whether two ratios share a denominator, or whether the two
  sides come from different semantic models, and that last one is what decides
  whether a given group-by is valid on both. A metric's `filter` is carried too, so
  a metric that measures a subset says so instead of looking like one that does
  not.

  Composition stays portable and this vendor's own vocabulary stays separate. A
  ratio's two sides and a derived metric's inputs mean the same thing in any
  semantic-layer format, so they are in the shared shape; MetricFlow's cumulative
  `window`, its `grain_to_date` and a derived metric's per-input offset windows only
  mean something here, so they travel under one declared `vendor_params` key rather
  than being promoted into a core that a second format could not fill.

  Nothing here costs a warehouse query, and nothing costs an extra round trip: the
  hosted catalog is a wider selection set on the one request dex already issued,
  and the local one is a single read of the compiled artifact. There is a test
  pinning that, because the temptation in each of the follow-on changes is to reach
  for a scan.

- **`explore semantic list --metric <m>` narrows the catalog to the metrics a
  caller came for**. Discovery on a large layer is one payload and most of it is
  about something else, and widening every element made that worse. The scope keeps
  the named metrics and everything reachable from them: the measures they read, the
  semantic models those live in, the dimensions they can be grouped by, and the
  entities declared in any surviving model. Measured on a layer of 11 semantic
  models and 27 metrics, one metric's catalog is a tenth of the whole layer's.

  It costs no extra round trip and no warehouse query, the shape is unchanged, and
  the payload names the scope in `scoped_to` so a subset is never mistaken for the
  layer. An entity keeps **all** of its declarations even where the scope dropped
  the model they name, because pruning them would turn a primary entity into a
  foreign one, which is a false statement about the layer rather than a smaller
  one. A metric name the layer does not have is refused by name rather than
  answered with a plausible empty catalog.

- **Two legitimate differences between the backends are declared in the payload
  rather than left to be inferred** ([#349]). `dimension_scope` says what one
  dimension row is: `--local` returns one row per declaration, single-hop
  qualified, while `--api` returns one row per token a query may group by,
  join-resolved, so a dimension reached through a join appears once per path that
  reaches it. On one identical layer that is a 44% difference in the dimension
  count, and until now nothing in the payload explained it. `definition` and
  `semantic_model` on each row are what let a caller see that several paths reach
  one declaration.

  `unavailable` names the fields a backend structurally cannot supply, per element
  kind. The dbt Cloud API's `SemanticModel` type carries only a name, its `Entity`
  type has no label at all, and its `Measure` type carries no words, so a hosted
  catalog says which fields those are. A note was the only carrier for this before,
  and a note is the part of a payload a caller with a context window truncates
  first: an absence a consumer has to branch on has to be machine-readable.

- **`semantic.vendor` and `semantic.deployment` separate which semantic-layer
  format answers from which of its endpoints is read** ([#348]). One
  `semantic.backend` enum carried three things at once: the vendor, the
  deployment, and who executes the query, which is what decides whether dex's
  cost guard can apply at all. That works only while there is exactly one
  vendor, and it makes the guard-relevant property unreadable from the value
  without a lookup table.

  Who executes is now derived and never configured. Each backend declares it,
  and every result and catalog reports it as `execution`: `dex` means dex
  rendered the statement and ran it through its own connector, so the full cost
  handshake applied; `vendor` means the semantic layer owns the warehouse
  connection and dex never held a statement it could price or cap. The whole
  no-cost-guard posture now follows from that one declaration rather than being
  restated by each backend, so a future backend inherits it instead of a
  reviewer having to notice it was forgotten. `backend`, `vendor` and
  `deployment` are reported alongside it.

  `--local` and `--api` are unchanged and are the **execution** axis: dex
  renders and runs, versus the vendor runs. There is deliberately no per-vendor
  flag. The format is chosen once and is then ambient, exactly like
  `connector:`, and a per-command vendor flag would present two different layers
  as one command's two modes.

## [1.8.0] - 2026-08-25

### Added

- **An opt-in SQLite cache backend** ([#139]). `FilesystemStore` writes loose
  JSON under `.dex/`, which is right for the CLI (persistence is git, a reviewer
  reads the state in a pull request) and wrong for a host that wants durable
  local state without a directory of files to gitignore and clean up. Select
  `cache.backend: sqlite` (or `--cache-backend sqlite` for one run) and
  everything lands in a single `.dex/dex.db` file instead; `filesystem` stays
  the default.

  It implements the full storage `Protocol` from [#137]: the cache, the
  snapshot, the drift report, the transform plans, and both ledgers, backed by
  real tables rather than a directory of loose files, and it passes the same
  conformance suite the two shipped backends already run against. The spend
  ledger's `spend_since`, the query the cumulative session budget reads on every
  billed command, answers from an indexed lookup on `at` and `connector` rather
  than reading and parsing every line ever appended, which is the gap the
  filesystem backend's JSONL scan does not close as a ledger grows. The
  cross-process spend lock is a `BEGIN IMMEDIATE` transaction on the database
  file itself, so the cumulative ceiling still binds across two CLI processes
  sharing a repo, the same guarantee the filesystem backend's advisory file lock
  provides.

  `.dex/dex.db` is a binary file, not a JSON document a reviewer can diff, so it
  belongs in `.gitignore` the way any local database file does.

- **`transform rename` and `transform remove` generate the whole propagation
  plan** ([#221]). `transform references` could tell you where a name was used
  and then left you to retype the change file by file. These two make the change:
  given a rename or a removal, every edit it needs arrives as one plan, reviewed
  and applied as a unit.

  Kinds are `column`, `var`, `model`, `seed`, `snapshot`, `macro` and `source`,
  and every reference *form* is covered rather than only the ones that break a
  build. The delete guard only ever needed `ref_call` and its two YAML
  equivalents, because those are what stop a project compiling. A rename needs
  the rest as well: a column named only in a `schema.yml` test, a seed header, a
  semantic `expr`, a var declared under a scoped `+vars:`. Each of those is a file
  that has to change and none of them would have failed a build.

  **SQL is rewritten by splicing, never by regenerating.** `sqlglot`'s parse tree
  carries a byte range on every identifier and says what each one is, so dex
  replaces exactly the identifiers that named the column and leaves every other
  byte where it was. Comments survive, so does the author's formatting, and so
  does each dialect's own spelling. The alternative reads better in a design
  document and is wrong in practice: parsing five models and printing them back
  out produces five whole-file diffs in which the actual change is invisible,
  which defeats the point of proposing rather than imposing. `schema.yml` is
  spliced the same way, through `yaml.compose` marks, so a column's `description`
  keeps its comments and its quoting.

  Every rewrite is checked afterwards by re-reading the result and comparing its
  output columns against what was intended, because a splice at a wrong offset
  produces SQL that still parses. Nothing else would catch that.

  **It refuses rather than partially applying.** That is the whole point, and it
  is the one rule the command surface rests on: `references` may say "here is what
  I found and here is why I might be missing something", because a person reads
  that and compensates; a generated plan cannot, because it will be applied. So
  every reason the index gives for doubting itself is a refusal here, and each one
  names what to fix. A reference dex could not resolve statically. A name an
  installed package also defines, since renaming this project's copy stops it
  shadowing the package's, which would then resolve under the old name, and dex
  does not edit installed packages. A column handed to a macro as a literal
  string, because dex cannot tell a column argument from a display label and
  rewriting a label changes what the project reports without changing what it
  computes. A SELECT list dex cannot read. There is no override flag: a
  completeness guarantee you can switch off is a suggestion.

  A bare `select *` is deliberately not one of those. It provably carries a
  renamed column through under its new name, so it needs no edit at all, and the
  plan says so rather than staying silent about a model it skipped.

  **A column must be named `model.column`.** `transform references` answers a bare
  name across the whole project on purpose, and that asymmetry is the point: a
  report can afford to be imprecise because a human reads it, and a rewrite
  cannot, because renaming a bare `id` project-wide would rewrite every unrelated
  `id` there is and the result would compile. The refusal lists the models that
  define a column of that name, so qualifying it is one step rather than a search.

  **A removal removes the definition and verifies the reads are gone.** dex will
  not rewrite a read, and that is a boundary rather than a gap:
  `{% if var('using_department') %}` can be dropped or unguarded, and
  `{{ var('x') }}` standing in an expression has no value dex may invent. Only the
  caller knows. So the removal refuses while any read survives, naming each with a
  file and a line, and `--edits-file` carries the caller's own read edits into the
  same plan, where they are validated and stored together. The change stays atomic
  without dex guessing at semantics.

  This is deliberately stricter than the delete guard, which *warns* on the same
  unresolved reference, and the two policies now differ visibly rather than by
  accident. A dangling dynamic ref left by a delete cannot be fixed by any edit
  the caller could make, so refusing would block a legitimate delete forever. The
  same reference in a rename's path is fixable by hand, so refusing is a solvable
  problem.

  Generated edits go through the same `transform plan` path a hand-authored one
  does, so they get containment, structural validation, the profiles secret guard,
  the dangling-reference guard and dbt's own parser. A generated edit is not more
  trustworthy than an authored one; it is only faster to produce. Row attribution
  is off by default, since a rename changes what a column is called and not which
  rows a model returns, and measuring it would put a warehouse scan and a cost
  handshake in front of a change that is free and repo-only.

- **`transform place` proposes where a shared derived column belongs** ([#222]).
  When a derived column has to appear in several models, where it is *defined* is
  a graph question with a right answer: the lowest point in the lineage that all
  of the targets descend from and that has the inputs the derivation needs.
  Defining it in each target instead duplicates the logic, and the copies drift
  the first time one of them is corrected.

  `transform place <column> --targets a,b --expr "<sql>"` walks `ref()` upward
  from every target, intersects, takes the lowest common ancestor that already
  projects every input, defines the column there, and threads it down every chain
  as one plan. `schema.yml` gets an entry at the ancestor, where the column is
  defined, and at each target, where it is consumed, and none at the hops in
  between, which only carry it.

  The inputs are parsed out of `--expr` rather than passed separately. Two sources
  for the same fact is one too many: an input list that disagreed with the
  expression using it would produce a confidently wrong ancestor, and there would
  be no way for dex to notice.

  **The reasoning is the product.** `data.reasoning` names which ancestor, why it
  is the lowest, which targets descend from it, and what the pass-through chain
  is, because "propose, do not impose" only means something if the proposal is
  legible enough to argue with. `--explain` returns exactly that and stores no
  plan, so asking the question is cheap.

  **Eligibility is deliberately narrow.** An ancestor qualifies only if it already
  projects every input. dex will not hunt further upstream to pull an input down,
  because one placement request would then become an unbounded rewrite of the
  graph above it. Where the lowest common ancestor is ineligible it is reported by
  name with what it is missing, which is the fact a caller needs in order to
  disagree, and often the named fix is what they actually wanted.

  Where there is no common ancestor, where the lowest is ineligible, or where two
  incomparable candidates tie, `data.strategy` is `per_target`: the column is
  defined separately in each target and the reason is stated. That is the worse
  outcome, and saying so beats doing it quietly.

  Threading into a model that groups its rows is refused, naming both ways to
  resolve it. A bare column added to a `GROUP BY` model is neither grouped nor
  aggregated, and whether it should join the grain or be wrapped in an aggregate
  is a question about what the model means. Caught at plan time rather than at
  `dbt run`.

  Placement is asked of the project format through `PlacingProject.edit_path`, the
  way `maintain reconcile` asks it. The `ref()` graph and the SQL stay explicitly
  dbt's, which is what they are: a per-format graph protocol with exactly one
  implementation would be a seam with nothing on the other side of it.

- **`transform references` reports every use of a name** ([#213]). A read-only,
  repo-only report: given a name, every file that references it, with the line
  and the form of the reference, across model SQL, `schema.yml`,
  `dbt_project.yml`, macros, semantic YAML, seed headers and installed packages.
  Free on every connector, and it needs no connector extra at all: it is routed
  ahead of the dialect gate the rest of the authoring surface passes through,
  because a command that only reads files off disk should not require the SQL
  engine to be installed.

  There was no way to ask "where is this used", and a text search is not a
  substitute, because dbt's indirection is jinja. A var read inside a macro body,
  a column named only in a `schema.yml` test, a `ref()` composed from a variable:
  a grep finds none of them, and missing one is the normal outcome. The failure
  is quiet, because most of the project gets updated, one file does not, and the
  result still compiles.

  `--kind` narrows to `model`, `source`, `seed`, `snapshot`, `macro`, `var`,
  `column`, `metric`, `entity`, `dimension` or `measure`. Omitting it reports
  every kind the name is used as, which is the common case: a caller asking where
  `department_name` is used knows the name and not whether the project calls it a
  column, a var, or both. The positional is variadic, so one call covers a whole
  rename.

  **The report says whether it believes itself.** `completeness` is `complete`
  only once every reason to doubt it has been ruled out, and `limits` names each
  remaining one: a reference dex could not resolve statically, packages declared
  but not installed, `sqlglot` absent on a column query, a file that would not
  parse. A completeness claim that is not complete is worse than no claim, since
  it is the one a caller acts on without checking.

  An argument dex did not read is reported as `indeterminate` with its file and
  line and no name attached, never dropped and never guessed at. `{{ ref(var('x'))
  }}` names a model only dbt can know; a dimension whose `expr` is a computed
  expression names a column dex will not invent. That second case is not new
  policy, it is the rule `physical_column` has always followed, now given a name
  and surfaced rather than left implicit.

  Column names are matched at the grain the question allows. A bare name is
  matched project-wide and labelled `name_matched`; a qualified `model.column` is
  resolved through the `ref()` graph, and occurrences outside that lineage are
  still listed, labelled `same_name_elsewhere`. Neither is silently narrowed. A
  dotted name reads as a source before a qualified column, since `raw.orders` is
  the more common question.

  A model a package also ships is reported on both sides, the project's marked as
  shadowing and the package's as shadowed, because reporting only the winner
  hides that the package still ships the loser. A seed contributes its header row
  and never a data row, asserted in the safety spine rather than left to the
  scanner's good manners, and no occurrence ever carries source text: the command
  answers "where", so a line number is the whole payload it owes.

  The verdict is emitted before the occurrences. A long answer is the ordinary
  case here, so it will be read from the top and sometimes truncated from the
  bottom, and putting `completeness` last would make the honesty the first thing
  lost. Capped at 200 occurrences across 50 files with every elision counted in
  `notes`; `--full` lifts both.

- **`maintain grain` re-verifies the grains your project declares** ([#337]). The
  axis checked what explore had *measured* and nothing else, which left a blind
  spot on exactly the tables where grain matters most. Explore lets a
  measurement-proven single column win the reported grain over a declared
  composite, and its candidate keys stay measurement-only because an unmeasured
  declared key is a claim rather than a baseline. Both are the right calls for a
  cache, and together they meant a fact table declaring a four-column grain never
  had that grain checked, while a member column that happened to be unique in the
  early data was checked every run.

  A model-level `unique_combination_of_columns` now enters the plan alongside the
  measured combinations, resolved to a warehouse object the same way explore
  resolves a declaration for a diagram. It reports under its own code,
  `declared_grain_not_unique`, because a failure there is not drift:
  `key_lost_uniqueness` has a measured before and after, so something changed,
  while a declared combination has neither and the honest reading is that the
  project asserts a grain the data never had. Reconcile treats them differently
  for the same reason, and proposes no edit for either, since widening or
  narrowing a declared grain is choosing one.

  **Declared grains are surveyed against the current warehouse, not against the
  baseline**, which is the one way they differ structurally from every other check
  on this axis. A measured check needs a before to compare with, so it can only
  speak about an object the baseline captured. A declaration needs nothing of the
  kind: the project's claim is the standard, and the question is whether today's
  data meets it. So a model built since the last snapshot has its declared grain
  checked, which is exactly when a freshly declared grain is most likely to be
  wrong. For the same reason, a declared grain that does not hold is not absorbed
  by re-running `maintain snapshot`: pinning current state as known-good settles
  drift, and this was never drift.

  **This costs more on a metered connector, and the cost is surfaced before it is
  spent.** The declared combinations are surveyed and priced from the same plan
  the run executes, so the dry-run figure in the handshake covers them and an
  operator can decline. That parity was promised by construction and asserted by
  nothing, and is now pinned by a spine test that fails if a scan ever reaches
  execution without appearing in the estimate. Three ways a declaration can go
  unverified are each reported as a note rather than dropped, because an
  unverified grain and a holding one look identical from the envelope: one that
  resolves to no warehouse object or to several, one naming columns the table does
  not have, and a connector with no combination probe at all.

### Changed

- **The delete guard reads the reference index rather than the file text**
  ([#213]). Three behaviour changes, each a case the text scan answered wrongly.

  A seed's data rows and a YAML string no longer count as source, so a CSV row
  containing the characters `ref('x')` stops blocking a delete it never affected.

  The two-argument `ref('package', 'model')` form is now read as the model it
  names. The regex captured the first argument, so a dangling reference written
  that way registered as a reference to a model named after the package and the
  plan passed. **This is a new refusal**: a plan that deletes a model still
  referenced in that form was accepted before and is refused now, which is the
  correct answer arriving late rather than a change of policy.

  A reference dex cannot resolve statically now warns rather than being invisible.
  It may or may not name the deleted node and dex cannot tell, so refusing on it
  would be unsatisfiable: no edit the caller could make would settle it. The
  warning names the file and line so a human can decide.

  A `schema.yml` entry that merely documents a deleted model stays the soft
  warning it has always been. Only the forms that actually stop the project
  compiling refuse: `ref()`, a semantic model's `model:`, and a relationship
  test's `to:`.

- **One jinja reader behind the row-attribution renderer and the reference
  index** ([#213]). Call extraction moved into `dbt_project.jinja_regions`, and
  `render_model_sql` consumes it while keeping its own policy of refusing what it
  cannot resolve. One behaviour, two policies on top. A latent bug went with it:
  `{{ ref(var('x')) }}` used to resolve to whatever string the inner `var()` call
  happened to name, silently attributing a row delta to the wrong relation. It is
  now unattributable, which is what it always was.

- **`transform` authors singular tests and analyses** ([#212]). A `test_sql` edit
  kind confined to `test-paths` and an `analysis_sql` kind confined to
  `analysis-paths`, both read from `dbt_project.yml` with dbt's own defaults.
  A singular test, an arbitrary SELECT that must return no rows, is where most
  project-specific assertions actually live, and it was the one class of test
  that could not be authored: generic tests were already reachable because they
  are declared in `schema.yml`, but a singular test is a file, and the file was
  refused as "outside the project's model paths". Analyses were in the same
  position.

  `test_sql` covers both shapes that share dbt's test paths, because only the
  file's content says which one was written. A file holding
  `{% test %}` / `{% endtest %}` blocks is a generic test definition and gets the
  structural check a macro gets: balanced definitions, nothing loose between
  them but jinja comments. Anything else is a singular test and gets a model's
  check: a single read-only SELECT once its jinja is stripped. Reading the close
  delimiter as well as the open one means an unclosed block is refused as the
  broken definition it is, rather than as a query that fails to parse.

  A singular test that names no `ref()` or `source()` warns rather than refuses:
  it runs against nothing and passes unconditionally, which is worse than having
  no test, but an assertion over literals is unusual rather than wrong. The
  warning is suppressed when the file is entirely jinja, since a query assembled
  inside a macro is content dex has just said it could not read, and guessing at
  it would be a claim beyond the evidence.

  An analysis is held to the same read-only SELECT as a model even though dbt
  compiles it and never runs it. That is deliberate: read-only against data is a
  guarantee dex makes about what it writes, not a restatement of what dbt
  happens to execute, and compiled SQL sitting in `target/` is one copy-paste
  from a warehouse. A spine assertion now pins that every SQL-carrying kind
  passes through the guard, so a future kind cannot arrive without it.

  Neither kind builds a relation and nothing can `ref()` either, so neither is a
  node: they do not enter the drift baseline, and deleting one is not guarded
  against dangling references because there are none to dangle. dbt does call a
  singular test a node, which is exactly why this is said out loud rather than
  left to the reader. `dbt build` runs a singular test natively and prices it
  like any other test; an analysis is compiled by `dbt compile`, never built, and
  contributes nothing to the cost handshake.

  Three different things in this project are called a test, and they are not
  interchangeable: generic tests declared inside a `schema.yml`, unit tests
  scaffolded by `transform test --scaffold` into a `unit_tests:` block, and the
  files under `test-paths` this kind authors. The docs now name all three.

- **`transform` authors dbt snapshots** ([#210]). A `snapshot_sql` edit kind, and
  `snapshot-paths` read from `dbt_project.yml` with dbt's own default. Before
  this, `transform plan` refused a snapshot file as "outside the project's model
  paths", which was self-contradicting from the caller's side: a snapshot **is**
  the dbt project surface, and slowly-changing-dimension capture is one of the
  more common things an analytics engineer is asked to add. The only way to add
  one was to leave the plan-then-apply path and write the file by hand, which
  dropped the reviewable diff, the hash pinning and the conflict detection for
  exactly the kind of change that most deserves them.

  Validation is layered the way the macro kind's is. Structurally: exactly one
  `{% snapshot %}` / `{% endsnapshot %}` block with nothing loose outside it, a
  `config()` inside it naming a `unique_key` and a `strategy` of `timestamp` or
  `check` along with the field that strategy cannot work without (`updated_at`
  or `check_cols`), and a body that is a single read-only SELECT once its jinja
  is stripped, the same guard a model gets. Each refusal names the fix rather
  than the rule. Behind that, dbt's own parser runs at plan time and is the
  authoritative gate, degrading to a warning where dbt is not installed.

  `dbt build` runs snapshots natively, so nothing new has to be run after an
  apply, and a snapshot writes a table, so it is priced in the cost handshake
  like a model.

- **`transform` authors dbt seeds** ([#211]). A `seed_csv` edit kind confined to
  `seed-paths`, so moving a small reference mapping out of hard-coded SQL is a
  reviewable diff like every other change instead of a hand-written file outside
  the guardrail.

  A seed is validated as CSV: it parses, the header is present and every column
  is named, no two columns collide case-insensitively (warehouses fold
  identifier case), and every row carries one field per column, with the refusal
  naming the row and the column at fault. Two caps bound it, 5,000 data rows and
  1 MiB, because a multi-megabyte CSV in a plan diff is unreadable in review,
  which is the one thing a reviewable diff is for; over either, the refusal names
  the cap and points at loading the data into the warehouse and `source()`-ing it.

  **A seed is the first edit kind that puts values, not logic, into a diff**, and
  a diff goes into git and stays there. So a seed's header is read two ways:
  through the same name-and-type PII detector `explore` profiles warehouse
  columns with, and against the flags already in the `.dex/` cache, where a
  column a human has reviewed and cleared has already stopped being flagged. A
  hit at or above the block threshold refuses, and the refusal names the exact
  `pii_overrides` entry that would clear the column, carrying its name and
  category and never a value. The refusal fires inside validation, which runs
  before any diff is built, so a refused seed's values never enter a diff, agent
  context, or git; a safety-spine assertion pins the ordering rather than only
  the outcome.

  Two limits are stated rather than papered over. Detection reads names and
  types and never values, everywhere in dex, so a seed column named `code` full
  of email addresses passes this gate. And the detector's generic `*_name` match
  is one it explicitly calls provisional (on a warehouse column `explore` refines
  it against value shape, up or down); dex never reads a seed's values, so that
  refinement cannot run and the match warns instead of blocking. Every explicit
  pattern (email, phone, address, government id, and the rest) still blocks, as
  does a `*_name` column the cache has already flagged for real.

  `dbt build` runs seeds natively, so applying and building is all it takes. A
  seed loads a local CSV and scans nothing, so it stays deliberately unpriced.

### Changed

- **`explore map` returns the map, not a receipt for it** ([#202]). The command
  wrote the `.dex/` cache and printed fourteen integers and five identifiers. To
  learn what the joins were, what the PII flags were, or what the data-quality
  findings said, a caller ran `explore profile` and `explore relationships`
  afterwards: three round trips, and more total context than one budgeted answer
  costs. "Sense-making, not enumeration" is a rule against dumping a schema, not
  a rule against answering the question, and read literally it had inverted.

  `data.objects` now carries each top-ranked object's row count, detected grain,
  candidate key, notable columns and data-quality findings, and `data.edges`
  carries the join edges in exactly the shape `explore relationships` already
  returns them, so a caller learns one shape rather than two. Every column
  carries the `role` that earned it a place (`grain`, `key`, `join`, or a PII
  flag), which is the same predicate `explore diagram` draws from: both commands
  now read one selection, so the picture and the payload can never disagree about
  what matters. Every existing count field keeps its name and its meaning.

  It is budgeted the way the diagram is: 25 objects by rank, 12 columns per
  object, 40 edges, 5 findings per object. Every cap binds in every mode, each
  elision is reported both as a count and as a note naming the cap and the way to
  read the rest, and `notes` is now always present, so an empty list is the
  positive statement "nothing was elided". The new `--detail` widens what is
  eligible (every column, and objects inventoried but never profiled) and lifts
  no cap. It is deliberately not `--full`, which on this command decides how much
  gets *scanned* and therefore what the run costs; `--detail` decides only how
  much of what was found comes back, and spends nothing.

  **No column value crosses this envelope.** The cache holds `min_value`,
  `max_value` and a value domain for the columns that earned them, and this
  command does not read them: `explore profile` is where a caller asks for a
  value domain, deliberately and one object at a time. A safety-spine assertion
  pins that, alongside PII staying category and confidence.

  Objects are selected differently from the diagram's, on purpose. A diagram
  drops an object that participates in no join, because a box with no edge draws
  nothing. A findings payload must not: an isolated lookup table carrying four
  PII flags and an empty-table warning is exactly a finding, and dropping it left
  the envelope's own `pii_column_count` contradicting the objects printed beside
  it. Found by dogfooding the demo warehouse, and now asserted: every count in
  the payload reconciles with the objects it sits next to.

- **The project view now loads all six of dbt's authored path families**
  ([#210], [#211], [#212]). Loading a family is what makes it authorable: a
  file dex can write but does not load hashes as absent, so a later edit to it
  registers as a create and the apply after it conflicts on a file nobody
  touched. The scan is per-family now rather than one global suffix filter
  (`.sql` plus YAML under model, macro, snapshot, test and analysis paths,
  `.csv` plus YAML under seed paths), so a stray CSV elsewhere in the repo is
  still nobody's fixture to hash.

  One consequence is visible from outside: an `analyses/` directory used to be
  refused as outside the project surface and is now part of it, so its files
  are loaded and hashed.

  That widening moved what `maintain` fingerprints, which is the part that would
  otherwise have broken quietly. Two derivations read "the things this project
  builds" out of the file list by taking every `.sql` and using its filename;
  loading snapshots would have made snapshots models there, and seeds would have
  been missed entirely. Both are now scoped to the families that actually produce
  a dbt node: `.sql` under model and snapshot paths, `.csv` under seed paths.
  Singular tests and analyses stay out for the same reason macros do, which is
  worth stating because dbt calls a singular test a node: it builds no relation
  and nothing can `ref()` it, so counting it would put a name into the drift
  baseline that no warehouse table will ever back.
  Macros counted as models before and no longer do, which is a fix rather than a
  regression (a macro builds no relation and is `ref()`-able by nobody) but is a
  behavior change worth naming. A baseline pinned before this lands reports no
  phantom drift, because no detector diffs the file set or the model list; a test
  pins that with a pre-change baseline.

  Deleting a snapshot or a seed is now guarded like deleting a model, since both
  are `ref()`-able. The seed half was a real hole: `.csv` never matched the
  `.endswith(".sql")` test the guard made, so deleting a seed a model still
  `ref()`s would have been accepted and broken the build.

- **An edit's kind and its location must agree, across every family.** The rule
  that kept a macro out of `models/` is now a table over the families and the
  file suffix, and it refuses in both directions naming both fixes (move the
  file, or relabel the kind). `schema_yml` is admitted beside a snapshot, a
  seed, a test and an analysis as well as beside a model, because that is where
  dbt expects a snapshot's tests, a seed's column types, a singular test's
  severity and an analysis's description declared. Macro-path behavior is
  unchanged.

### Fixed

- **A `project_yml` edit that drops any authored path key now warns** ([#212]).
  The warning covered `model-paths` and `macro-paths` only, so a `dbt_project.yml`
  that dropped `snapshot-paths` or `seed-paths` silently orphaned every file
  under them, which was a gap left behind when those two families were added. It
  now checks every key dex authors into, six of them, since which family a caller
  restructures is not something the warning gets to have an opinion about.

- **`transform plan` refuses on its own terms before it hands anything to dbt's
  parser** ([#210], [#211]). The parse gate runs before the plan is stored, and
  `shadow_parse` copies the project into a temp directory *with the edits written
  into it*. Once snapshots and seeds joined that gate, a seed refused for
  carrying personal data had already reached disk and a dbt subprocess by the
  time the refusal fired, and dbt's message stood in for dex's own
  ("Encountered unknown tag 'snapshot'" in place of "a snapshot_sql edit must
  live under the project's snapshot paths"). The refusing half of plan-time
  validation is now shared between `plans.plan` and the command, which runs it
  first, on the same principle the profiles secret-guard already followed. Found
  by dogfooding, and now pinned by a spine test that fails if the parser is ever
  reached with a PII-flagged seed.

- **Databricks: `explore profile` and `explore map` crashed on any real value
  domain.** The value-domain probe reads back a `collect_list`, which is an
  ARRAY, and the Databricks driver materializes one through pyarrow as a numpy
  `ndarray`, whose `__bool__` raises above a single element. An `x or []`
  guarding the empty case therefore took the whole command down with
  "The truth value of an array with more than one element is ambiguous" against
  any table holding more than one value in a screened column, which on a real
  warehouse is most of them. The suite never saw it because every fake fed a
  plain Python list. Now an explicit `is None` check, with a test that feeds the
  ndarray the driver actually returns.

- **`maintain reconcile` no longer proposes a column-level `unique` against a
  declared composite grain** ([#337], reported by @catincloudlabs). The proposal
  applied cleanly, reported `conflicts=0`, and changed nothing the project
  declared. The edit asserted something the project explicitly does not claim: on
  the shipped dbt format both tests run independently, so the new one failed every
  build from then on and could only go green by changing the declared grain, while
  a format that resolves the two as dbt's semantics imply discarded it and the
  plan applied having changed nothing. Across a real declarations directory there
  was no model for which the proposal did anything.

  Reconcile now asks the project what it declares, through the tier-1
  `definitions()` channel rather than by re-reading YAML, and declines when a
  declared composite grain covers the drifted column. The warning names the
  combination, because that is the fact that decides what happens next: either the
  composite is still the grain and the baseline needs re-taking, or something
  downstream relied on that column alone and the assumption is now false.

  Two smaller things went with it. The advisory action for `key_lost_uniqueness`
  promised "the unique test keeps the break visible in builds" unconditionally,
  while the test edit could be declined on five separate paths, so the payload
  routinely claimed an edit that was not in the plan; the clause is now appended
  only where an edit was produced. And reconcile was the one project-reading
  command that dropped `_layer_notes`, on a channel (`ProjectDefinitions.notes`)
  that no command read at all, so a format explaining what it could not supply was
  explaining it to nobody at the moment an edit was at stake.

## [1.7.0] - 2026-08-25

### Added

- **ClickHouse connector, self-hosted** ([#188]). The seventh connector, and the
  second to bill nothing in dollars. Installed as `exmergo-dex-core[clickhouse]`
  (the `clickhouse-connect` driver plus `dbt-clickhouse`), it runs the whole ETM
  loop: inventory, profiling with PII flags, relationship inference and
  verification, firewalled ad-hoc SQL, k-means clustering, `transform init`,
  plan/apply, dev-target builds, and all four drift axes.

  Identifiers are **two-part** `database.table`. ClickHouse has no catalog level
  and dbt-clickhouse's `schema:` *is* the ClickHouse database, so a synthesized
  third component would be a name that appears in the cache, the inventory and
  every drift finding while being untypeable in `clickhouse-client`. Every
  shared consumer of an identifier was already arity-agnostic, so nothing
  downstream needed the fiction.

  The paradigm is **database load**, expressed as database-seconds, exactly like
  Postgres. Self-hosted ClickHouse bills no currency, but a scan is real load on
  a server that is usually shared, and `free_local` would have removed the
  handshake from a connector where an unbudgeted scan of a ten-billion-row table
  is the exact failure the gate exists to stop. The lifecycle is unusually good:
  the estimate comes from `EXPLAIN ESTIMATE`, which is free, executes nothing,
  and prices a statement *after* primary-key and partition pruning, with a
  `system.tables` fallback for the relations it does not cover and an
  `estimate_basis` field saying which of the two priced a given command;
  settlement is free and exact, because every response carries the server's own
  elapsed nanoseconds in the `X-ClickHouse-Summary` header, so the ledger records
  what the server spent rather than what the client waited.

  Every billed statement carries **two** server-side caps, not one.
  `max_execution_time` is checked at block boundaries and a single fast block can
  overshoot it, so `max_bytes_to_read` rides alongside, derived by inverting the
  same throughput constant the estimate used. Both overflow modes are set to
  `throw` explicitly, so a server default of `break` could never turn a cap into
  a silently truncated result: a refusal is recoverable, a wrong answer is not.
  `max_result_rows` is deliberately not set, because with `throw` it refuses the
  one-extra-row fetch that detects truncation and with `break` it was measured
  not to bind at all.

  Read-only is enforced in depth: `readonly = 2` and `allow_ddl = 0` sent as
  settings on every statement rather than set once on the client (so a
  host-supplied client cannot lose them), the SELECT-only guard in the ClickHouse
  dialect through one execution door, an adapter that issues no mutating
  statement, and a documented least-privilege user. `connect test` reports
  `session_read_only` from the server's own setting rather than assuming it, and
  the reference page states the honest limit: `readonly = 2` permits a session to
  raise its own settings, so the cap is self-imposed exactly as Postgres's
  `SET statement_timeout` is, and the unraisable form is a server-side settings
  constraint.

  Nullability comes from the type rather than a column flag, since
  `system.columns` has no `is_nullable`: `Nullable(...)` and
  `LowCardinality(...)` are unwrapped in either nesting order before any type
  reasoning happens. `ORDER BY` is treated as a sort key and never as a
  uniqueness constraint, and tables on `ReplacingMergeTree` and its relatives
  carry a note saying rows sharing the sorting key survive until a merge
  collapses them, so a duplicate count there reads as engine behavior rather than
  as a grain defect. `max_full_profile_bytes` is honored only where the table
  declared a sampling expression in its MergeTree key, and refused out loud with
  a note where it cannot be, rather than silently producing a full scan the user
  believed was sampled.

  ClickHouse Cloud bills compute-unit-hours, which dex does not model, so
  `clickhouse.deployment: cloud` is **refused at connect** naming the gap rather
  than guarded with a database-seconds number that could not bound the spend. The
  field and `compute_unit_price_usd` are accepted now so the committed config
  surface will not change shape when Cloud lands, and
  `compute_unit_price_usd` is refused under `self_hosted`, where it would be
  accepted and ignored. Deployment is a declaration, never a sniff: the server's
  `cloud_mode` setting is checked only to catch a declaration that does not match
  reality.

  The five safety families are extended to the new connector against a stateful
  fake (`tests/fakes/clickhouse.py`), and `references/clickhouse.md` documents the
  cost story, the two-part namespace, and the grant shape. The live suite runs
  against a container `scripts/setup_clickhouse_dev.sh` stands up, and CI runs
  that same script rather than a second copy of the seed, so the dogfood target
  and the CI target cannot drift apart. The whole loop was verified live against
  ClickHouse 25.3, including a real `dbt build` into the dev database and the
  shipped `unpivot_json_object` macro, whose ClickHouse implementation uses
  `ARRAY JOIN` because there is no lateral join.

- **A project format's write tier is asserted at the strength it is used, and
  `load()` is declared** ([#328]). A second format reached tier 3 and
  `PlacingProject` in full, passed the whole conformance suite, and still could
  not have completed a single `maintain reconcile`. Two gaps, one seam: what the
  write tier requires was not what its contract asserted.

  **`load()` is now a declared member of `PlacingProject`**, with the shape its
  callers need stated on it: `ProjectView` (`root`, and `files` keyed the way
  `edit_path` keys) and `SourceFileView` (`content`, `sha256`). Nothing declared
  it before, and two callers used it anyway, so a format implementing the four
  declared methods and omitting this one passed conformance and raised
  `AttributeError: load` on the first real reconcile, after the tier said 3 and
  after the gate let it through. It sits beside the two methods that share its
  keyspace rather than on tier 3, for the reason `PlacingProject` is beside the
  tiers at all: these protocols are `runtime_checkable`, so a method added to
  tier 3 demotes every format that has not implemented it, and this requirement
  is not tier 3's to state. Nothing outside the placement path calls `load()`,
  so a format that receives edits and does not place them never needed a view.

  The two view protocols are deliberately not `runtime_checkable` and nothing
  calls `isinstance` against them: on a data protocol that only asks whether the
  attribute names exist, which reads as a type check and is not one. The
  conformance suite makes that check instead, with a message naming the missing
  member and what it costs. `isinstance(view, DbtProjectView)` stays where it is,
  because it asks whether a view is dbt's surface rather than whether it is a
  view.

  **Three assertions join the write contract**, each catching a defect that
  passed it before, and all three are silent failures where the apply reports
  success. A conflict now has to refuse the whole edit set rather than the
  conflicting edit within it, which is the worst of them: landing the clean half
  leaves the project matching neither the proposal nor what the human had, while
  the apply reports itself refused, so nothing records which half arrived. A
  create pinned to no prior content has to be refused when a file has appeared at
  that path since, rather than overwriting whole the file somebody wrote during
  review. And `write_edits` has to honor the surface its format declared,
  asserted on the case a string-prefix comparison gets wrong, where
  `declarations` admits `declarations_backup/`.

  The first of those is worth an optional hook, `a_clean_edit(project)`, which
  returns an unconflicted edit and a callable reading its target. Without it the
  assertion can only ask what `write_edits` reported, so a writer that lands half
  a set and reports nothing written still passes; with it, the project itself is
  read. No new mandatory hook, so a downstream suite that was green stays
  runnable, and the new assertions compose from what implementers already supply.

  **A format holding part of `PlacingProject` is now told which member it is
  missing.** The gate asks for the protocol structurally rather than probing for
  one method, so the answer for a partial format is the advisory degradation a
  narrower format has always got, on the `transform plan` path as well as
  reconcile's, and the message names `load()` rather than sending the implementer
  back to the two methods they already wrote.

### Changed

- **`transform apply` re-checks containment against the surface the format
  declares, before the plan reaches the writer** ([#328]). The hashes are
  re-checked at apply because a plan is a stored artifact that sits through a
  human review, and the surface is exactly as much a plan-time fact as they are.
  The shipped format re-checks inside its own writer; a second format was
  trusted to. A stored edit whose path falls outside the declared surface is now
  a `PlanError` naming the path and the surface, and `--confirm` is not a way
  past it: confirmation is the handshake for a human edit somebody can look at
  and accept, and nobody accepts a write outside the region the format itself
  declared.

- **The dbt format declares the four root manifests it authors, not just its
  model and macro paths** ([#328]). `editing_surface()` omitted `packages.yml`,
  `dependencies.yml`, `dbt_project.yml` and `profiles.yml` on the grounds that
  dbt's own writer allowed them by name. With a second consumer re-checking that
  declaration at apply, a surface narrower than the writer is not a modest claim:
  it refuses the project config, the profiles and the package manifests, every
  one of which is a path dex authors through a plan. What a format declares has
  to be what its writer will take.

### Fixed

- **A project format that places an edit and cannot be read no longer raises
  from inside a command** ([#328]). `plans.plan` and `transform`'s authored-plan
  path both decided whether to route through the format by probing for
  `editing_surface`, then called `load()`, which no protocol declared. A format
  holding one without the other reached that line and raised `AttributeError`
  mid-command. Both now ask for `PlacingProject` structurally, so the format
  falls back to the pre-seam behavior and carries a warning naming the member it
  is missing. On the plan path that fallback is dbt's project and dbt's surface,
  which refuses an edit the format placed in its own keyspace while naming dbt's
  paths, so the gap rides along on the refusal to explain why dbt's surface was
  the one consulted.

- **A `DATETIME` column no longer reports its hour continuity as clean when it
  was never measured** ([#188]). `is_date_only_type` claimed any type containing
  `DATE` and not `TIMESTAMP`, which is true of ClickHouse `DateTime` and
  `DateTime64` **and of BigQuery `DATETIME`**. Those columns were read as bare
  calendar dates, so the hour-grain half of temporal continuity was silently
  skipped: the column reported day and month gaps and simply never reported an
  hour gap, which reads as a clean result rather than a missing one. `DATETIME`
  is now excluded alongside `TIMESTAMP`. Verified live: a ClickHouse `DateTime`
  column now reports 2,088 distinct hours and a 3-hour largest gap where it
  previously reported nothing at that grain.

- **A cheap command is no longer refused for having a sub-unit budget
  remainder** ([#188]). `remaining_for_statement` returns an integer, because
  every connector's cap setting takes one, and on the time-paradigm connectors a
  cap of 0 does not mean "spend nothing" but *no limit* (Postgres
  `statement_timeout`, ClickHouse `max_execution_time`), so the adapters refuse
  rather than hand the server a 0. That makes which term produced a sub-unit
  value load-bearing, and the two were conflated: a ceiling with under a unit
  left is genuinely nearly spent and refusing is right, but the per-command
  *booking* is headroom reserved for work that has not happened, and a cheap
  statement legitimately books a fraction of a unit. Truncating that to 0
  refused affordable work, and it fired on every small query the moment
  `budget.session_ceiling` was set, since that setting is what creates a
  reservation at all: `explore query` against a 60-second budget was refused
  with "the remaining budget is under one database-second" having spent
  nothing. The exhaustion test now reads the ceiling, and the booking is only
  ever allowed to tighten the cap rather than turn it into a refusal.
  **This affected Postgres identically** and was found by dogfooding the new
  connector.

- **`transform build` no longer claims a server-side cap it did not inject**
  ([#188]). `_build_env` keyed the db-load cap on the paradigm alone and set
  `PGOPTIONS`, and the build result asserted that each statement had been capped
  by a `statement_timeout` injected through it. That was true while Postgres was
  the only db-load connector and false the moment a second one existed:
  ClickHouse ignores `PGOPTIONS` entirely, so the build would have run uncapped
  while the envelope reported otherwise, which is a false cost-safety claim
  rather than a missing feature. Both the environment injection and the note now
  dispatch on the connector, a connector with no registered mechanism gets no
  cap **and says the build was uncapped**, and a test asserts the two tables
  cover exactly the same connectors so they cannot drift into claiming a cap
  that was never applied.

- **`explore query` no longer fails inside its own confirmed budget on
  BigQuery** ([#320]). The server-side `maximum_bytes_billed` cap was set to
  this command's own reservation against the cumulative session ceiling
  (sized to the dry-run estimate), not the wider per-command budget the
  operator actually confirmed. BigQuery's own execution-time rounding of
  bytes billed can exceed any dry-run estimate regardless of how accurate
  that estimate was, so a multi-table statement confirmed at a budget six
  times its estimate still failed with `bytesBilledLimitExceeded`, a
  self-imposed cap the error message never named as the cause.

  BigQuery's own refusal already states the exact byte count it needed
  (`"163595928. 164626432 or higher required."`), so a statement that hits
  the cap now widens its charge to precisely that number and retries once,
  rather than guessing at a margin or handing the warehouse a cap wider than
  what this command actually reserved. A retry that still can't fit the
  confirmed ceiling refuses on the real number, exactly as it would have
  without the retry; the concurrency guarantee a cumulative session ceiling
  depends on (two commands sharing one ceiling can never jointly overspend
  it, [#159]) is unaffected, since the widening goes through the same locked
  admission path an estimate drifting past its booking already used.
  
- **A mid-batch `explore query` refusal states exactly how much more budget
  finishes the batch** ([#321]). BigQuery bills at least its per-query floor
  no matter how little a statement reads, so an N-statement call needs at
  least `N x 10,485,760` bytes of headroom; the multi-statement estimate
  already reserves that (summed per-statement, since each floors on its own
  distinct tables), and confirming at that estimate already completes every
  statement for a batch that genuinely reads almost nothing. What can still
  strand the tail is the same execution-time variance [#320] fixes within
  one statement, here compounding across several: each statement's real
  bill sits just far enough above its own floor that the shortfall only
  surfaces once several statements have already run and billed.

  A refusal partway through a batch already keeps and reports every
  statement that completed, since it has been paid for; it now also states,
  in the same refusal, exactly how many bytes finishing the remaining
  statements needs, computed the same way the original estimate was, so a
  caller re-running with a wider `--budget` picks the right number the
  first time rather than guessing again after a second partial run.

- **`get_dialect` now raises on an unrecognized connector instead of
  silently parsing every subsequent statement as DuckDB** ([#319]). A
  hyphenated BigQuery project id, the shape BigQuery itself hands out and
  the exact form `explore query` and `explore inventory` print back, parses
  as subtraction under the DuckDB dialect. `explore query` and the query
  firewall already resolve and thread the connector's own dialect into
  every parse, so a hyphenated project id has parsed correctly in the
  BigQuery dialect since early in the project. The one remaining way to
  still hit that failure was a connector-name mismatch: `.dex/config.yml`'s
  `connector` field is a plain string with no enum validation, and
  `get_dialect` silently fell back to DuckDB on anything it did not
  recognize, producing a policy-refusal-shaped message that actually points
  at a SQL parser and names neither the mismatch nor the fix.

  `get_dialect` now raises the same way `get_adapter` already does for the
  same condition, so a connector-name mismatch fails loudly at the point it
  happens instead of silently picking the wrong dialect. Regression tests
  lock in that a hyphenated project id (fully-quoted-per-part, backtick-
  wrapped-as-one-identifier, and the bare unquoted form copied verbatim
  from an `explore query` `tables` entry or an `explore inventory`
  `identifier`) parses correctly in every spelling and reaches the cost
  handshake.
  
- **Entity matching survives table-name suffixes and layer prefixes**
  ([#208]). A foreign key matched a parent by comparing the singularized
  column stem against the parent table's name, layer prefix stripped, so a
  parent named plainly for its entity matched
  (`inventory_transactions.product_id -> products.id`), but a parent whose
  name also carried a CDC history suffix or a landing-zone suffix did not:
  singularizing `conversation_id` yields `conversation`, and nothing
  recovered `conversation` from `conversation_history_data`, so inference
  fell back to a child-to-child edge between two tables that merely shared
  the FK's name, measured at an orphan fraction of 1.0.

  Entity matching now also compares against the parent's name with a small,
  ordered set of prefixes (`stg_`, `src_`, `raw_`, `dim_`, `fct_`, `fact_`,
  `int_`, `base_`) and suffixes (`_history`, `_data`, `_raw`, `_snapshot`,
  `_current`) stripped, repeated until none remain, plus a table-version
  suffix (`_v2`, `_v3`, ...) always stripped. A match that needed stripping
  scores below an exact match to the same key, so an unambiguous case is
  never re-ranked behind a guess that needed help, and `explore
  relationships`/`explore map`'s notes say when a join relied on it. Where
  stripping resolves more than one candidate parent, both are proposed
  instead of the matcher picking one, and `--verify` decides between them.
  The affix list lives in `.dex/config.yml` under `entity_affixes`
  (`prefixes`/`suffixes`), small by default and overridable for a house
  convention it doesn't already cover.
  
### Added

- **`explore relationships`/`explore map --infer-by-overlap` proposes joins
  from measured value overlap when no column name matches** ([#220],
  depends on [#208]). Every proposed relationship started from a name; when
  naming carried no signal at all (`acct_id_fk` to `ws_id`, or a source that
  names every key `id`), inference had nothing to work with and the map was
  silently incomplete, with no way to tell an absent edge from an absent
  relationship. Value overlap is strictly stronger evidence than a name,
  since it is the thing a name is a proxy for.

  Off by default, and named in `explore map`'s notes even when off, so the
  option is discoverable without `--help`. When passed, key-shaped columns
  (a proven single-column key, or a near-key whose distinct count already
  clears the near-unique ratio, PII-excluded) that no declared or
  name-inferred edge already covers are paired across datasets, restricted
  to type-compatible pairs, and probed with the same aggregate-only
  overlap-probe SQL `--verify` already uses, authored once and transpiled
  per connector dialect. Only a candidate whose measured orphan fraction
  clears a strict ceiling (much stricter than a name-based join's, since
  there is no naming signal backing the guess here at all) is proposed; the
  rest are dropped outright rather than kept at a low confidence. The
  candidate pool is capped, and both the cap and how many candidates it
  elided are reported before anything runs, priced as a batch through the
  same handshake `--verify` uses, and running after it so the two opt-in
  phases never have more than one checkpoint pending at once.

  An edge this sweep proposes carries a new `RelationshipKind.OVERLAP_INFERRED`
  kind, distinguishable from a declared or name-derived edge in both the
  cache and the envelope, and is never presented as equivalent to either.
  Because nothing else ever rediscovers it (a declared join is re-read from
  the dbt project every run and a name-inferred one is re-derived from cheap
  metadata every run; an overlap-derived one only comes from this priced
  probe), it is carried forward unconditionally on every later run as long
  as both endpoints are still known objects, rather than needing the flag
  again on every call, and a sweep that runs again never re-pays to
  re-confirm a pair it already confirmed.

- **`explore profile` flags a boolean-shaped column with more than two
  values** ([#218]). A column named like a two-valued flag (`is_*`, `has_*`,
  `*_flag`, `*_yn`, `*_ind`) whose content holds more than two distinct
  non-null values is a mixed-encoding defect, and it went unreported: on the
  public ADE-bench `helixops_saas.duckdb`, `raw_workspaces.primary_ws_yn`
  holds five distinct values under a name that promises two. Every
  `where flag = 'Y'` written against a column like that is quietly wrong for
  some share of rows, and the share was invisible without asking for the
  domain directly.

  A data-quality observation now fires when a boolean-ish name and a
  non-null distinct count above two coincide, naming the encodings and their
  counts wherever the value domain ([#203]) is already known for that
  column, and falling back to the count alone where it is not (a column that
  failed one of that feature's own eligibility gates is not evidence there
  are only two values, only that the tool cannot name them). A genuinely
  `BOOLEAN`-typed column is excluded outright, whatever its name: it cannot
  hold more than two values by construction. The check does not, and is not
  asked to, tell a data-quality defect apart from a genuine third state; the
  tool cannot make that call, and naming what it found is what lets the
  caller make it instead.
  
- **A PII refusal names the exact override entry that would clear the
  column** ([#217]). The firewall's refusal was correct, and so is a name
  detector flagging `account_name` on a table of companies or a team name in
  a sports dataset; the false positive is the design working, and a human
  reviewing it is the intended next step. But the message offered only two
  routes, a measuring aggregate or dropping the column, both of which mean
  not getting the answer. The third route, a reviewed `pii_overrides` entry,
  existed and was never mentioned, and the cost of that omission was not the
  override itself but the interval before anyone learned it existed: in
  practice the caller opened a raw SQL client instead, where neither the
  firewall nor the PII policy applies at all.

  The refusal now says, for each blocking column, the exact entry that would
  clear it, in flow-mapping YAML ready to paste under `pii_overrides:` in
  `.dex/config.yml`: the fully qualified form always, and a scope-glob
  pattern form alongside it when the same column name is flagged at the same
  category on another dataset, which is the actual evidence a wider scope is
  worth suggesting rather than a guess at how far a naming convention
  reaches. The suggested scope is never wider than the schema that evidence
  came from; a caller who knows it reaches further widens the glob
  themselves. Both forms are text in the message, exactly like the existing
  aggregate guidance beside them: nothing is applied, nothing changes about
  what the query returns, and the entry is built from the column's identity
  (dataset, column, category) alone, the same structural guarantee
  `PIIFlag` itself already makes, so no value can appear in it by
  construction.

  The open question the issue posed, whether to suppress the suggestion for
  the highest-severity categories, is answered no: nothing in the engine
  ranks `PIICategory` by severity today, the block threshold is deliberately
  uniform across every category on record, and the suggestion is inert text
  a human must still copy, edit, and commit, exactly as much friction for
  `credential` as for `name`. Inventing a severity tier to special-case here
  would be new, untested policy with no existing basis, not a fix.
  
- **`explore profile --check-cumulative` detects a running total or
  point-in-time snapshot measure** ([#219]). A numeric column holding a
  running total, an account balance, or a subscription's current MRR
  profiles identically to one holding a per-row increment: same type, same
  null fraction, same uniqueness. Summing it across rows is a common and
  severely damaging misreading, and it silently inflates every aggregate
  built on top of it.

  The signal is structural: within an entity (a repeating, id-shaped column
  that is not itself the table's own key) ordered by a temporal column, a
  cumulative or snapshot measure almost never decreases from one observation
  to the next, while a genuine per-row increment has natural ups and downs.
  Measuring that needs a window-function scan over the table, so it sits on
  the gated side of the free-versus-gated split: opt-in via
  `--check-cumulative`, priced and confirmed the same way `--verify` prices
  relationship overlap probes. The base profile always completes and is
  returned first; the check runs as a second, individually skippable phase
  against what the base scan already proved, and never blocks it. A table
  missing an entity key or a temporal column is skipped with a note, not
  silently reported as clean, and only fractions and observation counts ever
  leave the engine, never a measure's value.

- **`explore semantic list` carries the dbt project's own label and description
  on dimensions and entities, not just on metrics** ([#333]). The catalog
  answered with a rich metrics list beside two lists of bare snake_case
  identifiers, because `DimensionInfo` and `EntityInfo` held a name and a type
  and nothing else. A consumer rendering the catalog as a browsable manifest had
  an empty Description column on its dimensions and entities tabs, and search
  over them degraded to substring matching on the identifier, because there was
  genuinely no field to show. An agent deciding what to group by got
  `user__pricing_tier` when the dbt project may well have said what that
  dimension means.

  Both backends carried the fields all along and dex dropped them at the
  request. The hosted catalog query asked for `dimensions { name type }`, so
  widening the selection set costs no extra round trip, and the compiled semantic
  manifest declares `label` and `description` on both elements where the local
  read-view kept only the name and the type. Where the same element is met more
  than once (the hosted API nests a dimension under every metric that can group
  by it, and locally an entity is declared in every semantic model that joins on
  it) each field now takes the first non-null value rather than the first copy
  outright, so whichever copy happens to sort first can no longer blank out text
  another one carries.

  One asymmetry is structural and disclosed rather than papered over: the dbt
  Cloud API's `Entity` type has no `label`, and asking for one fails the entire
  catalog query, so an entity label arrives only from `--local` and a hosted
  catalog that has entities says so in a note. What deliberately stays out is
  everything that is not "what is this and what does it mean": `expr`, `role`,
  `isPartition`, `queryableGranularities`, and `semanticModel` are all there for
  the asking, and none of them belong on a discovery surface.

### Changed

- **An unset optional field is omitted from the `explore semantic list` payload
  rather than emitted as a null** ([#333]). `SemanticCatalog.to_data()` was an
  unconditional `asdict` per element, so widening dimensions and entities would
  have billed every caller for placeholders.

  The rule is the same on all three lists, metrics included, so the metrics block
  no longer emits `"label": null` or `"description": null` as it did before.
  Absent means unset, and a caller reading the JSON envelope should reach for
  those fields with `.get()`. An empty list is untouched, because
  `"dimensions": []` on a metric is an answer where a null is not.

## [1.6.6] - 2026-08-15

### Fixed

- **Profiling a non-PII string column no longer kills the statement on
  Redshift** ([#310]). The declared-type-vs-content probe (#204) guarded every
  `CAST` behind a length-bounded shape predicate inside a `CASE`, on the
  premise that a dialect without `TRY_CAST` would then never evaluate the cast
  for a row the `WHEN` excluded. Postgres honors that premise; Redshift does
  not, and evaluates the branch for rows it never selects, so one ordinary
  varchar status or category column was enough to fail the whole profiling
  statement with `Invalid digit, Value 'p', Pos 0, Type: Long`. The probe
  shipped in 1.6.2, so on Redshift that took down `explore profile`,
  `explore relationships`, and `explore map`, plus the commands that profile
  the object they name before running (`explore query`, `explore cluster`).

  Every `CAST` the probe builds is now total: the argument is a `CASE` that
  yields a digit-only string on every row of the column, so no evaluation
  order can reach a cast with something it cannot parse, and the sentinel it
  falls back to is rejected by every predicate built on the cast. The
  measurements are unchanged, denominators included; the "shaped versus not
  shaped" distinction the fractions need now comes from a separate uncast
  expression instead of from the cast result being NULL. The fix is
  dialect-agnostic and lands in the shared expression builder, so the standing
  assumption about lazy `CASE` evaluation is gone from all six adapters, and an
  offline invariant test asserts the shape on every one of them.

- **A statement the warehouse refuses is classified, names its object, and
  reports what it spent** ([#310]). A server-side SQL error escaped the
  adapters untranslated. Not being a `DexError`, it fell through every reason
  override and arrived as `reason: internal` ("not a deliberate dex refusal")
  with `data: {}`: nothing to branch on, no object named, and no spend, on a
  connector that had already billed the seconds the statement ran before it
  died. Every adapter now raises a typed `WarehouseQueryError` (exported from
  the package root, `reason: execution_failure`) carrying the server's own
  message and error code, trimmed to one line and capped; profiling names the
  object the refused statement was reading; and an error envelope from a
  metered connector reports the spend the ledger recorded, as the
  budget-exhaustion path already did. The live suites now assert with a helper
  that prints `errors` rather than an envelope repr pytest truncates, which is
  what kept the Redshift message out of sixteen CI logs.

- **`maintain check` carries each axis's findings in the command envelope**
  ([#279]). The top-level `data.findings` ranking could report drift while the
  adjacent per-axis result did not carry those findings, making an axis look
  clean to callers that grouped the report by axis. Each `data.axes` entry now
  includes its `run_at`, `scope`, `finding_count`, and `findings`. The merged
  top-level list remains ranked by severity, and a contract test proves that it
  contains exactly the same findings as the per-axis lists.
  
- **`explore profile` reports temporal continuity for date and timestamp
  columns** ([#206]). A temporal column reported a null fraction, a distinct
  count, and a min/max, and nothing said whether the range was continuous: a
  table covering 3,000 days with 2,900 distinct days looked identical to one
  covering all 3,000. Two real failure modes share exactly this signature and
  neither shows up in the row count: a half-failed load missing a
  day/partition (the total moves by a fraction of a percent, no drift
  threshold fires, but every daily aggregate for that period is wrong), and a
  date-spine defect (a rollup built from observed dates instead of a
  calendar, so zero-activity periods vanish instead of appearing as zero).

  Each eligible column now reports its detected granularity (day by default,
  month or hour where the data is clearly at that grain), `span` (periods
  between min and max, inclusive, at that grain), `distinct_periods`,
  `missing_periods` (`span - distinct_periods`), and `largest_gap` (the
  widest run of consecutive missing periods). The statistic is neutral: a
  genuinely sparse column (an event timestamp on a rare event) reports its
  numbers without being characterized as broken; interpretation belongs to
  whoever reads it, explicitly including a future drift-sweep detector this
  only lands the raw statistics for (issue #226, not built here).

  `largest_gap` rides the same aggregate batch that already fetches
  min/max/distinct, as a correlated scalar subquery (`LAG() OVER (ORDER BY
  period)`, the same "subquery inside the flat SELECT" shape the
  composite-key probe already uses) rather than a new row-returning adapter
  capability: zero extra round trip, one bounded scalar per column. Hour
  granularity is skipped for a bare calendar date (nothing to truncate to an
  hour, and BigQuery's `DATE_TRUNC` does not even accept that unit).
  Implemented across every connector (DuckDB, BigQuery, Snowflake,
  Databricks, Redshift, Postgres); gated on no PII flag at all, at any
  confidence, the same rule #204's declared-type checks already use.

- **A missing `uv` is a refusal that names the fix, not a traceback** ([#310]).
  The skill wrappers shell into `uv run` to install and run the engine, and did so
  with no guard, so on a machine without `uv` on `PATH` a first run ended in a raw
  `FileNotFoundError`. Nothing said `uv` was required either: not the plugin
  manifest, not the skill frontmatter, not the install sections of the READMEs. The
  documented Claude Code path is two `/plugin` commands and then "the skills appear
  and auto-trigger", so a user who followed it exactly could land on a stack trace,
  and the person most likely to hit it is a Claude Code user rather than a Python
  developer. dex collects no telemetry by design, which is what makes this worth
  fixing pre-emptively: every user who hit it churned invisibly, and no report was
  ever going to arrive.

  The wrapper now checks for `uv` before it execs and, when it is absent, prints the
  same envelope shape every other refusal uses (`status: error`,
  `reason: prerequisite`) carrying the install command, and exits 1. It is the one
  envelope built by hand rather than through `exmergo_dex_core.envelope`, since the
  engine that would build it is exactly what has not been installed yet; a test
  holds the two shapes in step. Invoked through `uv run`, the shell still fails
  first with `command not found`, which no guard inside the script can catch, so
  each `SKILL.md` now tells the agent what that message means, what to tell the user
  to install, and not to reach for raw Python or a database CLI instead: the
  guardrails live in the engine, so every other path is unguarded. The prerequisite
  is stated up front in the README and in `AGENTS.md` for the any-agent path.

## [1.6.5] - 2026-08-14

### Added

- **`dex demo` generates a seeded local warehouse, so a first run needs no
  credentials** ([#301]). The packaging has described a "zero-credential DuckDB
  on-ramp" since the extras were laid out, and it delivers one: a base install
  pulls no cloud client stack. The on-ramp just had no content. To see dex do
  anything at all, a stranger had to supply a warehouse, discover credentials,
  and accept a cost estimate against real data, which is the highest-friction
  possible starting point and, for a read that touches a metered connector, the
  one a cautious person is least willing to take on faith. The first run was
  doing double duty as an evaluation.

  `dex demo` builds a small e-commerce DuckDB warehouse (7 tables, 29,512 rows)
  in the directory you are standing in, plus a `.dex/config.yml` beside it, so
  everything after it runs with no flags. One command, no credentials, no cloud
  account, no network. It also lands in `dex --help`, which is where #296
  measured first contact actually happening.

  **It is seeded to be realistically broken**, because a first run that reports
  a clean bill of health teaches nothing. `order_item_id` lost its uniqueness to
  a batch loaded twice, so grain has a verdict to give; `products.sku` mixes
  numeric and md5-shaped ids from a merged catalogue, so a cast to a number
  would silently drop a tenth of the rows; `web_events.customer_id` shares the
  CRM's column name and type but none of its values, so inference proposes the
  join and `--verify` collapses it at 100% orphans rather than shipping a join
  that returns all-NULL parents and looks like it worked; `returns` is the table
  an interrupted load left empty; `orders.placed_at` is a VARCHAR holding
  timestamps and `web_events.occurred_at` a BIGINT holding epoch milliseconds,
  the two shapes #204 detects. `customers.email` and `full_name` are personal
  data the query firewall refuses to project, and `warehouse_locations.city` and
  its coordinates are PII false positives on a building, which are a designed
  behavior and cheapest to meet on data nobody minds. Five minutes in, a new
  user has seen dex refuse something and report a finding they did not know to
  look for.

  **Deterministic, because the documentation quotes it.** One pinned seed, a
  random stream restricted to primitives stable across CPython releases, and no
  wall clock anywhere: every date is measured back from a fixed anchor, so the
  file does not change overnight. A test pins a sha256 over every generated
  cell, so an edit that would move a count printed in a README fails CI instead
  of shipping documentation that disagrees with what the user sees. For a tool
  whose claim is precision, that disagreement is worse than having no quickstart.

  **Create-only, and structurally off the connector write path.** An existing
  file at the target is a refusal with no `--confirm` that can talk past it,
  because a confirmable overwrite would put a real warehouse one typo away from
  being replaced and naming another path costs nothing. No parent directory is
  ever created. A `.dex/config.yml` at or above the target is left untouched
  with a warning, and the printed commands switch to the explicit `--path`
  form, so a demo run inside someone's project cannot shadow their config with a
  second one. `--path` itself is refused rather than honored or ignored: it
  names the warehouse dex *reads* everywhere else, and this is the one command
  that writes one. The generator sits in its own module, imports `duckdb`
  directly, and reaches neither the adapter nor the SQL guard, so
  `test_read_only_duckdb_refuses_writes` keeps no branch it could have taken;
  two new safety-spine tests hold that mechanically rather than by argument, one
  scanning the package for every `duckdb.connect(` and requiring
  `read_only=True` outside the generator, the other opening a freshly generated
  file through the adapter and confirming a write is still refused.

  Rows are staged through a CSV and bulk-loaded with `COPY` rather than
  inserted as bound values, which is not a micro-optimization: DuckDB's
  per-value binding measures about 1.7k rows/s on 1.5.5 against 90k on 1.5.4,
  so an insert-based load made this command take anywhere from one second to
  eighteen depending on which release the user happened to resolve, with the
  slow number being the one a fresh install gets today. `COPY` reads at ~680k
  rows/s on both, so the command lands at ~0.2s regardless. `COPY` into an
  existing table uses that table's declared types, so nothing restates a
  schema, the staging file lives in the system temp directory rather than
  beside the target, and the loaded data is asserted cell-for-cell identical to
  the generated rows.

  Deliberately not done: no `.duckdb` committed to git (the storage format has
  broken backward compatibility before, so a stale file would fail on the first
  command a stranger runs, and binary blobs do not delta-compress, so every
  regeneration would be permanent history weight); no fixture shipped as data in
  the wheel, which the skills would then fetch per version per environment; no
  second repository to clone, which is exactly the friction this removes; and no
  download on first use, since corporate proxies are common in the environments
  this is meant to reassure and the first run is the one place that cannot
  afford to fail. A dbt project is out of scope: `transform init` already
  bootstraps one, and `dex demo` can chain into it when the demo needs to cover
  authoring or drift.

  `generate_demo_warehouse` is exported from the package, and
  `examples/quickstart.py` now builds its warehouse with it, so the library
  example and the CLI on-ramp show the same data and the packaging suite
  verifies the generator against a freshly built wheel.

- **`transform test --scaffold <model>` derives a dbt unit test from a
  model's own inputs** ([#215]). Writing a unit test by hand means restating
  every input's column set with correctly typed values before the assertion
  that is the actual point of the test even starts, and that restatement is
  mechanical: the model's own `ref()`/`source()` calls name the inputs, the
  model's own SQL names which of each input's columns it reads, and the
  exploration cache already knows their types. The scaffold now derives all
  three and emits a `unit_tests:` skeleton, planned like any other
  schema.yml edit: a `given` block per input, holding only the columns that
  input's data actually feeds into the model, not every column it has.

  Two things this deliberately never does. It never invents the expected
  output: the `expect:` block is an empty stub, on purpose, that fails until
  a human fills it in, because a fabricated expectation would pass by
  construction, which is worse than no test. And it never guesses a
  column's type: every value in a `given` row is typed from the exploration
  cache, and an input the cache does not know yet is a refusal naming it
  (`explore map` first), not a placeholder. A `select *`/`t.*` over a single
  resolvable source is expanded against the cache instead of refused, since
  that is the ordinary shape of a staging model's own source read; over more
  than one joined source, or an unqualified column with more than one in
  scope, it is refused rather than guessed at, same as an unsupported query
  shape. dbt's own parser gates the plan before it is ever stored, the same
  layering `transform macro` already uses.

- **A run directory holding exactly one `*.duckdb` file, and no config
  anywhere, is used instead of refused** ([#199]). The first two commands a
  new user tries against a bare DuckDB file both refused: no `.dex/config.yml`
  found, and `--connector duckdb` alone has no path either. Neither refusal
  was wrong on its own terms (dex must never invent a connection target), but
  one real file sitting in the directory the command was run from is not a
  phantom target; it is the single most likely thing meant, and it is the
  first thirty seconds of the zero-credential on-ramp.

  The exception stays as narrow as the rule it sits inside: only when nothing
  else named a connector at all (no config, no `--connector`, no `--path`) is
  the run directory (never recursive, never a walk up) checked for `*.duckdb`
  files. Exactly one is used, and the choice always warns, naming the file and
  the `--path`/`duckdb.path` that would make it explicit; two or more still
  refuses, now naming every candidate instead of leaving the caller to guess
  why; zero keeps today's refusal, unchanged; and a config, even one naming a
  different file, or an explicit `--connector`/`--path`, is never
  second-guessed, since something already made the honest choice this
  exception exists only to stand in for.

- **`explore profile` flags a candidate-key column that mixes value shapes**
  ([#205]). A string id column carrying two different value schemes (numeric
  ids alongside opaque hashes, or two id schemes left over from a partial
  migration or a merged upstream) profiled identically to a homogeneous one:
  nothing distinguished it. The failure mode is specific and severe, not
  cosmetic: a downstream cast to a number, or a numeric comparison, silently
  drops exactly the rows from the group it can't parse. Row counts fall by a
  few percent, every test still passes, and the loss is invisible until
  someone reconciles a total.

  A candidate-key column (single-column or a proven composite member) now
  reports its value-shape partition (numeric, UUID, fixed-length hex, or an
  unclassified remainder) when two or more shapes each hold a meaningful
  share, naming the fractions, the hex length (recognizing md5/sha1/sha256
  by their length) when it's fixed, and the consequence: casting to a number
  or comparing numerically will silently drop the non-numeric group(s). A
  homogeneous key (all one shape) or a non-key free-text column produces no
  note, matching the issue's acceptance criteria exactly.

  Computed the same way #204's declared-type checks are: fractions inside
  the already-scanned aggregate batch, at zero extra cost, gated on no PII
  flag at all, at any confidence. The hex bucket explicitly excludes
  anything the numeric pattern already claimed (a pure-digit string is valid
  hex-charset input too), which is what keeps `numeric_string_fraction`
  directly reusable unchanged and keeps the two buckets from double-counting
  the same value. Implemented across every connector (DuckDB, BigQuery,
  Snowflake, Databricks, Redshift, Postgres).

  Scoped to the issue's candidate-key eligibility branch only: the
  relationship-membership branch ("or one participating in a detected
  relationship") is only decidable after every table in a batch is profiled
  and cross-compared, in a step that runs in a different order in `map` vs.
  `relationships` and not at all in a bare `explore profile`, so it needs
  new persisted state and a new cross-command annotation pass. Filed as a
  follow-up rather than folded in here.
  
- **`CacheUnreadableError`**, exported from the package root and from
  `exmergo_dex_core.storage`. The sibling of `CacheRequiredError` that
  `BaselineUnreadableError` is of `NoBaselineError`: both remediate the same way,
  so the status is identical, but "nothing has been explored here" and "what was
  explored will not parse" are different facts about a deployment and only one of
  them suggests something went wrong. A host can page on the second without
  matching on prose.

  It carries no `schema_version`, unlike the baseline's, and the asymmetry is the
  one already reasoned out in `maintain/snapshot.py`: the cache's version drives a
  `<` comparison that *degrades*, where the baseline's is a membership test that
  *refuses*. A degrading version leaves no refusal for the attribute to carry.

### Fixed

- **A confirmation handshake is emitted only where spend is possible**
  ([#197], subsumes [#136]). `transform build --target dev` against DuckDB
  asked the caller to confirm spending nothing: the estimate was always
  zero, the paradigm was `free_local`, and nothing was billable, yet an
  unconfirmed run still stopped for `needs_confirmation`. A confirmation
  prompt is a scarce attention budget, human or automated, and asking for
  one where there is nothing to confirm trains a caller to click through the
  next one too, which is the one that gates real spend.

  `FREE_LOCAL` no longer reaches the confirmation or ceiling-required checks
  in the cost guard's own preflight, at every point that could raise them
  (the module-level gate `transform build` calls directly, and the stateful
  gate every other billed command shares); an unconfirmed run now proceeds
  and the envelope carries a warning naming why nothing was asked. Passing
  `--confirm` anyway is harmless and adds no note, since nothing was
  actually skipped that is worth remarking on. Over-ceiling still blocks
  regardless of paradigm: an estimate that contradicts an explicitly
  configured ceiling is the caller's own contradiction to resolve, not a
  spend question, so that check keeps running unconditionally, exactly as
  before. No metered paradigm is affected.

  `maintain semantic`/`maintain check` already returned their free findings
  as `ok` on DuckDB by construction (no adapter attaches a cost gate to a
  free connector, so the two-phase confirmation those commands build never
  triggers there); [#136]'s own scenario, a mixed free/billed result on a
  *billed* connector reading as `needs_confirmation` even with real findings
  already attached, is a distinct, larger change to the envelope's own
  pending-confirmation handling and is not made by this fix. Filed as a
  follow-up rather than folded in here.

- **A corrupt exploration cache no longer reports as a bad request** ([#249]).
  `load_cache` raises on a document it cannot parse, and pydantic's
  `ValidationError` subclasses `ValueError`, so an unreadable cache fell through
  to the CLI catch-all and was classified as `reason: request`. That tells an
  operator they typed something wrong, and tells a host to retry with different
  arguments, when the fix is a command nobody has run. It is the same defect
  `_require_baseline` fixed for the baseline in 1.6.3, on the load the storage
  contract had already flagged: *"this load has no such wrapper yet [...] raise a
  `ValueError` so the load is classifiable when it gets one."* All thirteen
  engine call sites, across `explore`, `maintain` and `transform`, now go through
  `readable_cache`, including the one `transform test --scaffold` added above:
  it types every value in a `given` row from the cache, so an unreadable one
  reached the catch-all there too.

  `explore/semantic/local.py` is deliberately **not** routed through it. Its bare
  `except Exception: return None` is documented as intentional, because a metric
  query is governed by dimension name before any SQL exists and a repo that never
  ran `explore map` can still query metrics. Routing it would make
  `explore semantic query` refuse where it currently degrades.

- **An unreadable drift report is rebuilt instead of refused** ([#249]). Same
  root cause, deliberately opposite remedy, and the one the note beside
  `DRIFT_SCHEMA_VERSION` pre-committed to: a baseline is *vouched for* and
  nothing else reproduces it, while a drift report is *derived* and
  `maintain check` regenerates it from the baseline on demand. `_stored_drift`
  treats a document that will not parse as absent, so `_record_axes` rebuilds it
  exactly as it already did for a report measured against a different baseline,
  and `reconcile` raises the `NoBaselineError` naming `maintain check` that it
  already raised for a missing one. No new error class, because neither caller
  needed one.

- **A declared join is measured, and the measurement does not revise the
  declaration** ([#163]). A relationship the project declares could not be
  verified at any budget, by any flag, from any caller: verify selected its
  probes by `kind`, and the skip happened *upstream* of `--verify`, so asking for
  verification spent nothing extra and covered nothing extra. `fanout_pairs` was
  permanently empty for a project that declares its joins, and `maintain grain`
  returned a result indistinguishable from a clean join graph. The same `kind`
  gate had since spread: the catastrophic orphan-rate finding added in 1.6.4
  ([#207]) was unreachable for exactly the cooperative case it was written for,
  because inference finds no edges where the project already declares them.

  The split this turns on is that a declaration is a claim *about the data*, and
  the overlap SQL does not care how the relationship was learned. **Measurement**
  (`verified`, `orphan_fraction`) now applies to both kinds. **Confidence
  arithmetic stays inferred-only**: demoting a declared 1.0 on a measured 0.2
  orphan rate would report a data defect as though dex had grown less sure of an
  edge the project stated. The disagreement surfaces through `orphan_findings`
  instead, with its own wording, because "the project and the warehouse disagree"
  is a different and more actionable claim than a shared name that turned out not
  to be a shared key.

  Two things this needed beyond lifting the filter. `declared_relationships()`
  was called *after* the verify handshake, so lifting the filter alone would have
  changed nothing on `explore relationships` or `explore map`; both now verify the
  merged set, which also means no measurement can be discarded by the merge rule
  that prefers a declared edge over the same inferred one, since at merge time
  nothing has been measured yet. And `probe_candidates` is now the single
  definition of what verify runs on, shared by `verify_relationships`,
  `probe_statements` and `_verify_estimate`, which previously agreed only by each
  hard-coding the same filter. Pricing N probes and issuing N+M under-reports
  spend *before* it happens, which is the one thing the cost preflight exists to
  prevent.

  Cost and scope. `--verify` now costs one additional probe per declared edge on
  a billed connector, covered by the existing handshake precisely because the
  estimate and the run select through the same function. The declared channel
  only exists under `--use-project`, so this is invisible in any fixture that
  maps without the flag. Composite keys stay excluded, explicitly rather than by
  omission: `_overlap_probe_sql` joins on the first column of each side, which
  answers about a *different* relationship and would report its orphan count as
  the join's, so composites stay unverified until the probe itself spans a key.
  And the fix is **not retroactive**, since `grain_plan` reads the baseline
  snapshot and existing snapshots hold declared joins at `verified: false`;
  fanout drift on a declared join needs a fresh `maintain snapshot` taken after
  the join was declared.

### Changed

- **`readable_cache` classifies rather than requires**, which is why there is no
  `_require_cache` mirroring `_require_baseline`. Every `load_snapshot` caller
  needs a baseline, so that helper can refuse on `None`. Absence is *legal* at
  most cache call sites: `explore profile`, `explore relationships` and
  `explore map` read a prior cache only to merge pre-run state and a first run
  has none, `maintain snapshot` falls back to a metadata capture, and
  `_baseline_warnings` merely skips a warning. `None` is returned unchanged and
  every caller keeps the absence policy it already had.

- The refusal names the cost. `maintain snapshot` is free on every connector, so
  the baseline's remedy can say "just re-run it"; `explore map` re-profiles the
  warehouse and **bills**. An operator choosing between investigating a corrupt
  document and replacing it needs that said before they run it.

## [1.6.4] - 2026-08-13

### Added

- **A verified join with a catastrophic orphan rate is now a finding, not
  only a demoted confidence** ([#207]). `explore relationships --verify`
  already measured an overlap probe per inferred join and stored the
  result as `orphan_fraction`, but when two "matching" columns shared zero
  actual values the only consequence was a lower confidence number buried
  in a list of edges: nothing in `notes`, `warnings`, or a dataset's
  `data_quality` said "these two columns are named alike and are not the
  same key." That is the exact failure a reader skimming several edges
  misses, and the cost is specific: a model joins on the same-named
  column, every parent-side attribute comes back `NULL`, and it looks like
  it worked.

  A verified inferred join at or above a 90% orphan rate now produces a
  finding naming both sides and the measured fraction, in `notes` (so a
  caller reading only the summary still sees it) and mirrored onto the
  child dataset's `data_quality` (so it survives into the cache for
  anything reading profiles later, not only this one command's output).
  90% sits well above the confidence-demotion tier (which already starts
  at 20%), so this fires only for the catastrophic case, not every
  weakened guess; a join that was never verified reports nothing, since
  nothing was measured. No change to inference or to the confidence
  arithmetic itself, purely surfacing what was already computed.
- **A project format can say where its edits land, and which paths it owns**
  ([#257], [#258]). `maintain reconcile` read the project seam's write tier and
  then narrowed again on `isinstance(editable, DbtProject)`, so a format that
  implemented tier 3 in full and passed the shipped conformance suite got exactly
  what a format declining the tier got. Underneath that, the paths reconcile
  proposed were literals (`models/staging/stg_<table>.sql` and its `.yml`) built
  before the format was consulted, so a second format was handed edits naming
  files it does not have. The two are one seam: those paths are keys into the
  view the format's own `load()` returned, so a format that answers where an edit
  goes supplies both halves.

  `PlacingProject` is that seam, beside `EditableProject` rather than on it: the
  tiers are `runtime_checkable`, so a method added to tier 3 would demote every
  format that has not implemented it yet, closing the write path for exactly the
  implementers who were already passing. `edit_path(kind, model)` answers where
  an edit of a kind lands and may answer `None` to decline that kind, which is
  the honest answer for a format whose models are reduced from a running graph
  (no authored staging model) but whose declared keys are hand-written files
  (a `unique` test lands fine). `editing_surface()` declares the region those
  paths must stay inside. The write gate now asks for the capability instead of
  the class.

  dbt reaches identical behaviour by the new route: `edit_path` returns the
  scaffold convention reconcile hard-coded, and `editing_surface` returns the
  project's configured model and macro paths, which is what containment checked
  directly before.

- **`transform plan` warns when a model's authored columns diverge from its
  declared schema.yml contract** ([#214]). A model's schema.yml entry is the
  closest thing a dbt project has to a column contract, and plan time is the
  cheapest moment to check it, but nothing did: a model authored with a
  different column set than its declaration passed silently. `transform plan`
  now compares the authored SELECT list against the declared columns for
  every model actually being planned, and warns in both directions: a
  declared column the SELECT does not produce, and a produced column the
  declaration does not name.

  The check never refuses. The declaration is often the side that is stale,
  and the caller is often deliberately changing the model, so a warning in
  the same envelope as the diff is what matters, not a block. A model with no
  declared columns produces no warning, since there is no contract to check
  against. Where the SELECT list cannot be resolved statically (a bare
  `select *`, a qualified `t.*`, or a macro standing in for a whole column
  with no alias), the warning says so instead of guessing; an aliased macro
  call is still resolved by its own alias. Declared columns are read with
  this same plan's own schema.yml edits overlaid on the project, so a model
  and its documentation edited together in one plan are compared against
  each other, not against a stale on-disk file.

### Changed

- **Containment validates an edit against the surface its own format declared**
  ([#257], [#258]). `transform plan` validated every edit path against dbt's
  `model_paths` whatever format produced it, so a second format placing a
  declaration sidecar was refused at plan time even with the two gates above
  resolved. Containment stays a safety property and stays mandatory; what moved
  is who declares the surface. A format that declares none is unaffected and
  validates against dbt's as before, and dbt's own path is unchanged, including
  the root manifests allowed by name and the checks that a macro and a model each
  live where dbt will find them. Escapes (absolute paths, `..`) are refused ahead
  of the surface and are not a format's to permit.

  The file an edit is pinned against now comes from the same view as the surface
  it is checked in. Those two disagreeing is not a refusal but a quiet defect:
  an existing file hashes as absent, the reviewable diff renders a one-line
  change as a whole-file create, and the apply that follows reports a conflict on
  a file nobody edited.

  That holds for agent-authored edits too, which is the whole write surface
  outside reconcile: `transform plan`, `transform macro`, and every
  `semantic define|update|plan` share one call, and it asked the engine for dbt's
  directory unconditionally. A format declaring a surface now supplies the
  directory from its own view, so a repository with no `dbt_project.yml` can
  reach those commands at all, and one with a dbt project elsewhere in the tree
  no longer pins an edit against a file the apply will not write. dbt is on the
  same path either way: its view loads the directory the engine would have named.

- **A plan is applied through the format it was planned against** ([#257]).
  `transform apply` wrote every plan with dbt's writer, which resolves each edit
  under the dbt project and re-hashes what it finds on disk, so a plan a second
  format could now store would still have been refused one stage later and the
  `write_edits` that format implemented to reach tier 3 would never have been
  called. Plans planned against dbt are written by dbt exactly as before.

  `EditableProject.write_edits` now documents that its return has to report
  `written` and `conflicts`, and `EditableProjectContract` asserts it. The apply
  path reads both to tell a refusal from a write, and a result answering neither
  fails in both directions at once: a plan recorded as applied that wrote
  nothing, or a conflict that never reaches the person it was raised for. This is
  a widening of the tier-3 contract, and a format returning
  `dbt_project.ApplyResult` (or anything exposing those two) already satisfies
  it.

- **Reconcile matches the model a format declares, not dbt's spelling of it**
  ([#258]). The `stg_` convention leaked through file contents as well as
  through paths: the `unique` test edit looked for a model named `stg_<table>`
  inside the YAML, so a format that placed its sidecar correctly and named its
  model `orders` was missed one line before the edit was built, silently. The
  model is now read from the file the format chose, which is the same string for
  dbt, whose scaffold path is `models/staging/stg_<table>.yml`. A file declaring
  no matching column entry now says so in `warnings` instead of skipping in
  silence, which was indistinguishable from dex deciding the test was already
  there.

### Fixed

- **The PII firewall decides again without a warehouse connection.** Since 1.6.3,
  `explore query` opened a connection before the guard ran: the object-gap probe
  added with the auto-profiling work took an already-open adapter, and the
  acquisition ahead of it was unguarded. Every query naming a relation therefore
  needed a reachable warehouse before the firewall could refuse anything, so a
  caller holding a profiled cache and no connector got a connector error where
  1.6.2 returned a refusal. That reaches further than an inconvenience: the guard
  reads cached PII flags and needs no warehouse to decide, so gating it on a
  connection turns a policy decision into a connectivity one and closes the
  firewall in exactly the offline environments that cannot bill for a mistake.

  The acquisition is now as tolerant as the use one level below it, where an
  unreadable column signature already "settles nothing" and falls through. A
  failed open settles nothing either. Drift detection is unchanged wherever a
  connection exists, and nothing is swallowed: a statement that passes the guard
  reaches the same opener afterwards and raises there, which is where a caller
  about to run SQL wants to hear it.

- **`explore cluster` refuses from the cache again without a connection.** The
  same probe was added to `cluster` in the same change, in front of the two
  things that command decides from the cache alone: that there is no cache at
  all, and that the named object is not in it. Both refusals sat below the
  acquisition, so both became connector errors. `auto_profile` defaults to
  `true`, which made this the ordinary path rather than an opt-in one, and
  `--no-auto-profile` the only remaining way to reach either refusal offline.
  The same fall-through applies, with the same limit: an object that *is*
  profiled still needs a connection to build its sample, so it reaches the
  opener at the bottom of `cluster` and raises there.

### Fixed

- **A BigQuery profile estimate reserves for an escalation query only where the
  probe could actually issue one, and says how much of itself is reserve**
  ([#299]). Since 1.6.0 the estimate held three per-table 10 MB floors rather
  than two: the value-domain probe added in that release
  ([#203]) took a reserve beside the near-unique and composite ones. The reserve
  scales with object count rather than data size, so on a warehouse of many
  small tables the release moved a 12-object `explore map` estimate by 125.8 MB
  in one step and started refusing a nightly refresh that had run for months.

  Three of the reserves were provably unspendable rather than merely unlikely,
  and are now dropped. A view has no row count (BigQuery reports none, and the
  profiling aggregate's own `COUNT(*)` is read per batch and never written back
  to the object), and all three probes return early without one, so a view held
  three floors no run could ever spend. Nested and repeated columns get no
  approximate distinct in the aggregate batch, and every probe's eligibility
  starts from one, so a table of nothing else can no more escalate than a blob
  column already excluded from the scan; the composite reserve was already
  conditioned on having two columns, but counted columns that can never join a
  pair. And a value domain needs at least one distinct value within a tenth of
  the non-null rows, so no column of a table below ten rows can qualify. The
  thresholds that imply that floor moved next to `ValueDomainSample` so the
  estimator and the probe cannot drift apart. Nothing else was narrowed: the
  reserve is dropped only where a probe's own guard already rules the query out,
  because an estimate that reserves for a query that cannot run is merely loose,
  while one that skips a query that can is the defect [#107] closed.

  That leaves the common case, a warehouse of small flat tables, reserving
  exactly as much as before, which is the second half of this. The confirm
  handshake and the over-ceiling refusal now split the estimate into measured
  dry-run scan and held reserve, in prose and in `reserved_bytes` /
  `reserved_queries`. A refusal previously said only "raise the budget or narrow
  the work" about a number that could be three quarters reserve, leaving the
  operator to reconstruct the split from `.dex/spend.jsonl` afterwards to find
  out whether the estimate grew because the warehouse did or because dex added a
  probe. Over-ceiling refusals reach the connector's own description of the
  estimate for the first time; before this only the confirmation payload did.

## [1.6.3] - 2026-08-10

### Changed

- **`explore query` accepts more than one statement per call** ([#265]). The
  positional was singular while `explore profile`'s beside it was already
  variadic, so N questions cost N invocations, each a fresh process re-resolving
  the connector and reloading the `.dex/` cache. That is the wrong shape for the
  common case, an agent asking a chain of small questions, whose alternative is
  an unfirewalled SQL client that answers six of them in one turn.

  `dex explore query "select ..." "select ..."` now runs both, and
  `--sql-file <path>` reads a larger batch from a file (one statement per line,
  or semicolon-separated; boundaries come from the tokenizer, so a `;` inside a
  string literal or a comment is text rather than a split, and a file whose lines
  cannot be told apart as statements is refused naming the line). A single
  statement returns the envelope it always did, byte for byte, because the two
  doors are one runner rather than two implementations. Two or more return
  `data.results`, one entry per statement carrying the familiar `columns` /
  `types` / `cells` / `row_count` / `truncated` shape plus its own `status`, so a
  refusal on the third statement does not discard the first two. The envelope's
  own status is `error` when any statement failed, with every successful result
  still present, which is how `transform build` already reports a run that failed
  partway.

  The guard does not move. Each statement is parsed, adjudicated, and ledgered on
  its own, statements are never joined into one string, and several statements in
  one argument stay refused exactly as before. On a metered connector the batch is
  priced as a batch: one estimate itemized per statement and per object, one
  `--confirm`, and the objects a whole call needs profiled are scanned once rather
  than once per statement. The per-statement gate and the server-side cap still
  bind on the way out, and the ledger keeps one line per statement, adding
  `batch_index` and `batch_size` so an auditor can see that six statements were
  one authorization event.

  Two bounds come with it, because a call that returns N results is a call that
  can flood agent context, which is what the caps exist to prevent.
  `query.max_payload_bytes` is now the budget for the whole call rather than for
  one statement, spent in statement order with what one leaves unspent available
  to the next (unchanged at 16 KB, and unchanged in effect for a single
  statement), and a new `query.max_statements` (default 10) refuses an oversized
  batch. `query.max_rows` and `query.max_cell_chars` still bound each statement.

- **`explore query` and `explore cluster` profile the object they name instead
  of refusing** ([#209]). The firewall resolves table and column references
  against the `.dex/` cache, because a taint rule over PII flags is only
  computable when the flags exist. That requirement stays. What followed from it
  did not survive contact with use: a query naming an uncached table was sent
  away to run a command whose exact argument dex was already holding, turning a
  one-step question into a three-step ritual, while the alternative in the
  caller's hand (a raw SQL client) has no steps and no firewall at all.

  An object the connection has but the cache cannot adjudicate is now profiled,
  and the statement then runs. Three states qualify: never profiled, inventoried
  without column detail, and profiled against a column signature the warehouse
  has since changed. Age deliberately does not, so a probe never turns into a
  billed re-scan because a day passed.

  The trigger is a live inventory lookup, not just a cache miss, which is what
  makes the dominant real case work. Measured on an agentic dbt benchmark
  (Claude Sonnet 5, 2,356 models), the agent adopted `dex explore` readily and
  still went to a raw `duckdb` client for about half its probes; 11 of 14 and 20
  of 29 of those raw probes targeted relations it had just built with `dbt run`.
  Such a relation is neither profiled nor inventoried, because it is newer than
  the inventory, so keying only on "inventoried but not profiled" would have
  refused the majority of ad-hoc querying.

  Nothing about the guarantee is relaxed. The profile is a full one, same
  detection, same `pii_overrides`, same cache write, so the flags governing the
  query are the flags a deliberate `explore profile` would have produced; the
  spine asserts a cache written this way is indistinguishable from one written
  the deliberate way. On a metered connector the scan is priced, not implied:
  one handshake covers profiling and the statement together, itemized per table,
  and an unconfirmed or over-ceiling call executes nothing. Every result that
  profiled says so in a warning and in `data.profiled_on_demand`, and the query
  ledger records it. Where the guard refuses the query anyway, the profile is
  still saved and the refusal says so, so a corrected query does not pay twice.

  An object the connection does not have is still refused, now with a message
  that says that rather than naming a cache no amount of profiling would fix.
  `--no-auto-profile`, or `auto_profile: false` in `.dex/config.yml`, restores
  the strict prerequisite word for word, and on that path no connection is
  opened to produce the refusal.

  `explore cluster` differs in one place, forced by its shape: its sample
  statement is built from feature columns that come out of the profile, so it
  cannot be priced up front. The profile is priced first and the sample passes
  the mid-command gate, which asks for a larger budget rather than refusing;
  the re-run reuses the saved profile and pays for the sample alone.

  This also closes the `explore query` half of the problem [#134] fixed for
  `explore semantic query --local`, and the two now share their relation
  extraction and their foreign-versus-missing verdict.

- **The three skill descriptions trigger on ticket-shaped prompts, not only on
  conversational questions** ([#267]). The trigger evals were written as
  first-person questions ("what's in my duckdb", "define a revenue metric on top
  of fct_orders"), and one of them encoded a routing rule that does not survive
  the change of register: `explore` listed "Build a staging model for the orders
  table." as a negative. That is a compound request, since you cannot write a
  staging model for a table whose columns and grain you have not inspected, so
  every description tuned against that set learned to route `explore` out of dbt
  authoring, which is most of what a real ticket asks for.

  `explore` now triggers on an unmet precondition rather than on a list of
  phrasings: you are about to write or fix SQL against tables whose columns,
  types, grain or join keys you have not verified in this session. That covers
  dbt authoring and bug-fix work, and it applies mid-task, not only at the start.
  Its sibling disclaimer is scoped to deliverable ownership: explore does not
  author the model, but it is not excluded from the task that ends in one.
  `transform` names bug-fix tickets as in scope and states its value over
  hand-editing the file, which is the real alternative. `maintain` adds
  symptom-first phrasing (a test that started failing with nobody having touched
  the model), which is how drift presents to whoever notices it. The eval sets
  gain ticket-shaped positives and their negatives are re-sorted to genuine
  near-misses: a ticket that already pins the full schema inline, or work local
  to files already in hand. Every pre-existing positive is retained.

  Measured with the `claude` CLI, Sonnet 5, xhigh effort, the skills installed as
  project skills, 3 runs per query: ticket-shaped triggering goes from 7/36 (19%)
  to 15/36 (42%), Fisher one-sided p = 0.036, consistent in direction across two
  replicates. Conversational prompts stay at 100% and negatives stay at 0% in
  both. Full-length benchmark tickets are unaffected, 0% before and after: those
  prompts suppress skill invocation whatever the description says, measured
  across 12 description variants, 5 skill names, explicit instruction, a project
  instruction file, and `append_system_prompt`. No `SKILL.md` body and no engine
  behavior changed.

### Added

- **`transform plan` attributes an edit's row-population change to the change
  that caused it** ([#266]). Planning already validated an edit against the real
  schema: column names, refs, materialization, deletions. It never compared the
  edit's *behaviour* to the behaviour of the model being replaced, so a change to
  which rows enter a model passed silently. The model compiles, the columns are
  right, every value is plausible, and the row population is different from what
  it was. On a fix or refactor ticket that is the failure mode, because the
  caller was asked to change some behaviour and not other behaviour, and nothing
  distinguished the two.

  Measured on an agentic dbt benchmark. A model carried a pre-existing
  `where status != 'CANCELLED'` that the ticket did not mention and the reference
  solution keeps. Profiling correctly reported `status` as unnormalised, 21
  distinct values including `CANCELLED`, `cancelled` and `C`, next to a
  clean-looking `is_cancelled` boolean, so the caller substituted
  `where not is_cancelled`. That is defensible engineering and wrong in this
  warehouse, where the two columns are mutually inconsistent: 158 rows match the
  string, 26 the boolean, 19 both. The two changes the ticket asked for netted
  -1 row. The one predicate swap nobody asked for accounted for +8, and the task
  failed on the row count alone with every other assertion passing. Three further
  runs of the same ticket reached the same wrong count by a different route,
  widening the customer universe with an added `LEFT JOIN`.

  A bare "the row count changed" warning does not help here, because that ticket
  *requires* two row-population changes. Only per-change attribution separates a
  requested change from a silent side effect, so that is what plan now reports
  under `data.row_attribution`: each `WHERE`, `HAVING` and `QUALIFY` predicate,
  each join added, removed or retyped, each swapped driving relation, and each
  `DISTINCT` or `GROUP BY` change, named and measured by applying it alone to the
  prior model and counting. Column expressions, aliases, casts and ordering
  produce nothing, by construction rather than by filtering, because they cannot
  change which rows enter a model and reporting them would bury the signal under
  an ordinary refactor. The whole-edit net is measured on the authored model and
  reported alongside, never summed from the parts, and when the two disagree
  `interacts` says so rather than letting a reader total the column and trust a
  number the warehouse would not produce.

  A warning, never a refusal. Changing the filter is sometimes exactly the job.
  What matters is that it is visible and quantified while the caller can still
  act on it, which is before `transform apply`.

  Naming a change is static and opens no connection, so it always runs.
  Measuring one is a `COUNT` aggregate over relations the model already reads,
  which is free on DuckDB and spend everywhere else, so the split is explicit:
  counting runs unasked on a free connector, and on BigQuery, Snowflake,
  Databricks, Redshift and Postgres it runs only under `--attribute-rows`,
  priced through the ordinary estimate and `--confirm --budget` handshake. A
  metered `transform plan` that does not ask for it behaves exactly as it did
  before, down to the envelope and down to not opening a connection.
  `--no-attribute-rows` turns counting off anywhere.

  Nothing about the guarantees is relaxed. The plan is built and stored before
  any of this runs, so a failure to attribute can never prevent a plan from
  existing, and planning still writes nothing into the dbt project. Every
  statement is one `SELECT COUNT(*)` cleared by the query firewall, so the
  model's parents must be profiled and the PII policy applies; a count projects
  no column, so a model filtering on a flagged column is still attributable and
  no value crosses the envelope. Nothing is materialized, no relation is created,
  and neither version of the model is built. A change that cannot be isolated or
  measured reports `attributed: false` and names why: macro-generated SQL, a
  jinja statement block, a CTE renamed so no prior scope can be paired with it, a
  relation the cache cannot place, or a counterfactual that is not valid alone
  because it depends on something else in the same edit. Authoring a model that
  does not exist yet produces no findings and opens nothing. The two caps that
  bound the work, six changes per model and five models per plan, are stated in a
  warning whenever they bind, because a capped run that said nothing about the
  cap would read as full coverage.

- **The conformance suite reaches the content a format declares, not just its
  shape** ([#259]). Three assertions, each covering a way a format can pass the
  existing suite while being wrong in a way that costs a real check.

  `DeclaringProjectContract` gains two optional hooks.
  `a_project_declaring_a_composite_key()` reaches `declared_composite_keys`, which
  is a separate field from `declared_keys` and which nothing in the suite touched
  before; it asks for more than two columns, because a format that special-cases the
  pair passes a two-column fixture and fails a four-column one. A truncated
  composite key does not read as a missing declaration, it reads as a narrower grain
  that is simply wrong, which is what makes it worth its own assertion.
  `a_project_declaring_a_join_with_differently_named_sides()` covers the case
  `test_a_declared_join_carries_both_sides` structurally cannot: if a fixture names
  both ends of a join the same, an implementation that copies the source column onto
  the target satisfies it exactly. The contract refuses a mirrored fixture here.

  `SemanticProjectContract` is new, and it closes the largest hole.
  `MaintainProjectContract` asserts that an empty project yields an empty semantic
  layer and never looks at a populated one, so a format that reads every dimension
  and measure name and drops the physical column behind each passed the whole suite.
  `SemanticModelDef` keys every field to a column and the drift detector skips any
  field whose column is `None`, so a layer mapped entirely to `None` validates,
  serializes, and compares clean forever: the check does not fail, it never runs, and
  a dropped warehouse column that should raise `dangling_reference` at high severity
  raises nothing. The absence is indistinguishable from agreement.

  `SemanticProjectContract` asserts tier 2 before anything else, against the project
  its own hook returns. `semantic_layer` is a tier-2 member, so a format mixing the
  contract in beside `ExploreProjectContract` would otherwise fail with
  `AttributeError: no attribute 'semantic_layer'`, naming the missing attribute
  rather than the tier it belongs to. Checking the hook's project rather than
  `make_project()` keeps the mixin dependent only on the one fixture it declares.

  All three are opt-in, and the two on `DeclaringProjectContract` skip with a message
  naming what goes unchecked rather than silently: an existing implementer's green
  suite must not turn red on an upgrade, and a format may genuinely have no
  multi-column grain to express. `DbtProject` implements all three in
  `tests/adapters/test_project_parity.py`, so the shipped format is held to them too.

### Fixed

- **A dev-target refusal no longer mixes path separators mid-sentence on
  Windows.** The message names the config file beside the profile it disagrees
  with, and the first half is built from a literal (`.dex/config.yml`) while the
  second took the platform separator, so a Windows reader got
  `.dex/config.yml and analytics\profiles.yml`. Both halves are repo-relative
  labels a reader matches against paths written in configuration rather than
  paths anything opens, so both now use forward slashes. The assertion that
  covers it was passing on CI and failing on a Windows checkout, which is the
  other half of the same bug.

## [1.6.2] - 2026-08-09

### Added

- **`explore profile` flags a declared type that contradicts the column's
  content** ([#204]). Profiling reported a column's declared type and
  nothing about whether the content agreed with it, so a raw source table
  (mostly string-typed columns, the landing-zone/CDC norm) went through
  silently even when a `VARCHAR` column held nothing but epoch timestamps:
  `data_quality` came back empty, and the caller only found out by hand,
  the one place the PII policy and query firewall do not apply.

  Three shapes are now detected, each measured as a fraction inside the
  aggregate scan the engine already runs, at zero extra cost: a string
  column whose values are dates/timestamps in a fixed format (ISO, or
  `%m/%d/%Y` / `%d/%m/%Y` with or without a time part), an integer-or-string
  column whose values are unix epochs (seconds vs. milliseconds, each with
  an implied calendar-date range), and a string column whose values are all
  numeric (and whether every value fits an integer). Where the day/month
  order of a slash-separated date genuinely can't be told apart from the
  data (neither component ever exceeds 12), the note says so rather than
  guessing; where one component does exceed 12 somewhere, that's a logical
  proof of the order, not a coin flip, and the note names the exact format.

  A column is eligible only with no PII flag at all, at any confidence,
  the same rule `is_min_max_safe` and the value-domain check already use.
  Only fractions, format/unit names, and (for epoch) a calendar date
  translated from an aggregate MIN/MAX ever leave the engine, never the
  underlying value. Implemented across every connector (DuckDB, BigQuery,
  Snowflake, Databricks, Redshift, Postgres), reusing the same
  fraction-inside-a-measuring-aggregate mechanism `explore profile` already
  uses for PII value-shape evidence.

### Fixed

- Expired BigQuery credentials now report a retryable prerequisite instead of
  an internal error.
  
### Changed

- `explore semantic query` accepts metrics positionally after the explicit `query`
  mode ([#253]), matching the other `explore` verbs. The repeatable `--metric`
  flag remains supported for existing callers, and both forms can be combined.

- **Declining tier 3 is a question about the artifact an edit lands in, not about
  where the project came from.** `EditableProject`, `references/project.md` and
  `CONTRIBUTING.md` all stated the decline as an absolute: a project reduced from a
  running graph cannot receive an edit. That is right about the reduction and wrong
  as a general rule, and the two come apart more often than the graph example
  suggests. An asset graph carries neither column names nor join keys, so a format
  over one reads its declared keys, joins and semantics from somewhere else, and that
  somewhere is usually a hand-authored file that nothing regenerates. Those files are
  a real source of truth and they are the shape `reconcile` already proposes edits
  to, so a format holding one may reach tier 3 for that channel while still refusing
  to author a model. Deciding from "this project is graph-derived" alone declines a
  tier the format could honestly serve. No behavior changes; the guidance does.
  
- `references/canonical-model.md`'s extension-seam section described a single
  `ProjectAdapter` protocol with `load()` and `write_edits()` as the live seam. That
  protocol is superseded, unreferenced, and satisfies no tier, so a format written
  against it is refused as "not a project", and this is the document a reader reaches
  before writing one. It now describes the three tiers and points at
  `references/project.md`.

## [1.6.1] - 2026-08-09

### Fixed

- **The tier-3 write path can carry the two things that make it safe** ([#241],
  [#242]). `EditableProject.write_edits` declared one argument while the behavior it
  governs depends on two more. `confirmed` had nowhere to go, so anything routed
  through the tier would refuse every apply that met a conflict and could never
  override one, and an implementation written against the published signature had no
  way to receive it at all. That is the parameter the human-edit conflict handshake
  turns on: every target is re-hashed against the content it was planned against, and
  a file whose hash moved is someone's work, not a stale line to overwrite. The
  project directory was resolved from engine configuration rather than from the plan
  being applied, and a plan records its own directory relative to the repository root
  precisely because that is what survives the repository moving, so the two can name
  different projects with nothing to say so: the edits would land in whichever
  project the engine happened to be configured for, hash-checked against that
  project's files.

  The member is now `write_edits(edits, project_dir, *, confirmed=False)`.
  `DbtProject` passes both through, and a directory the caller names wins over the
  one the instance was built with. Passing none keeps the configured pin, which is
  what a caller holding engine configuration and no plan has always had.

  No shipped path changes behavior, because nothing in the distribution called the
  tier: `transform apply` calls the module-level `dbt_project.write_edits`, which
  always resolved both correctly, and `reconcile` reads the tier only to decide
  whether it may author an edit at all. That is the argument for fixing the signature
  now rather than after someone builds on it. `runtime_checkable` checks only that a
  method exists, so a third-party implementation of the one-argument shape keeps
  satisfying `isinstance` and fails at the call.

- **The conformance suite reaches tier 3** ([#241]). `EditableProjectContract` is the
  class the suite did not have, and it asserts the behavioral half no shape check can
  see: an unconfirmed write leaves a target someone else changed alone, and a
  confirmed one goes through. The two are a pair on purpose, since a `write_edits`
  that never writes satisfies the first by itself. Its one hook raises rather than
  defaulting to a skip, unlike `make_unreadable_project`, because the excuse does not
  carry over. A format may genuinely have no unparseable state, but a format that
  reached tier 3 writes into a source of truth a human can also edit, so the case
  where the human got there first exists for every one of them.
- **A corrupt drift baseline is a prerequisite failure, not a bad request**
  ([#243]). `load_snapshot` raises on a document it cannot parse, and pydantic's
  `ValidationError` subclasses `ValueError`, so the refusal fell through to the
  CLI catch-all and was classified as a *request* error. The operator was told
  they had made a bad request when the fix is `maintain snapshot`, which is
  exactly the retry-versus-stop distinction `PrerequisiteError` exists to carry.
  The engine now catches `ValueError` out of the load, so a third-party backend
  that deserializes its own rows is covered too, and `references/storage.md` and
  the `Store` protocol both name that as the contract rather than leaving it to
  be inferred from what the shipped backends happen to raise.

- **A baseline from an unknown schema version is detected at all** ([#243]).
  `Snapshot.schema_version` was stamped on every write and read by nothing, so a
  document from a schema this engine does not understand was handed to the
  detectors as though it were current. That is the worse of the two states,
  because it is not an error: it is a drift report measured against a shape the
  engine misread. `SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS` is the set that gives the
  field a meaning, and the policy is refuse rather than migrate, written down
  next to the set: a baseline is cheap to regenerate, a migration function per
  version has to be right about a document nobody has read in a while, and a
  wrongly migrated baseline is worse than an absent one because drift measured
  against it looks like a result.

  A set rather than the `<` comparison the query firewall uses on
  `CACHE_SCHEMA_VERSION`, because the two documents differ: an old cache has a
  degraded reading and the firewall adds a hint, while a baseline has no
  degraded reading, only a wrong one. The check runs on a parsed `Snapshot`, so
  it names a version for a document today's model still validates and refuses a
  future one that also changed shape as a parse failure instead, with the same
  remedy and no version named. Both messages say so. `DRIFT_SCHEMA_VERSION` is
  deliberately left without the same gate, and the reasoning now sits next to
  the constant.

- **`explore semantic query --local` no longer refuses a relation it has simply
  never profiled** ([#134]). The relation pre-check resolved the rendered metric
  SQL against `.dex/cache.json` and refused anything it could not find there. That
  file records what has been *profiled*, which is a different question from what
  exists, so a model `transform build` had created minutes earlier was refused
  until `explore profile` was run on it: the build-then-validate loop cost a
  profiling pass in the middle, and the refusal blamed a compiled-namespace
  mismatch it had never measured, sending the reader to `dbt parse` for a cache
  miss.

  The authority is now the connection itself. The cache stays as a free fast path
  and can only clear a relation, never condemn one; anything it cannot resolve is
  resolved against the live inventory, the same listing `explore profile` already
  resolves its arguments against, and that listing is only read when the cache
  came up short. A repo that never ran `explore map` gains the guard rather than
  skipping it, since the check no longer needs a cache to have something to check
  against.

  A refusal is now scoped to what the listing can settle, and says which of two
  things went wrong. A relation in a database this connection does not carry is
  the compiled-elsewhere mismatch and is refused as one. A relation missing from a
  schema the listing did cover is a model not built into this target, and says
  that instead. A relation in an unlisted schema of a connected database is not
  refused at all: the dataset allowlist is narrower than the dbt project, dex never
  looked there, and the old check would have refused a legitimate query on the
  strength of a question it never asked.

  Querying a relation with no profile does cost something real, just not access:
  the PII request-gate loses its value evidence and falls back to the name
  heuristic. That is now disclosed on the result, naming the relations and
  `explore profile`, rather than the screening quietly weakening. The obvious
  shortcut, writing the manifest's relations into the cache, is deliberately not
  taken: a cached column with no PII flag reads as "profiled and cleared", so
  registering unprofiled columns would switch the name heuristic off on exactly
  the fresh relation that most needs it.

  Two smaller defects fell out of the same rewrite. CTE names in the rendered SQL
  were treated as physical relations, so a MetricFlow subquery alias that failed to
  resolve was refused as a foreign table. And the SELECT-only assertion now runs
  before the pre-check rather than after, because the pre-check can introspect the
  connection and a statement should be proven read-only before anything else
  touches it.

- **The hosted backend discloses name-only PII screening too** ([#134]). Fixing the
  local side first made the asymmetry visible: local now says when its PII evidence
  was missing, while the hosted gate fell back to the name heuristic silently in two
  cases. A dimension the layer carries no `config.meta` for was screened by name
  with nothing said, and a dimension-metadata call that failed outright degraded
  *every* ref to the heuristic while `_meta_lookup` swallowed the error into a
  lookup that answered None for everything. Both are now reported on the result, and
  reported separately, because a layer that answered and knows nothing wants
  `meta: {pii: true}` on the dimension in the dbt project while a call that never
  answered wants retrying. The gate itself is unchanged; what changes is that the
  weaker screening stops passing for the stronger one.

### Added

- **`BaselineUnreadableError`**, exported from the package root ([#243]). A
  `PrerequisiteError`, distinct from `NoBaselineError` because "you never took a
  baseline" and "the baseline you have is unreadable" are different facts about
  a deployment and only one of them suggests something went wrong, so a host can
  page on the second without paging on the first. It carries `schema_version`:
  the stored version when the document parsed and this engine does not read that
  version, and `None` when it did not parse at all. Those are different
  operational events (a deployment rolled forward or back, versus an integrity
  problem) and the attribute is what separates them without matching on message
  prose.

### Changed

- **A refusal naming `maintain snapshot` now says what running it costs**
  ([#243]). The command is free on every connector and cannot really fail, which
  is what makes "just re-snapshot" sound costless. A replacement pins current
  state as known-good, so drift accumulated since the last readable baseline is
  absorbed and never reported on any axis. A baseline newer than the engine
  reading it is also told to upgrade dex first: dex advises committing
  `.dex/snapshot.json` like a lockfile, so that state is usually a colleague on
  a newer dex, and replacing the baseline resolves it by overwriting one they
  can still read.

- **`explore semantic query` accepts comma-separated name lists** ([#135]).
  `--group-by a,b` failed, on the local backend as an unresolvable MetricFlow
  format and on the hosted backend as an invalid semantic-layer name, and only the
  repeated flag worked. A comma-joined list is the natural first guess, a common
  CLI convention, and already what `explore profile` and
  `explore cluster --features` accept. `--metric`, `--group-by`, and `--order-by`
  now take either spelling and mix them freely; `--where` deliberately does not
  split, because a Jinja filter clause carries commas of its own. Normalization
  happens on the query object rather than in the CLI, so both backends and a
  library caller building the query directly get it from one place. The
  empty-metric guard moved to after normalization for the same reason:
  `--metric ,` is now refused identically on both backends, where before local had
  its own guard and hosted would have asked dbt Cloud for no metrics at all.

## [1.6.0] - 2026-08-08

### Added

- **A project format can be named in configuration, and `maintain` reads it**
  ([#171]). The project seam had three tiers, a conformance suite and one
  implementation, and no way to reach any of it: there was no configuration key
  naming a format and no constructor argument to inject one, so a second format
  was readable in principle and unreachable in practice. `.dex/config.yml` now
  takes a `project:` block with `format:` and `options:`, resolved through the
  same open registry `cache.backend` uses (a shipped name, a dotted
  `mypkg.projects:my_project` path, or a name registered under the
  `exmergo_dex_core.projects` entry-point group), with shipped names always
  winning so installing a package can never silently redirect which models a repo
  is reasoned about. `--project-format` overrides it for one run and leaves
  `options` behind when it names a different format, because options are not
  namespaced by format.

  Both doors, deliberately, because the two halves serve different hosts.
  `DexEngine(project_format=...)` is for a host running dex in its own process
  and holding a graph it built; it always wins over configuration. A name in a
  committed file is the only door open to a host that reaches dex as a
  subprocess, which is the deployment shape that asked for this, and shipping
  only the constructor argument would have repeated the gap storage had to close
  afterwards.

  Construction is a separate contract (`ProjectContext`, `ProjectFactory`) rather
  than members on the tiers, which is what keeps a class with the right methods a
  project, with no base class and no registration step. `ProjectContext` carries
  a nullable `repo_root`, a nullable `project_dir`, and verbatim `options`: a dbt
  project is keyed by a directory, one reduced from a running graph by nothing at
  all, and a hosted one by service coordinates, so a context shaped around the
  only format that exists would have left the other two unbuildable. `options`
  are the format's to define and the format's to validate, and refusing one you
  cannot honor is part of the contract, because a silently dropped setting is
  indistinguishable from a working one until dex is reading a different project
  than the configuration named.

  dex builds a project per command and never holds one it built. A project is an
  artifact `transform apply` and `transform build` rewrite, so an instance held
  across commands would serve a later command the project as it was before the
  write, and a drift report computed against a stale project is wrong rather than
  merely slow. An instance a host hands in is held, because its freshness is the
  host's to know. Construction therefore has to be cheap, which is stated on the
  contract.

  `maintain snapshot`, `schema`, `semantic` and `check` now read their two
  snapshot layers through `MaintainProject` instead of loading a dbt project
  directly, so a format that is not a dbt project can be a drift baseline through
  a supported path rather than by a host hand-building a `Snapshot`. `reconcile`
  stays outside tier 2 on the record: it wants the project's file surface rather
  than a layer, and widening tier 2 to carry a bag of file paths and file contents
  would make it a tier no format without files could reach.

  `DbtProject` memoizes its loaded view for the life of the instance, because the
  two layer accessors each need it and three of the four commands need both, so
  routing without the memo would have cost a second full walk of the model and
  macro trees plus a second parse of a routinely multi-megabyte `manifest.json`.

- **`maintain reconcile` asks the project whether it may be written to** ([#171]).
  A format that does not implement `EditableProject` gets every finding back as an
  advisory proposal, with no edits, no diffs and no stored plan, and a warning
  naming the format and the tier it declined. The findings are still surfaced:
  declining the write tier removes dex's authority to author an edit, not an
  operator's need to see the drift.

  This was previously true by accident. Reconcile's two mechanical write paths
  gate on the `models/staging/stg_<table>.*` scaffold convention and fail closed,
  so a generated tree was safe exactly as long as its own directory naming
  happened not to collide, and a format whose layers used that vocabulary would
  have been written into. The consumer who built the second format pinned that
  invariant with a test in their own repository, which is the wrong side of the
  boundary for an invariant this one owes. The convention checks stay as a second
  line: the declaration replaces the coincidence, not the check that made the
  coincidence survivable. Asserted in the safety spine, paired with the dbt format
  taking the mechanical path through identical fixtures so a regression that broke
  reconcile outright cannot pass by doing nothing.

  A second gate sits behind the first for the case that does not exist yet: a
  format that implements the write tier but is not one dex can author edits for
  (they are dbt artifacts, a staging model and its schema YAML) also degrades to
  advisory, with its own message, rather than reaching a dbt-shaped code path.

- **`ProjectError`, the format-neutral refusal** ([#171]). `maintain`'s layer
  reads catch it, because the format on the other side of the seam is whatever
  configuration named and catching the dbt format's own error there would let a
  second format's failure through to a traceback. `DbtProjectError` is now a
  subclass, so every existing catch and every existing consumer keeps working.

- **`ProjectFactoryContract` in the shipped conformance suite** ([#171]). The
  construction half, mixed in front of the tier contract, so "the suite is green"
  means a format is correct **and** constructable: it checks that a factory builds
  the tier it declares and that an option the format cannot honor is refused by
  name rather than accepted and dropped. `[project-conformance]` still needs only
  pytest, now held by a packaging test that installs the wheel and asserts no
  dialect engine came with it, which both `pyproject.toml` and
  `references/project.md` promised and nothing checked. A second packaging test
  builds an out-of-tree format against the published wheel alone and runs the
  shipped contract against it, and a third registers one under the entry-point
  group across two installed wheels, which is the only honest way to test a group
  that exists only as installed-distribution metadata.

- **`explore profile` reports the value domain of a low-cardinality non-PII
  column** ([#203]). `ColumnProfile.min_value`/`max_value` are suppressed for
  every string column, PII or not, because a string extreme is itself a raw
  value. On a raw source table (the norm: mostly string-typed columns), a
  caller learned `env_tier` had 4 distinct values and had no way to learn
  what they were, short of a raw SQL client, exactly the one place the PII
  policy and query firewall do not apply.

  A column now reports its `value_domain` (distinct values by frequency,
  capped, with an `elided` count when the cap binds) when it carries no PII
  flag at all, at any confidence, its distinct count clears both an absolute
  cap (25) and a row-relative fraction (10% of non-null rows, so a tiny
  table's near-key column does not qualify on the absolute count alone), and
  it is not a candidate key (single-column or a proven composite member). A
  flagged column reports no domain at any confidence or cardinality, full
  stop; detection, confidence, and the block threshold are unchanged.

  Eligibility is decided from the approximate pre-scan distinct count (cost
  control: an obviously-too-wide column is never even queried), but the
  reported domain is built from the exact count the new probe itself
  returns: when the approximation under-estimated and the true count is
  still within the fraction bar, the result is capped with an honest
  `elided` count rather than dropped; only a true count that breaks the
  fraction bar (a near-key the approximation missed) is dropped entirely.

  New adapter capability (`value_domain_counts`), implemented across every
  connector (DuckDB, BigQuery, Snowflake, Databricks, Redshift, Postgres),
  matching the existing `exact_distinct_counts`/`distinct_combination_counts`
  precedent. Every metered connector spends it only inside the
  already-confirmed budget, floored like every other optional escalation,
  and degrades to reporting no domain (plus a table note) rather than
  self-escalating when the remaining budget can't cover it. The reported
  order is re-sorted by the engine rather than trusted from the adapter, since
  not every dialect's array-aggregate reliably preserves an inner subquery's
  `ORDER BY` once collected into one value. Redshift's implementation reads
  back multiple tagged rows instead of one struct-shaped row (its
  semi-structured `SUPER` type is treated as degraded elsewhere in that
  adapter already), trading the column's native value type for a text cast
  that lets heterogeneous columns batch into one `UNION ALL` statement.
- **CLI**: resolve unambiguous bare subcommands and suggest alternatives when the name is ambiguous ([#236]).

- **transform init**: allow initializing into the current directory ([#235]).

- **`notes` on both maintain snapshot layers** ([#193]). `TransformLayer` and
  `SemanticLayer` now carry `notes: list[str]`, matching the one
  `ProjectDefinitions` has carried all along, and the four `maintain` commands
  fold them into their warnings. Without it a project format producing a layer
  that is faithful but narrower than a dbt project's had nowhere in the return
  value to say so, and kept those caveats beside the bridge instead, where no
  caller reading the snapshot ever saw them. That gap is what made the optional
  `path` below only half a fix: a reader seeing no provenance still could not
  tell "dex failed to record it" from "this format has no files", and the reason
  is a property of the format rather than of the finding. A `file_count` of zero
  beside a dozen models is the same problem one layer up.

  Notes are collected from every layer a command read, baseline and current, then
  deduplicated. Both sides, because the two provenance payloads read different
  ones: `dangling_source` compares against the baseline's declared sources while
  `definition_changed` reads the current project, so surfacing one side would
  leave the other axis's limits unexplained. In practice the same format produces
  both and says the same thing, which is what the deduplication is for. They are
  reported at detection time as well as when a baseline is pinned, because a host
  re-runs detection far more often than it re-pins.

  Informational by design, and the boundary is worth stating because the next ask
  will test it: no detector reads a note, notes take no part in any comparison so
  a changed note is never drift, and dex does not branch on one. Anything dex has
  to *decide* from belongs in a tier, which is checkable, rather than in prose the
  engine would have to trust. That is the same reason the tiers exist instead of a
  `writeback` flag.

- **The project conformance contract asserts that a format's layers can be a
  baseline** ([#193]). `MaintainProjectContract` gains one assertion: the two
  layers survive a JSON round trip inside a `Snapshot`. That is precisely what
  reaching tier 2 buys, since a store serializes the baseline and a later command
  loads it back to diff against, and nothing checked it. The check is a real
  serialization rather than a copy because that is where a value a format chose
  can be accepted in Python and rejected on the way back, and the failure would
  otherwise surface on the run after the one that caused it. No test in this
  repository had ever round-tripped a populated layer through JSON: the storage
  conformance fixture builds its snapshot with both layers unset, and the
  in-memory backend copies rather than serializing. The contract still needs only
  pytest. In-repo it now also runs against a pathless format, because the shipped
  dbt format always has paths and would never exercise the freedom below.

### Fixed

- **A malformed `dbt_project.yml` is now a refusal that names the file, not a
  traceback** ([#171]). `load` parsed the project file with `yaml.safe_load` and
  let the parser error escape, and `yaml.YAMLError` descends from `Exception`
  rather than `ValueError`, so it went straight past every caller's handler: all
  four `maintain` detection commands caught what looked like a complete pair and
  did not catch this. `definitions()` had been patched to compensate at its own
  call site, which fixed the explore path and left the rest. The wrap now happens
  in `load` itself, so `write_edits` (which loads before it writes) is covered by
  the same fix, and `definitions()`'s local workaround is gone.

- **The project seam finds a project in a subdirectory** ([#171]).
  `DbtProject.load()` resolved to `project_dir or repo_root`, running no discovery,
  while `definitions()` on the same object searched the repo root and its immediate
  children. So the two tiers of one project disagreed about which project they were
  reading in every repo that keeps its dbt project one directory down: tier 1 found
  it and tier 2 raised "no dbt_project.yml". Nothing had hit it because `load()` had
  no production caller until `maintain` was routed through the tier. The result is
  also resolved to an absolute path now, because the view's root reaches the plan
  store, which records a directory relative to the repo root and re-resolves it at
  apply time.

- **A `key_lost_uniqueness` finding with no scaffolded YAML to extend now says so**
  ([#171]). `reconcile` emitted the proposal and skipped the test edit silently, so
  a reader saw a proposal with no edit and no way to tell whether dex had declined
  or failed. The sibling path for the model SQL had always emitted a reason.

- **`transform plan` accepts a line-broken top-level dbt `ref()`** ([#195]).
  Placeholder-only Jinja lines remain intact after the model's first `SELECT` or
  `WITH`, while standalone config headers before the query are still removed.

- **transform dev-target preflight compares resolved DuckDB paths** ([#234]).
  Relative and absolute spellings of the same warehouse file (e.g. `warehouse.duckdb`
  vs `./warehouse.duckdb`) are no longer treated as configuration drift.

- **A project format with no files no longer has to invent provenance**
  ([#193]). `SourceTable`, `SemanticModelDef` and `MetricDef` each required a
  `path` with no default, so a format whose sources are declared in configuration
  and whose semantic models and metrics are objects in a running graph had nothing
  to supply and shipped the empty string. All three are now `str | None`.

  The cost of the required field was never a broken read. Every consumer of those
  three values is a provenance string in a finding payload, `declared_in` on
  `dangling_source` and `path` on `definition_changed`, and dex opens neither. It
  was that a `high` severity finding handed an analyst a file to go and check
  which, for a pathless format, would not be there. That is the argument
  `SemanticModelDef`'s own docstring already makes one field over, where a computed
  expression maps to `None` because guessing columns out of expressions would turn
  every refactor into a false dangling-ref finding.

  The empty string was worse than a fabricated path in one specific way, and this
  is why the change matters beyond the format that reported it: `""` was an
  undocumented sentinel. A format author reading `path: str` had no way to tell
  that the empty string was the sanctioned answer rather than a bug, so the next
  implementer picks `"n/a"`, or a synthetic path that reads exactly like a real
  one. `str | None = None` puts the answer in the signature, which is the same move
  as a declinable tier over a capability flag: the declaration and the enforcement
  become the same object.

  Both payloads now **omit** the key rather than reporting a null. A null-valued
  provenance key forces every reader to branch, and both branches fall back to the
  identifier the finding already carries, while an absent key lets a
  `.get(default)` do that on its own. Omission also cannot regress an existing
  consumer, because the shipped dbt format always has a path and never produces
  one; a null would be a new value shape in a key that is already there.

  `SNAPSHOT_SCHEMA_VERSION` is deliberately unchanged. Widening a field is
  backward compatible on read, so every existing baseline loads untouched, and the
  only break is in the downgrade direction: an older engine reading a snapshot
  that contains a null path. Such a snapshot can only have been written by a format
  that older engine could not have served anyway.

- **A crowded low-cardinality dimension no longer pushes the true grain out
  of the composite-key probe** ([#168]). `_probe_composite_keys` ranks
  candidate 2-column keys by smallest distinct-count product and probes only
  the top few, because each probe is a real two-column `DISTINCT` scan. When
  one dimension column happened to pair cheaply with several other columns,
  every one of those pairs ranked ahead of the true grain purely because they
  shared that same attractive anchor, even though they were really the same
  hypothesis ("does this dimension have *a* partner?") tried with different
  filler. The true grain, which can legitimately score worse on raw product,
  never got probed, and a wrong (or no) grain was recorded instead, so
  `maintain grain` went on monitoring the wrong composite indefinitely.

  The cap (`_COMPOSITE_PAIR_CAP`) is raised from 3 to 5 for headroom, and a
  pair that shares a column with an already-kept pair is now dropped as a
  near-duplicate when its product is within `_COMPOSITE_REDUNDANCY_RATIO`
  (3.0x) of the kept pair's: the same idea tried with interchangeable
  filler, not a genuinely different candidate. A pair whose product diverges
  meaningfully still gets its own slot even if it reuses a column, which is
  what lets the true grain through. Each additional slot is still a real
  scan, but the batch stays one statement, and a metered adapter that cannot
  cover the wider batch within the confirmed budget already degrades to
  "grain unknown" via `distinct_combination_counts`'s existing contract, so
  this does not bypass cost guards.

## [1.5.2] - 2026-08-05

### Added

- **`explore diagram`: the cached map as a Mermaid ER diagram** ([#189]).
  Serializes what `explore map` already learned (objects, keys, grain, joins,
  PII flags) into an `erDiagram` under `data.mermaid`, with an `entities` legend
  mapping each entity name back to its fully-qualified identifier. It is a pure
  function of the exploration cache, so it opens no connection, needs no
  credential, and cannot spend: free on every connector, and re-runnable while
  shaping a diagram. Also exported as `render_er_mermaid` for a Python host that
  already holds a cache.

  **The rule this establishes, because a renderer invites the next one:** dex
  may serialize structure it has already computed into a text format, and dex
  never renders data values into a visual encoding. A schema graph is structure;
  a chart of null fractions is a picture of the data, which is a different
  product's job. `references/methodology.md` states it, and it is what admits
  `erDiagram` while ruling out `pie` and `xychart`.

  The cardinality rules are the substance. Mermaid demands a glyph on every edge
  and a relationship record carries no cardinality, so a naive renderer invents
  one, and a diagram is believed more readily than the JSON behind it. The
  parent side claims "exactly one" only when the parent key is proven **and** the
  join was declared or measured with no orphans; it degrades to "zero or one"
  when uniqueness is proven but nothing measured the overlap, and to "zero or
  many" when uniqueness was never established. Declared joins draw solid,
  inferred dotted, and the label carries the kind, the confidence, and the
  orphan fraction, so an unverified guess says so on its face.

  Selection follows the rest of explore: the default draws profiled objects that
  participate in a join with their grain, key, join, and PII-flagged columns,
  `--full` widens to every eligible object and column, an entity cap binds in
  both modes, and every elision is counted in `notes`. No column value reaches a
  diagram (the cached min and max are never read) and PII renders as category and
  confidence, asserted in the safety spine because a diagram is the most
  shareable artifact dex produces. Rendering is deterministic, so a regenerated
  file diffs cleanly. dex writes no file: the text comes back in the envelope and
  where it lands is the caller's decision.

  **No Mermaid dependency, and an advisory `mermaid-syntax` CI job instead.** The
  renderer is stdlib plus dex's own cache types. Every Python Mermaid package was
  considered and none fits: the string builders replace none of the actual work
  (the cardinality derivation, the key and PII marks), the image renderers POST
  the diagram to a third-party host, which is disqualifying for a tool whose
  premise is that your data does not leave the machine, and the one parser binding
  requires Node installed anyway while sitting at 0.0.4 on a deprecated Mermaid
  API. But the compatibility contract is real (it is with a parser in someone
  else's tool), and the repo rule is that such a contract gets a test running
  outside this repository, so CI now renders a fixture corpus from the engine and
  parses each case with the genuine `mermaid` package from npm. The corpus is
  generated rather than committed so it cannot drift from what dex emits, and the
  dump fails if it stops covering every cardinality glyph the policy can produce.

  That job immediately corrected two assumptions in the first draft's own
  comments: a dotted entity name and a `NUMERIC(10,2)` type both parse fine in
  Mermaid 11, while angle-bracket types, spaces in a type name, leading digits, and
  embedded quotes genuinely break the attribute grammar. The identifier
  normalization is unchanged (short entity names are a legibility choice and the
  sanitizer answers the four real failures); the comments explaining it are now
  accurate rather than plausible.

  The entity legend crosses the boundary as a list of records rather than an
  object keyed by entity name. Keying it by name would have handed the warehouse
  the power to fail the boundary check, since the envelope sanitizer matches key
  names against secret-like substrings and a table called `access_tokens` is an
  ordinary thing to own. A spine assertion now states that as a rule for every
  future payload, not just this one.

- **The project seam is tiered, and load-bearing** ([#171]). `ProjectAdapter` had
  exactly one reference in the distribution, its own `class` statement, and
  `DbtProject` was never constructed anywhere, tests included, while every
  project-reading consumer went to `dbt_project` directly. It is now three nested
  protocols in `adapters/project.py`:
  `ExploreProject` (`definitions()`), `MaintainProject` (adding
  `transform_layer()` and `semantic_layer()`), and `EditableProject` (adding
  `write_edits()`), with `tier_of()` reporting the highest tier an object
  satisfies. `DbtProject` implements all three by delegating to the functions
  that already existed, and explore's one project read now goes through it, so
  the seam carries a real read path instead of describing one.

  Tier 2 is two methods rather than one returning a union, because
  `maintain.snapshot` already exposes exactly those two and `maintain.commands`
  already calls them; a union would have to be unpacked at every call site.
  Declining `EditableProject` is a supported answer: a project reduced from a
  running graph cannot receive an edit, and a tier is checkable where a
  `writeback: no` flag would be a claim the engine has to trust.

- **A conformance contract for project formats** ([#171]).
  `exmergo_dex_core.adapters.conformance` ships the seam's rules as assertions, so
  a format outside this distribution runs them in its own suite, the way
  `storage.conformance` already does for backends. Install
  `exmergo-dex-core[project-conformance]`, which needs only pytest: nothing in the
  contract reaches the dialect engine, and a packaging test keeps it that way.
  `references/project.md` covers the tiers and what the construction contract
  still leaves open.

### Fixed

- **`definitions()` no longer raises on a project file that is not valid YAML**
  ([#171]). Its docstring promises that no project, an ambiguous choice, or an
  unreadable project yields the empty view and never an exception, and explore
  depends on that: exploration runs against warehouses with no project at all. But
  `load` parses `dbt_project.yml` with `yaml.safe_load`, so a malformed project
  file arrived as `yaml.YAMLError` while only `DbtProjectError` was caught, and
  `explore --use-project` raised out of a read that is meant to degrade. The three
  profile readers in the same module already pair the two exceptions; this is that
  pairing on the read path. Found by the first run of the new conformance suite
  against the shipped format.

## [1.5.1] - 2026-08-03

### Fixed

- **`budget.session_ceiling` now binds under concurrency** ([#159]). The cost
  gate read the day's spend once, when it was built, and every ceiling decision
  for the life of that gate derived from that one reading. Two billed commands
  overlapping in time were therefore admitted against the same headroom. Nothing
  looked wrong afterwards: every ledger entry was well-formed and true, and only
  the aggregate was over budget.

  Re-verified live at 1.5.0 on BigQuery before this was scoped. A sequential
  pair refused exactly as designed; the same pair issued concurrently both ran,
  and the ledger finished **15.3% over** a seeded `session_ceiling`. Two further
  findings came out of that run. Inspecting the executed jobs showed the
  **server-side backstop was raced too**: each command's first statement carried
  the whole daily ceiling as its `maximum_bytes_billed`, so the warehouse-side
  bound on the pair was twice the ceiling. And `data.spend.session_spent_today`
  **under-reported**, because each command added its own spend to a stale
  reading, so two concurrent commands reporting 25.2 MB and 21.0 MB had in fact
  spent 46.1 MB between them.

  The fix is not a fresher read, which is the shape the defect first suggests: a
  read followed by a decision leaves a window in which two commands read the
  same number and both decide yes, however recent the number is. An admitted
  command now **books its estimate against the day's headroom before it runs**
  and releases the unspent part when it settles, both inside a lock the store
  provides. A refusal books nothing, so the unconfirmed handshake that begins
  every billed command stays a pure read. `transform build` reserves too, which
  matters most there: dbt executes the statements, so nothing reached the ledger
  until the run finished and a build's headroom looked free for as long as it
  ran.

  The server-side cap is bounded by the booking as well as by the ceiling, which
  is what closes the warehouse-side half. Two commands admitted together now
  carry caps that sum to at most the ceiling, verified on the live jobs, where
  before both carried the whole of it. A command whose estimate drifts past what
  it booked is re-admitted against a live reading rather than spending into
  headroom another command holds, so drift is still allowed to use budget that
  is genuinely free and no longer able to use budget that is not.

  Ledger entries gain an `entry` kind (`reservation`, `settlement`, `release`)
  and a `reservation_id`. A release is negative, so **a day that has finished
  sums to actual spend exactly as before**, and no consumer summing settled
  spend sees a different number; a day with commands still running sums to
  actual spend plus the headroom they hold, which is the number a concurrent
  command has to see. `spend_since` is unchanged, so every storage backend
  written before this keeps working untouched.

  A process killed outright cannot release, and its reservation then stands
  until the UTC rollover. That is deliberate and it is the safe direction for a
  spend guard. Every softer exit releases: the settlement funnel, the engine
  rebuilding a gate, and engine shutdown, which the CLI calls from a `finally`.

### Added

- **`SpendLock`, an optional storage capability** ([#159]). A store that
  implements `spend_lock` lets dex make the spend admission atomic. Both shipped
  backends implement it, so the CLI and the default library path are safe by
  default rather than safe by documentation: the filesystem backend takes an
  advisory lock on `.dex/spend.lock` (plus a per-path in-process lock, since a
  POSIX lock belongs to the open file description and would not keep two threads
  apart), and the memory backend takes a re-entrant lock.

  It sits beside the tiers rather than inside them, and a backend without one
  still runs: dex reserves regardless, which narrows the race from the duration
  of a warehouse query to the microseconds around the ledger read, and **every
  billed command warns that the cumulative ceiling is advisory on that
  backend**. A warning rather than a refusal, matching the call already made for
  a `session_ceiling` nobody set.

  This reverses a decision recorded on the protocol, which said it would not
  grow a member for atomicity because an optional member no implementer can rely
  on is worse than a stated bound. That holds for a member dex would use
  silently; it does not hold for one dex detects and reports, because a caller
  is then never told a ceiling bound when it did not.

  `SpendLockContract` ships in the conformance suite alongside the tier
  contracts. It checks that the lock excludes, that it is re-entrant for one
  holder, and that it is scoped to the ledger rather than to the backend, the
  last being the failure a single-tenant test cannot see: a global mutex passes
  the first two and serializes every tenant in a deployment.

## [1.5.0] - 2026-08-01

### Added

- **A machine-readable `reason` on every error envelope, alongside `status`**
  ([#170]). #155 gave every deliberate refusal a typed exception a library
  consumer can catch, but a host driving the CLI still only ever saw
  `status: error` and a prose string: `OverCeilingError` and a BigQuery
  connection fault arrived in the identical shape. A host mapping the
  envelope onto its own automation had to pattern-match error text to tell a
  policy refusal from a transient fault, and got it wrong in the field: a
  `connection refused` blip scored the same as a real policy violation and
  was treated as a permanent stop rather than something to retry.

  `reason` is one of seven values (`guard`, `prerequisite`, `connection`,
  `configuration`, `request`, `execution_failure`, `internal`), derived
  automatically from the caught exception's class, never invented per call
  site: `guard` covers a cost/PII/firewall/safety policy declining
  (`OverCeilingError`, `QueryRefusedError`, a production-target refusal);
  `prerequisite` covers a named setup command that needs to run first, then
  retry (`CacheRequiredError`, `NoBaselineError`, a missing optional extra);
  `connection` covers an unreachable warehouse; `configuration` covers the
  engine or repo being wired without something it needs; `request` covers
  bad input to this specific call; `execution_failure` covers an operation
  that ran (a `dbt build`) and failed partway; `internal` is reserved for
  whatever is not a deliberate dex refusal at all. `reason` is `null` outside
  `status: error`, same discipline as `cost.paradigm`'s null default (#162):
  an envelope that was not a refusal makes no claim about why.

  The prose messages are unchanged and stay the primary explanation for a
  human; `reason` is an addition for a host that wants to branch on retry
  semantics without regex-matching a string this project should stay free to
  reword.

  Classification itself is deliberately two-tiered: a small, always-available
  set of families resolves without importing anything connector-specific,
  and only a broader set (which pulls in sqlglot, scikit-learn, and the dbt
  reader transitively) is attempted after. Reason: classifying a missing-extra
  refusal is exactly the moment those imports are least likely to succeed,
  and a `ModuleNotFoundError` while classifying an error must not crash the
  process reporting it. A packaging test against a real isolated wheel
  install with no connector extra pins this end to end.

- **A project can declare a composite grain via `unique_combination_of_columns`**
  ([#169]). `DeclaredKey.column` was a single string, so a project could only
  ever declare that ONE column is unique, never that a table's real key is the
  COMBINATION of several. This wasn't merely insufficient: on a genuinely
  composite-grained table, declaring one member column (the only thing the old
  format allowed) made dex hold it as a permanent contradiction, and a
  semantic model's declared primary entity could unconditionally override a
  correctly-measured composite grain with a wrong single column. Measured
  evidence from the report: 13 declared keys across a reporting layer moved 0
  of 12 elected grains; the channel only ever reached tables that already had
  a correctly-measured single-column grain.

  A new `DeclaredCompositeKey` reads dbt's own `unique_combination_of_columns`
  test (both the dbt-core 1.9+ built-in and the `dbt_utils` macro compile to
  the same stripped-namespace test name) from the compiled manifest and from
  raw schema YAML's model-level `tests:`/`data_tests:` block, with no new
  dex-specific schema. A resolved, column-existence-checked declared composite
  now wins over a measured or heuristic grain, *unless* the current grain is
  already a measurement-proven single column, in which case the proven single
  stays and a note records that a composite was also declared. Because the
  declared composite lands in `Dataset.grain` as a multi-column list, it flows
  through `maintain grain`'s existing combination-check path automatically,
  never the single-column path, so it cannot reproduce the false
  `key_lost_uniqueness` failure mode the old single-column declaration could.

- **A billed command with no cumulative ceiling now warns** ([#165]).
  `budget.ceiling` is refused when missing, because nothing runs unbudgeted, but
  `budget.session_ceiling` was simply absent and silent: `effective_ceiling()`
  returns the tighter of the two bounds and `None` only when *neither* is set,
  so a config with `ceiling` and no `session_ceiling` ran every billed command
  with no daily cap and nothing said so. From outside, an unset cumulative cap
  and one that bound look identical.

  The warning rides the confirm handshake (where a caller is choosing a budget)
  and the settled result (where they are looking at what it cost). It stays a
  warning rather than a refusal deliberately: refusing would break every project
  that never set one.

  It also names the compounding half. Config is read from
  `<repo_root>/.dex/config.yml` and does not inherit, so a second repo root
  starts with no daily cap and a `budget:` block written in one root is invisible
  to the other. Config inheritance is **not** implemented here; the warning
  makes its absence visible from inside the root that lacks the ceiling.

### Fixed

- **A partially-profiled baseline no longer reports every unprofiled column as
  newly added** ([#150], [#161]). `maintain snapshot` pinned the exploration
  cache on a presence test where a validity test was needed, and both remaining
  ways a *present* cache can be invalid flowed through it.

  **Too thin.** Past 50 objects `explore map` profiles the top 25 by rank and
  enters the rest as metadata alone. The baseline pinned that without inspecting
  completeness, and because an object with no cached columns had an empty column
  set, the next `maintain check` reported every column of every unprofiled object
  as `column_added`. Measured on one warehouse: 204 objects cached, 46 with
  column detail, **1,548 false `column_added`**, which made a fresh baseline four
  times noisier than the week-stale one it replaced.

  The fix is the encoding, not a filter: **an empty column list in a baseline
  means *unknown*, not *empty*.** Every warehouse object has columns, so holding
  none for one of them records an absence of evidence, never evidence of absence.
  The schema axis now compares no columns for such an object, and says which
  objects and how many rather than going quiet, since an axis that could not
  compare must not look like one that compared and found nothing. Table-level
  findings are unaffected, because identity needs no profile. `maintain snapshot`
  warns at pin time and reports `column_detail_count` beside `dataset_count`, so
  a host automating the accept can gate on coverage structurally.

  **Too old.** The warehouse side was pinned from any usable cache with no
  freshness test, and the staleness warning that would have flagged it compared
  *write times*, so re-pinning made the baseline the newer file and the warning
  vanished while its contents were still that same old cache. The signal
  disappeared exactly when it was most needed, right after an operator was told
  their accept succeeded. Freshness is now judged on the capture time recorded in
  the baseline, so a re-pin cannot silence it, and the threshold is the existing
  `profile_freshness_hours` rather than a new setting.

  Also fixed: dex's own staleness warning recommended `maintain snapshot`, which
  on a warehouse past the rank cutoff is the path that produces the thin
  baseline. It now names `explore map --full` too. The cheap path and the correct
  path were opposites, and the guidance pointed at the cheap one.

- **`transform build` now reports `data.spend`** ([#166]). `stamp_spend` had no
  call site in `transform/`, so `data.spend` was present for explore and
  maintain and absent for builds while the ledger received the entry either way.
  Any consumer summing settled spend from envelopes counted every build as free.

  The fix is not the missing `stamp_spend` call it looks like: a build settles
  outside the cost gate entirely, because dbt executes the statements and
  `record_billed` never fires, so the gate's own total is zero for the run. The
  spend is now assembled where the billed figure already reaches the ledger, in
  the same shape and under the same keys every other command uses
  (`bytes_billed` or `seconds_billed`, plus `session_spent_today`). A failed
  build reports it too, since dbt bills for the statements it ran before it
  stopped, and that number is what sizes the re-run.
- **`explore map` no longer resurrects a relation deleted from the warehouse**
  ([#149]). Carry-forward unions back any prior cached profile this run "did
  not examine," correct when that means outside a narrower `--scope`/
  `--dataset` (issue #111), but the same test also fired when an object was
  simply dropped between two maps: the prior profile came back with its
  original `profiled_at`, `maintain snapshot` pinned the ghost as a real
  dataset, and the next `maintain check` reported it as a high-severity
  `table_dropped` finding for something the operator deliberately removed.
  With `orphan_relation` (#146) shipped, this actively worked against dex's
  own remediation loop: classify an orphan, drop it, re-map, and the re-map
  resurrected exactly what was just cleaned up.

  Neither the cache nor any adapter records what scope built a prior run, so
  "not examined" could not tell "out of scope" from "gone" apart. The fix
  derives the schema/dataset namespaces this run's inventory actually
  observed; an unexamined prior identifier is carried forward only when its
  own namespace was never observed (genuinely out of scope, so #111 still
  holds), and dropped, not carried, when the namespace was observed but the
  object itself is missing from it. `explore map`'s envelope now reports a
  `dropped_count` and a warning naming what was dropped. `explore
  relationships` shares the same carry-forward function and gets the fix for
  free; `explore profile` is unaffected, since neither does a full inventory
  scan wide enough to know what "observed" means.

  Known gap: if an entire schema is emptied out (every object in it dropped,
  not just a few), it still looks identical to "never in scope" and
  resurrects; narrower than the reported repro (a handful of relations gone
  from otherwise-live schemas) and left for a future fix.
- **A refusal no longer reports a metered connector as free** ([#162]). An
  over-ceiling refusal on BigQuery returned an envelope whose `cost.paradigm`
  said `free_local` while the error prose beside it correctly said
  `(bytes_scanned)`. `free_local` is a positive claim that the connector bills
  nothing, so a host branching on the structured field to ask "was this refusal
  about money?" was told no, and a host that trusted the structured field over
  the prose (the right instinct) got the wrong answer.

  **This is a visible change to the envelope contract**, in three parts:

  - `cost.paradigm` is now nullable, and `null` is what a command reports when
    nothing selected a connector. It is no longer possible for an envelope to
    claim `free_local` by omission.
  - `cost.paradigm` names **the connector the command ran against**, not what
    the command happened to cost. A repo-only command such as `transform plans`
    in a BigQuery-configured project now reports `bytes_scanned` where it used
    to report `free_local`. To ask whether a command actually spent anything,
    read `data.spend` and `cost.estimate`, not the paradigm.
  - A refusal now carries the whole cost block. An over-ceiling refusal, a
    confirmed-but-unbudgeted refusal, and a mid-run budget exhaustion all report
    the estimate and the ceiling that bound them alongside the paradigm, so the
    two numbers the error prose names are readable as structured fields.

  `free_local` consequently means DuckDB and nothing else.

## [1.4.3] - 2026-07-28

### Added

- **A storage backend dex does not ship can be selected from configuration**
  ([#157]). `.dex/config.yml` gains a `cache` block, and it is the schema change
  worth reading first:

  ```yaml
  cache:
    backend: mypkg.stores:my_store
    options:
      tenant: acme
  ```

  `backend` defaults to `filesystem`, so a repo that configures nothing behaves
  exactly as it did before the setting existed, and `options` reaches the selected
  backend's factory verbatim. `--cache-backend` overrides the name for one run,
  the way `--connector` overrides the configured connector. **Credentials never
  belong in `options`**: this file is committed, so a backend needing one reads it
  at runtime the way `connect.py` does.

  It is an **open registry, not a closed enum**, which is the part that would have
  been expensive to get wrong: a closed set of shipped names would make out-of-tree
  backends library-only permanently, and opening it later would be a config-schema
  change with a deprecation attached. Three kinds of name resolve, in order: a
  shipped name (`filesystem`), a dotted `mypkg.stores:my_store` path, or a name an
  installed distribution registered under the `exmergo_dex_core.stores`
  entry-point group. A shipped name always wins over a registration, so installing
  a package can never silently move where an existing repo's state lands.

  Before this, a contributor could implement a backend, watch the shipped
  conformance suite go green, and then discover the only way to use it was to stop
  using the CLI. `DexEngine.from_repo` now builds whatever the configuration names
  instead of hardcoding the filesystem backend; an explicitly passed `store=` still
  wins over both, since a caller holding an instance has already made the decision.

  **`memory` is deliberately not selectable.** Each CLI command runs as its own
  process, so a `MemoryStore` would drop the cache between `explore map` and
  `explore query`, and the second command would refuse with "run `explore map`
  first" having just run it. That reads as a broken tool rather than a chosen
  backend, so it refuses by explaining the process boundary. It remains the default
  for a library caller, where one process holds the engine.

  Every failure refuses with a `ConfigurationError` naming the fix: an unknown name
  lists what exists and both open forms, a dotted path that will not import points
  at the environment, a name resolving to something uncallable says so, and a
  factory that builds something which is not a store names the members it lacks.
  The tier check is on the constructed store rather than on the factory, because a
  callable protocol can only verify that `__call__` exists.

- **A storage backend can now say how it is constructed, not just how it behaves**
  ([#156]). #144 made the seam implementable: the tiered `Store` protocol, the
  shipped conformance suite, `py.typed`. What it left undecided was what happens
  between "something names a backend" and "the engine holds a store", and the
  shapes disagree: `FilesystemStore` is built from a repo root, `MemoryStore` from
  nothing, and a backend serving several end users from a tenant id with no
  repository anywhere in the picture. There is no single call that satisfies all
  three, so the contract had to be chosen.

  Construction is now its own small contract, deliberately separate from `Store`.
  A `StoreContext` carries a `repo_root` (`None` when there is no repository) and
  an `options` mapping of the backend's own non-secret coordinates, passed through
  verbatim; a `StoreFactory` is anything callable that turns one into a store. A
  plain function, a class whose `__init__` takes the context, and a classmethod
  all qualify, so a backend is constructable in whatever shape it already has.
  `FilesystemStore.from_context` and `MemoryStore.from_context` are the shipped
  reference implementations, one path-shaped and one that needs nothing.

  **`Store` stays purely structural.** Putting a construction obligation on the
  protocol would have cost the property that makes this seam cheap to implement,
  that a class with the right methods is a store, with no base class to inherit
  and no registration step. A host that builds its own store and passes it to the
  engine is untouched by any of this.

  **Construction is checkable, so the conformance suite's promise stays whole.**
  `StoreFactoryContract` composes with the contract for your tier and routes
  `make_store` through your own factory, so every behavioral and isolation
  assertion then runs against stores built the way dex builds them. "The suite is
  green" therefore still means a backend is correct *and* constructable, rather
  than quietly meaning only the first. The packaging test that installs the wheel
  in an environment with no access to this source tree now builds its backend
  through a factory and a context carrying no repo root, because a construction
  contract that only works from inside this repo has not been tested.

  **No secret ever reaches a `StoreContext`.** `.dex/config.yml` is committed, so
  a password, key, token, or connection string among the options would be a
  credential in version control. A backend reads its credential from the
  environment at construction, exactly as the connection and semantic-layer seams
  already do, or a host with per-request credentials skips the contract and hands
  the engine a store it built itself.

  Both shipped backends refuse an option they would otherwise have ignored, and
  `FilesystemStore.from_context` refuses a context with no repo root rather than
  falling back to the working directory, which would write one project's
  exploration cache into wherever the process happened to start. Accepted-and-
  ignored is worse than rejected: the caller believes a setting took effect and
  nothing in the output says otherwise.

  `references/storage.md` documents the contract, both shapes a factory can take,
  and the two rejected alternatives: always passing a `repo_root`, which cannot
  construct a tenant-keyed backend at all, and requiring a `from_config`
  classmethod, which puts the obligation back on the protocol.
  
- **`maintain check` accepts the same object scope as its focused detectors**
  ([#115]). The paid grain and cardinality axes always estimated and billed for
  every configured dataset, with no way to narrow them; a session focused on one
  environment's marts saw its estimate dominated by dozens of irrelevant raw
  tables, so the whole paid sweep was declined and the layer under active change
  got no grain coverage at all. `maintain check <objects>` now resolves the same
  scope `maintain schema`/`volume`/`grain`/`semantic` already accept, narrowing
  every axis, including the two paid ones, to what was actually asked for.


### Fixed

- **`explore cluster` reported `dropped_null_rows: 0` while its own sample SQL
  was silently dropping rows** ([#160]). `build_sample_sql` puts an
  `IS NOT NULL` predicate for every feature column into the sample query
  itself, so rows with any null feature are filtered by the warehouse and
  never reach Python; the reported count only ever saw rows that arrived, so it
  could count a non-numeric coercion failure but never a null, structurally.
  One production run silently clustered 92% of a table (the missing 8% shared
  a single null feature column) with no note or warning. `explore cluster` now
  runs a companion count query, over the same table and the same sample scope
  as the fetch, that measures exactly what the null filter excludes; a nonzero
  count gets a notes entry attributing it to the responsible feature column(s)
  (`"visits: 20"`, not a bare number) and flags that `total_rows` is
  cache-derived, a different moment than this live count. The clustering
  engine's own count (rows that arrived but failed float coercion, which is
  what the old field actually ever measured) is renamed
  `dropped_non_numeric_rows` so the two are never conflated again.

  **Cost note**: on a billed connector, `explore cluster`'s estimate roughly
  doubles, since two queries now price into it instead of one; each still
  scans only the feature columns over the same sample scope, so the added cost
  is the same order of magnitude as the sample fetch itself, not a full-table
  scan.
- **Low-cardinality enumerations (weekday names, month names, status codes) no
  longer keep a blocking name-only PII flag** ([#167]). A string column matching
  the generic `*_name` pattern (`day_name`, `month_name`) starts at 0.6
  confidence, above the query firewall's 0.5 blocking threshold; value-shape
  profiling can already de-rate a name-only flag when the values are visibly an
  all-caps reference vocabulary or long multi-token labels, but a closed set of
  single-token Title Case values (`Monday`, `January`) matched neither rule, so
  a conventional date dimension's weekday/month columns stayed blocked on every
  fresh re-profile. Cardinality is now its own corroborating signal: a column
  whose distinct count is small both in absolute terms and as a fraction of
  non-null rows de-rates the same way the existing shape rules do. The fraction
  half is the guard on the guard, verbatim from the report: a genuinely small
  table of distinct people has a low absolute distinct count but a *high*
  fraction (most rows are their own distinct value), so it is not cleared by
  this rule, and a person-shaped distribution still corroborates as a real name
  before cardinality is ever considered. The flag itself is never removed,
  consistent with every other shape rule; only where it lands relative to the
  blocking threshold.

- **`maintain snapshot` told every host to commit a file it may not have**
  ([#157]). The hint was a fixed string: "commit `.dex/snapshot.json` like a
  lockfile". A backend that keeps the baseline as a row or a document has no such
  file, so the advice named something that does not exist, while the
  `snapshot_path` beside it correctly reported that backend's own locator. The
  half that holds everywhere, re-pinning after each known-good build, is now what
  a backend dex does not ship gets; the git half is added only when the baseline
  really is a file in the repo. Nothing changes for the filesystem backend.
  
- **`maintain semantic`'s paid cardinality scan now actually narrows on scope,
  not just its reported findings** ([#115]). `cardinality_plan` built
  its scan over every semantic model's categorical dimensions regardless of the
  requested object scope; only the findings returned to the caller were filtered
  afterward, so a scoped run still paid for the unscoped one. The scope (an
  identifier, column, dimension, or semantic model name, the same vocabulary the
  reported findings already matched against) now filters before estimation and
  execution, so a narrower run is priced and billed for less.

- **The shipped conformance suite could not be run by two of the backends it was
  written for** ([#174]). Both defects were in how the suite is packaged and how it
  drives a backend, not in the storage contract, so nothing changes about what a
  store owes its callers. Both were reported by an implementer running a full-tier,
  tenant-keyed backend against 1.4.2 from outside this repository, and both surfaced
  as assertion failures attributed to that backend rather than as anything naming
  the suite.

  `[storage-conformance]` shipped only pytest, while the ten plan assertions build a
  `TransformPlan`, which reaches the SQL guard and so the dialect engine. Anyone
  implementing the full `Store` tier got ten failures on a clean install. The extra
  now self-references `[sql]`, the same treatment every connector extra already had.
  The explore tier still installs and runs with no dialect engine, and a packaging
  test now holds that line rather than leaving it to `a_plan`'s lazy import alone.

  The suite also drove all 34 assertions through one key and never reset, so a
  backend where two instances built from one key see the same state, which is the
  defining property of every durable backend, inherited the previous assertion's
  writes and failed nine of them. Every assertion now gets its own key, unique to
  the run, so a durable backend passes unmodified with no reset hook and no fixture
  of its own. A backend that resets on every call is unaffected: it receives
  different strings and nothing else changes. `make_store` now documents what the
  suite guarantees about key reuse and, just as importantly, what it does not
  require, since the old contract was silent in both directions.

  Neither gap was visible in-repo, because every backend the contract had ever run
  against reset itself. There is now an in-repo backend that does not, and the
  out-of-tree packaging test exercises the full tier instead of only the explore
  tier.

## [1.4.2] - 2026-07-28

### Changed

- **Every refusal dex raises deliberately is catchable as one type** ([#144]).
  The CLI renders refusals into an error envelope behind a catch-all, so it never
  needed a hierarchy; a library consumer cannot do that, and catching `Exception`
  at an API boundary swallows real bugs alongside deliberate refusals. All of
  them now descend from `DexError`, with `ConfigurationError` for an engine built
  without something it needs and `RequestError` for a call that named something
  unusable. `NoConnectorSelectedError`, `RepoRootRequiredError`, and
  `StoreRequiredError` replace the bare `ValueError`s that the public API raised
  for the three refusals a host hits most.

  **Nothing breaks for an existing consumer.** Both families also inherit
  `ValueError`, which is what those refusals raised before they were typed, so
  code written against the previous API keeps catching what it caught.

  Two families name the distinctions a host actually branches on.
  **`PrerequisiteError`** covers refusals where the engine is fine, the call is
  fine, and some state does not exist yet that a named command creates:
  `CacheRequiredError` and `NoBaselineError`. It is the one family a caller can
  resolve automatically, by running the command the message names and retrying.
  **`ConnectorError`** covers a warehouse connection that could not be
  established, so a host writes one `except` instead of importing a name per
  connector. `CredentialDiscoveryError` is deliberately outside it: a credential
  that was never configured will not appear on a retry.

  **Eleven refusals that were typed but not importable are now exported**:
  `PrerequisiteError`, `CacheRequiredError`, `NoBaselineError`, `ConnectorError`,
  `CredentialDiscoveryError`, `ScopeError`, `ClusterError`,
  `ClusterDependencyError`, `DialectDependencyError`, `PlanError`, and
  `PlanNotFoundError`. Being a distinct class is not enough on its own: with no
  importable name, a consumer branches by matching on message prose, and prose is
  not an interface anyone owes stability on, so rewording an error silently
  changes which branch a caller takes. `PlanNotFoundError` is the sharpest case,
  because `Store.load_plan` is documented as raising it and a third-party backend
  could not satisfy that contract without importing from a private module. A test
  now asserts every refusal reachable from the public API is importable, with an
  explicit internal set, so the next one added forces a decision.

  `SemanticBackendError` and `SemanticQueryRefusedError` are now exported from the
  package root. They are the documented catch for the hosted semantic-layer path
  and previously required importing from `exmergo_dex_core.explore.semantic`, a
  module layout that was never public surface.

### Added

- **The storage seam is a public extension point: a shipped conformance suite, a
  tiered protocol, and a typed package** ([#144]). `.dex/` state has lived behind
  a `Store` protocol since the storage seam landed, but the seam was only usable
  by someone willing to read the engine's source and infer several contracts that
  existed nowhere but its tests. It is now implementable from what is published.

  The protocol is three nested tiers, so a backend implements what its host
  actually uses instead of stubbing what it does not. `ExploreStore` is six
  members (the exploration cache, the two ledgers, locators) and covers a host
  that explores, profiles, and queries; `MaintainStore` adds the reconcile
  baseline and the drift report; `Store` adds the five transform plan members and
  is unchanged in shape, so existing annotations and backends keep working. The
  transform surface is the one place the widest tier is required, and it now
  refuses an explore-only store by naming the tier and the missing members rather
  than failing on a missing attribute several frames down.

  `exmergo_dex_core.storage.conformance` ships the contract as an executable
  suite. A backend outside this distribution installs `[storage-conformance]`, subclasses
  the class matching its tier, supplies a `make_store(key)` factory, and runs
  every assertion dex holds its own backends to, isolation across keys included.
  A packaging test proves this end to end: it builds the wheel, installs it in an
  environment with no access to this source tree, writes a backend there against
  the published protocol alone, and runs the shipped suite at it.

  The package now ships a `py.typed` marker. The seam is enforced entirely by
  structural typing, so without it a downstream type checker treated the whole
  package as untyped and verified nothing about a candidate backend.

  Six behavioral contracts that previously existed only inside the test tree are
  written onto the protocol members they govern: documents do not alias the
  caller's object in either direction, `save_cache` stamps the caller's object as
  well as the stored copy, documents round-trip as pydantic models, a corrupt
  document raises while a corrupt ledger line is skipped, a stored
  `schema_version` is not the store's to police, and the ledger read-then-write is
  not atomic at the protocol level (the session ceiling binds exactly under
  serialized commands, and the overshoot under concurrency is bounded by the sum
  of the concurrent estimates). `save_cache` is now explicitly a whole-document
  atomic write: cache membership decides what a query may name, so a backend with
  a document size cap chunks internally rather than getting a per-dataset seam
  that would let a reader observe half a cache.

  A seventh contract, reported from the field: **the spend ledger is scoped to the
  store instance**, so store granularity is ceiling granularity. One principal
  spanning two stores has two independent session ceilings and nothing bounds
  their sum. The existing docstring was specific about `field` and `connector`
  keeping paradigms apart, which read as the complete set of scoping rules, and
  the store axis was the one it omitted. It errs permissive and nothing warns, so
  a host federating state per user should key stores exactly as it keys
  principals.

  Every assertion in the shipped contract now carries a message naming the rule it
  enforces. In-repo a bare comparison was fine because a failure sent you to the
  source; as the artifact an outside implementer debugs against, the assertion
  text is the documentation. The no-aliasing and clock-stamping rules matter most
  there, since both fail silently and late and present as data corruption rather
  than as a protocol violation.

  New reference page `references/storage.md` covers the tiers, those contracts,
  which calls need nothing on the filesystem, and how a backend is selected.

### Fixed

- **`explore query` docs now say row-major, matching what `cells` actually
  returns** ([#152]). The `explore` skill and command contract described
  `query` results as columnar, but `cells` is a list of rows; a square-ish
  result set could be silently misread with no error. Docs updated to say
  row-major across `explore query` and `explore semantic query`; no behavior
  change.

## [1.4.1] - 2026-07-26

### Added

- **`maintain check` classifies orphaned warehouse relations** ([#146]). A model
  that is renamed or removed leaves its old relation behind in the warehouse, since
  dbt never drops it, so the leftover table was either invisible to drift detection
  or misreported as an unrelated finding. A new `orphan_relation` finding fires when
  a relation was model-backed or source-backed at the last snapshot, no longer is,
  and is still present in the warehouse. `maintain reconcile` proposes the matching
  `DROP TABLE` as an advisory statement for a human to run, never executing it, and
  `explore map --use-project` down-ranks and badges orphans so they stop surfacing
  as top objects. Detection and advice only: the drop itself stays manual.

### Changed

- **The hosted semantic layer is a genuinely standalone install: no warehouse
  client, no dbt-core, no SQL parser.** `[semantic-api]` used to require a dialect
  engine it could never use, because dbt Cloud renders and executes the query
  server-side and dex never sees a statement to validate. The coupling was one
  float: the PII block threshold lived in the query firewall, so reading it pulled
  in a SQL parser. The threshold now lives with the guards' shared policy, where
  every surface that gates on PII can read it without paying for a parser, and the
  `explore semantic` handlers moved out of the explore command module (which
  imports the firewall for the commands that do parse SQL) into the semantic
  package. `DexEngine.semantic_list` and `semantic_query` route there too, so a
  host serving metric queries with a `SemanticSource` and nothing on the filesystem
  needs only this extra, which is what the documentation already promised.

  A command that does parse SQL, run on an install that named no connector, now
  refuses and names the extra to install. There is deliberately no weaker fallback
  check: a query dex cannot parse is a query it cannot promise is read-only, so
  refusing is the only safe answer. `explore semantic list --local`, documented as
  a read-view needing no extra, works on a bare install for the first time.

### Fixed

- **Extras no longer under-declare what the code imports, and the sqlglot bound no
  longer lags what the code needs.** sqlglot was pinned inside each of the six
  connector extras, so any install that picked no connector failed on an import the
  metadata never promised: `[semantic-api]` could not import the hosted dbt Cloud
  backend at all, and `[cluster]` alone and a bare install failed the same way. The
  CLI caught the `ModuleNotFoundError` and reported it inside an error envelope, so
  it read as a broken environment rather than a packaging bug. Compounding it, the
  declared floor was `>=25` while the firewall's unnest allowlist referenced
  expression classes that only exist from 28.6 (`exp.JSONKeys`), so an environment
  whose resolver settled on an older sqlglot satisfied the metadata and then failed
  on an `AttributeError` at import.

  sqlglot is now declared exactly once, in a `[sql]` extra that every extra
  reaching a warehouse self-references, and bounded at both ends: `>=28.6,<31`.
  There is a ceiling because the firewall matches expression classes by name at
  module scope and sqlglot majors have already broken this code twice (the `Union`
  to `SetOperation` and `from` to `from_` renames both needed accommodating), so an
  open bound let a future release break every new install on something no test here
  could anticipate. Two guards keep the pair honest: a packaging test installs the
  wheel at exactly the declared floor and imports the guards, and a new advisory
  `sqlglot-canary` CI job runs the guards and the safety spine against the newest
  sqlglot on every push, so a breaking release surfaces on our side first and
  raising the ceiling is a deliberate act taken on evidence.

- **`[all]` now installs every optional capability, not just every connector.**
  The extra covered the six connectors and stopped there, so an install documented
  as everything silently omitted both semantic-layer backends (`[semantic]`,
  `[semantic-api]`) and clustering (`[cluster]`), and a user who asked for all of
  it still got failures telling them to install an extra they had already named. It
  self-references the other extras, so their requirement lists stay defined once,
  and a packaging test now asserts the reference list covers every declared extra
  except `dev` (contributor tooling, not a capability), then installs it and imports
  every client, dbt adapter, and semantic backend to prove they co-resolve. `[all]`
  is correspondingly the heaviest install available; the light default and the
  `[duckdb]` on-ramp are unchanged.

- **Windows path separators no longer break model-name parsing** ([#146]). The
  project file index keyed its entries with OS-native separators, while every
  consumer of those keys splits on `/`: the transform layer's model-name parsing,
  scaffolded model paths, and the relation names the orphan classification above
  depends on. On Windows they all quietly found nothing rather than failing loudly.
  Keys are now posix-separated regardless of platform.

## [1.4.0] - 2026-07-26

### Added

- **A public Python API: `from exmergo_dex_core import DexEngine`** ([#138]). The
  engine had no library contract, so consuming it from another Python project
  meant fabricating argparse namespaces or shelling out and parsing stdout JSON,
  and doing either materialized a `.dex/` directory in the host project as an
  unrequested side effect. `DexEngine` owns a connection, a configuration, and a
  store, and exposes one method per subcommand:

  ```python
  from exmergo_dex_core import DexEngine

  with DexEngine(connector="duckdb", path="shop.duckdb") as eng:
      mapped = eng.map()
      rows = eng.query("select status, count(*) from orders group by status")
  ```

  Methods return domain objects and result records carrying the counts, notes,
  warnings, and diffs that explain them; the stdout envelope stays at the CLI
  boundary. The default store keeps state in the process, so importing the
  package writes nothing; `DexEngine.from_repo(repo_root)` opts in to a project on
  disk. A `DexConfig` can be passed directly, with no `.dex/config.yml` present
  anywhere, and an engine given one reads no config file at all, so a process
  serving more than one principal cannot inherit a stray config from its
  filesystem. Confirmation and budget refusals become exceptions
  (`ConfirmationRequiredError` carrying the estimate and the payload needed to
  re-issue, `OverCeilingError`, `CeilingRequiredError`), except for the
  two-phase commands, where the ask rides back on the result alongside the work
  already paid for. `DexConfig`, `DexCache`, `Dataset`, `Snapshot`, `Store`,
  `MemoryStore`, and `FilesystemStore` are exported alongside it.

  The CLI is now the API's first consumer rather than a parallel
  implementation: it parses arguments, builds an engine, and wraps the result.
  User-visible CLI behavior is unchanged.

- **A host can supply the warehouse connection: `ConnectionSource`** ([#142]).
  Credentials were resolved only from process-ambient state (Application Default
  Credentials, `~/.databrickscfg`, `connections.toml`, the `PG*` environment, the
  AWS credential chain). That is exactly right for a CLI one person runs, and it
  is why dex needs no credential configuration of its own, but ambient is
  process-wide: a container serving several end users could only reach the
  warehouse under one shared identity, so per-end-user access control was not
  expressible whatever it did with the store or the config. `DexEngine` now takes
  a `connection=`, and the connector's own discovery is skipped:

  ```python
  from exmergo_dex_core import ConnectionSource, DexEngine

  with DexEngine(
      connector="snowflake",
      config=cfg,
      store=store,
      connection=ConnectionSource(connect=lambda: user_conn),
  ) as eng:
      eng.inventory()
  ```

  It carries a zero-argument factory rather than a live connection, so a free
  metadata command never opens a billed session; on Databricks it carries the
  Unity Catalog client alongside it, because metadata and billed SQL are two
  different doors there. On BigQuery it carries a credential, whose principal
  class dex derives from the credential itself rather than taking the host's word
  for it, so `capabilities()` stays truthful about what the process is connected
  as. Supported on all five warehouse connectors and refused on DuckDB, whose
  target is a local file dex opens read-only itself.

  The host owns authentication and therefore identity. It does not own the
  guards: dex still builds the cost gate from the injected store, so the
  per-command ceiling and the cumulative session ceiling bind on an injected
  connection exactly as on a discovered one, scope still narrows inward only, and
  reads stay read-only. dex also closes nothing it reached through the source,
  since the caller that opened a connection is the one still holding it. No
  credential is stored, cached, or refreshed anywhere, and `.dex/` stays
  secret-free. CLI behavior is unchanged: it passes no connection and every
  connector discovers credentials exactly as before.

- **The hosted semantic layer's token is injectable too: `SemanticSource`**
  ([#142]). The dbt Cloud Semantic Layer is a sixth credential path, and it was
  the one the connection seam above did not cover: the token came from
  `DBT_SL_TOKEN`, then `~/.dbt/dbt_cloud.yml`, and the backend read the process
  environment directly, so it was not reachable through any argument a caller
  could pass. Being process-global made it worse than merely absent, since the
  only way to vary it per request was to mutate the environment and race one
  user's token against another's.

  ```python
  from exmergo_dex_core import DexConfig, DexEngine, SemanticSource

  config = DexConfig(
      semantic={"backend": "dbt_cloud", "host": host, "environment_id": env_id}
  )
  with DexEngine(
      config=config, semantic_source=SemanticSource(token=lambda: token_for(user))
  ) as eng:
      catalog = eng.semantic_list()
  ```

  It carries a callable rather than a string, so a rotating token is re-read
  without rebuilding the engine, and it runs once per semantic command rather than
  once per HTTP call, because one metric query can poll dbt Cloud many times while
  it runs. The non-secret coordinates stay in the `semantic` config block, which
  is committed and already injectable; the token never goes there. When a source is
  supplied nothing ambient is consulted, including the environment's coordinates,
  so a single stray `DBT_SL_HOST` cannot redirect every tenant's metric query at
  once. This makes the hosted metric surface reachable with nothing on the
  filesystem: no dbt project, no store, no connector, no credential file. Supplying
  the token buys identity and not policy: the PII dimension gate still refuses the
  same dimensions, and the hosted path's cost posture is unchanged, since dbt Cloud
  owns that warehouse connection and executes server-side. A source passed to the
  local backend is refused rather than ignored, because it has no meaning there.

- **A runnable library example, and tests that install the package to run it**
  ([#138]). `packages/dex-core/examples/quickstart.py` walks the whole flow in
  one file: map a warehouse, read the inferred joins off the returned cache,
  see a column flagged as PII, ask a question, and watch the query firewall
  refuse one that would have projected the PII. It creates its own throwaway
  DuckDB file, so it runs anywhere. A new packaging suite builds a wheel,
  installs it into an isolated environment, and runs that example against it,
  which is the first coverage of what a consumer actually gets rather than what
  the source tree happens to provide: a bare install imports, no connector
  client is pulled in at import, the `dex` console script still prints exactly
  one envelope, and the documented example cannot rot.

### Changed

- **`.dex/` state now lives behind an injectable storage seam** ([#137]). All
  persistence used to run through two concrete, filesystem-bound classes that
  every call site constructed for itself from a repo root, so there was no way to
  substitute a non-filesystem backend. There is now a `Store` protocol in a new
  `exmergo_dex_core.storage` package, with two implementations: `FilesystemStore`
  (plain files under `.dex/`, byte for byte what shipped before, and still what
  the CLI uses) and `MemoryStore` (in-process, retains everything for the process
  lifetime, writes nothing to disk). The backend is chosen once, at the CLI entry
  point, and passed to every command. This is internal plumbing: the command
  surface, every envelope field, and all user-visible behavior are unchanged. The
  dbt project remains the source of truth and stays a git-reviewable filesystem
  artifact regardless of backend; only the non-canonical scratch cache moves.
  Internally, `DexStore` and `PlanStore` are replaced by the single
  `FilesystemStore`, and the envelope's `cache_path`, `snapshot_path`,
  `drift_path`, and `plan_path` now carry a backend-supplied locator string
  (an absolute path, as before, on the filesystem backend).

- **Cache and baseline refusals no longer name a file** ([#138]). Messages like
  "no .dex/cache.json in this repo" were correct only for the filesystem
  backend, which was the only one a user could reach until the API landed. They
  now name the state and keep the actionable half ("no exploration cache yet;
  run `explore map` first"), so the same refusal reads correctly whatever backs
  the store. The commands that report where something was written still report a
  real location, supplied by the backend.

### Fixed

- **A project-less deployment gets a real refusal from `explore semantic`**
  ([#142]). The local backend is the default, so a caller with no dbt project on
  disk landed there without asking to, and the failure surfaced as a bare
  `ValueError` about a missing repo root, from a frame that names neither the
  backend that needed the project nor the alternative. `resolve_backend` documents
  that it raises `SemanticBackendError` and nothing else; it now does, and the
  message names the choice: set `semantic.backend: dbt_cloud`, which needs no
  project and no local credential.

- **The `transform` dev-target preflight reaches billed connectors again**
  ([#137]). The storage seam gave `open_adapter` a required store on metered
  connectors, but the two preflight call sites in `transform/dev_target.py` still
  opened without one. Every free existence, privilege, and content probe on
  BigQuery, Snowflake, Databricks, Postgres, and Redshift therefore degraded to
  "could not preflight the dev database", so `transform build` no longer refused
  a missing Snowflake database or Databricks catalog, and `transform init` no
  longer warned about a dev namespace that already held objects. Both call sites
  now receive the store the command already holds. The degradation was silent by
  design, because a connection dex cannot open must never break a build dbt could
  have run, so there are now tests that fail if either caller stops passing it.

- **The `transform` dev-target preflight no longer re-reads config from disk**
  ([#142]). The same two call sites passed no configuration either, so they
  resolved one by walking up from the working directory even when the caller had
  supplied a `DexConfig` outright. An engine given an explicit config is promised
  that no file is read, precisely so a process serving several principals cannot
  inherit a stray `.dex/config.yml` from its filesystem, and the preflight was
  the one place that promise did not hold. Both sites now probe against the
  configuration and the connection the command itself is using, so the check and
  the build it precedes cannot disagree about the target or the principal.

- **`explore profile` now honors the same fresh-profile reuse as `explore map`
  and `explore relationships`** ([#128]). Profiling a table whose cached profile
  is still fresh (same connector, schema unchanged, profiled within
  `profile_freshness_hours`) is served from the `.dex/` cache for free instead
  of re-scanned, so a `profile` run right after a `map` no longer pays a second
  time. The envelope gains `cache_hit_count` and `profiled_count`, and a
  fresh-cached object never enters the cost preflight or the billed handshake.
  `explore profile` also gains the `--refresh` flag its sibling commands already
  had, to force a full re-profile when the source changed in a way the free
  metadata check cannot see.

## [1.3.1] - 2026-07-21

### Changed

- **`transform build` now surfaces an upfront cost estimate on every billed
  connector.** Previously a build asked for a `--budget` with no number to base
  it on, framed as a BigQuery limitation ("dbt has no dry-run"). dex now runs a
  free `dbt compile` and prices each compiled node (models, snapshots, and tests)
  through the connector's own execution-free estimator, the same one `explore`
  uses: a real dry-run on BigQuery, an `EXPLAIN` planner cost on Postgres, and an
  honestly-labeled size heuristic on Snowflake, Databricks, and Redshift. The
  summed estimate rides the `needs_confirmation` handshake in the connector's
  unit (bytes, warehouse-seconds, or database-seconds) with the same
  `estimate_quality` label. On a cold dev target, nodes whose inputs are not
  built yet cannot be priced and are noted, so the total is an honest partial
  floor; when dex cannot open its own connection the estimate degrades to none
  with a note, and the ceiling plus the server-side per-statement cap still bind.

### Added

- **`transform`: first-class, guarded model deletes.** Plan edits now carry an
  `op` of `upsert` (create or update, the default) or `delete`, so removing a dbt
  model is a reviewable diff inside the plan rather than a manual `rm` outside the
  tool. A delete is pinned to the file's hash like any other edit, so an
  unconfirmed delete against a file a human edited after planning returns
  `needs_confirmation` instead of silently removing it. Deletes are guarded as a
  unit: a plan is refused, naming the offenders, if any file that survives it
  still `ref()`s a deleted model, so the post-deletion project is proven free of
  dangling references before the plan is stored; when dbt is available, the same
  post-deletion tree is confirmed by dbt's own parser. This makes a rename or
  reclassification a single atomic plan (delete the old model, create the new one,
  update every referrer), closing the audit gap where a removal escaped the
  reviewable-diff guarantee. The delete path is file-level and connector-agnostic:
  it never issues DDL, so it only ever removes a file from the repo, never a
  relation from the warehouse.

### Fixed

- **`explore profile`'s BigQuery cost estimate now accounts for the per-query
  billing floor on every query a profile can issue, not just the aggregate
  scan** ([#107]). BigQuery bills at least 10 MB per query; the estimate
  already floored each aggregate batch, but a profile can also issue up to two
  more queries per table (an exact-distinct-count escalation for a
  near-unique column, a composite-key probe), priced only after the aggregate
  batch's own approximate results come back. Those were invisible to the
  upfront estimate entirely, so a batch of small tables billed up to 1.7x the
  quoted number. The estimate now reserves a floor for both possible
  escalations per table (skipped only for a table provably empty at estimate
  time), turning the number into a ceiling actual spend will not exceed
  rather than one it silently blows past. The two escalation queries'
  own internal budget accounting is now floored the same way, and BigQuery's
  confirmation handshake now names the floor directly in its hint.
- **`transform build`'s dev-namespace preflight no longer refuses or warns
  over a database/catalog/schema nothing in the project would ever write
  to** ([#110]). A project with per-layer `+schema:`/`+database:`/
  `+catalog:` config (or an equivalent `generate_schema_name` convention)
  resolves every model into its own namespace and never touches the
  connector-level `dev_dataset`/`dev_database`/`dev_catalog`/`dev_schema`
  fallback at all, yet every connector's check fired unconditionally on
  every build regardless, training users to skim past a line that, in a
  real missing-and-unwritable scenario, is the one that would explain the
  failure. Originally fixed for BigQuery's warning alone; a compiled
  manifest from a prior build already answers "does anything resolve into
  this namespace" for free, so the same check now also gates Snowflake's
  and Databricks's missing-database/catalog refusal (the more consequential
  case: those block the build outright, not just warn) and Postgres's and
  Redshift's missing-privilege refusal on `dev_schema`. Every check stays
  silent only when a manifest proves nothing targets the namespace, falling
  back to the previous unconditional behavior when no manifest exists yet
  (a project's first build).
- **A scoped `explore map` no longer drops out-of-scope datasets from the
  cache** ([#111]). `explore map --scope <dataset>` (or `--dataset`) rebuilt
  `.dex/cache.json` from only this run's inventory, so a scope narrower than
  what built the existing cache silently discarded every other dataset's
  profile, with `carried_forward_count: 0` and no warning: a subsequent
  `explore query` against a dropped-but-still-real table then refused with
  "not in the .dex cache". A prior dataset entirely absent from this run's
  inventory is now carried forward untouched, and its own count
  (`out_of_scope_carried_count`) and a note say so explicitly. `explore
  relationships` and `explore map` also both used to replace the cache's
  relationships wholesale from this run's inference alone; a relationship
  with an endpoint outside what this run examined is now carried forward the
  same way (`carried_relationship_count`), since neither declared-resolution
  nor inference had visibility into that endpoint to regenerate or supersede
  it. Re-running with the same scope as before was already unaffected by
  this; only a scope *change* between runs triggered the loss.

## [1.3.0] - 2026-07-21

### Added

- **`explore semantic`: query the dbt semantic layer, locally or against dbt
  Cloud, behind one abstraction.** `explore semantic list` discovers metrics,
  dimensions, and entities; `explore semantic query` with a `--metric` and a
  `--group-by` runs a governed metric query and returns a capped, columnar
  result. Two backends answer the same commands, chosen ambiently by
  `.dex/config.yml` `semantic.backend` and overridable per command with `--local`
  / `--api`. `--local` renders the SQL with MetricFlow's `explain()` through a
  renderer-only client (MetricFlow never opens a connection or sees a credential)
  and executes it through dex's own connector, PII request-gate, SELECT-only
  assertion, and cost-before-spend handshake; it needs a dbt project and the
  `[semantic]` extra, while `list` is a pure `semantic_manifest.json` read-view
  that needs neither. `--api` queries a hosted dbt Cloud Semantic Layer over
  GraphQL with no local project required (the `[semantic-api]` extra plus a
  `DBT_SL_TOKEN`); because dbt Cloud owns the warehouse connection and executes
  server-side, dex's cost guard is structurally unavailable there, so every hosted
  result warns, explicitly, that spend is governed by the dbt Cloud environment,
  not by dex. No credential ever crosses the envelope on either backend.
  PII is gated before any query runs: locally, each grouped or filtered dimension
  resolves through the manifest to its physical column and that column's `.dex/`
  cache flag decides (honoring `pii_overrides`), so a dimension whose name reads
  clean is still refused when its column is flagged, and a profiled, cleared column
  is not re-blocked by a PII-shaped name; where the cache cannot speak, a name
  heuristic is the fail-closed floor. The local backend also pre-checks the
  rendered SQL's relations against the cached inventory and refuses, before the
  cost handshake, when the project was compiled against a namespace this
  connection does not have.
- - **`pii_overrides` gains an opt-in pattern form** (#106). Alongside the
  existing exact `column` entry, a `column_name` + `scope` entry clears a
  named column on every table whose fully-qualified identifier matches the
  `scope` glob, so one reviewed decision (for example, "this CDC export's
  `document_name` is a resource path, not a person name") no longer costs one
  config entry per table per environment on Firestore/Mongo/DynamoDB-style
  sources, where the same column exists by construction on every entity's
  table in every environment mirror. `column` and `column_name`/`scope` are
  mutually exclusive on one entry (enforced at load). The profile-time typo
  guard now covers pattern entries too: it warns when a `scope` matches
  profiled tables but none carries the named column, and stays silent when
  the scope matches no table yet, since new entities landing later under the
  same scope is the point of the pattern form. `blob_overrides` keeps its
  exact-only shape for now.
- **`transform init --layered-schemas`: per-layer schema routing out of the
  box.** The flag additionally scaffolds `models/intermediate/`, a
  `generate_schema_name` macro override, and a `dbt_project.yml` `models:`
  block with `+schema: staging|intermediate|marts`, so each layer builds into
  its own `<layer>_<target name>` schema (`staging_dev`, `intermediate_dev`,
  `marts_dev` on the dev target: sibling datasets on BigQuery, sibling schemas
  inside the dev database/catalog on Snowflake and Databricks, sibling schemas
  on Postgres and Redshift, schemas inside the target file on DuckDB). Models
  with no custom schema still land in `target.schema`. The macro also ships
  standalone as `transform macro generate_schema_name`, so an existing project
  can adopt the convention without re-initializing. The default scaffold is
  unchanged.
- **`transform init` now warns when a dev namespace already holds content.**
  A new free, metadata-only content preflight lists every namespace the new
  project would build into (the base dev namespace, plus each layer namespace
  under `--layered-schemas`) and warns, naming the namespace, the object
  count, and up to five object names, when one already contains tables or
  views, so a name collision surfaces at init (where the name is trivial to
  change) instead of as a confusing model clash mid-build. Advisory by
  design: init still succeeds, empty or absent namespaces stay silent, no
  reachable connection degrades to a single note (init remains
  credential-optional), and the probe rides each connector's free metadata
  path (BigQuery `tables.list`, Snowflake `SHOW` on cloud services, Databricks
  Unity Catalog REST, Postgres/Redshift catalog lookups, DuckDB catalog
  functions), so nothing is billed and no warehouse wakes. DuckDB's base
  namespace is exempt (the dev target is the source file); only its layer
  schemas are checked. Backing this, every adapter gains a
  `list_namespace_objects` metadata method alongside `missing_dev_namespaces`.

### Fixed

- **`explore profile` no longer flags non-string columns as EMAIL/NAME/PHONE,
  nor aggregate-count columns as PII.** PII classification is now type-aware: a
  category that cannot structurally live on a column's type is suppressed at
  classification time rather than flagged and then worked around. An integer
  `<x>_email_count` (the PII-safe derived replacement for a staging-only array
  of addresses) is no longer flagged `EMAIL` at 0.9, so the query firewall stops
  refusing value-carrying aggregates on it and its min/max are surfaced again.
  The gate is per-category impossibility, not blanket: `EMAIL`/`NAME`/`FREE_TEXT`
  are string-only, `PHONE` excludes only boolean and temporal (a phone-as-INT
  still flags), and `ADDRESS`/`GOVERNMENT_ID`/`FINANCIAL`/`LOCATION`/`DOB` keep
  flagging on numeric and temporal types where they legitimately belong (`zip`,
  `ssn`, `salary` as `INT`, `lat`/`lng` as `FLOAT`, `dob` as `DATE`). Separately,
  a non-string column whose name ends in an aggregate suffix (`_count`, `_cnt`,
  `_sum`, `_avg`, `_pct`, `_ratio`) is treated as a derived statistic and
  suppressed even for those categories, so `ssn_count` and `zip_count` no longer
  flag. `pii_overrides` still works and existing entries are untouched; they
  simply stop being necessary for this class of column (#112).
- **Snowflake integer and NUMBER columns now read as numeric everywhere the
  engine reasons about type.** Snowflake's `SHOW COLUMNS` surfaces every
  integer/NUMBER as the token `FIXED`, which matched none of the numeric type
  hints, so on Snowflake no integer column was recognized as numeric. `FIXED` is
  now a numeric hint. Beyond making the type-aware PII gate above effective on
  Snowflake, this is a visible pre-existing correction: Snowflake numeric columns
  now surface min/max in profiles (a numeric extreme is not sensitive) and become
  eligible features for `explore cluster`, matching how every other connector's
  integers have always been treated (#112).
- **`explore query` now allows `COUNTIF(cond)` over a PII-flagged column.**
  `COUNTIF`/`COUNT_IF` (BigQuery, Snowflake, DuckDB) releases exactly what
  `COUNT(*) FILTER (WHERE cond)` already released a row count, with the
  condition never crossing the envelope so the firewall now treats it as a
  measuring aggregate instead of refusing it as value-carrying. This closes a
  dialect gap: BigQuery has no `FILTER (WHERE ...)` clause, so `COUNTIF` was
  its only batched filtered-count spelling, and it was the one form the
  firewall still refused. The refusal message's example list and the probe
  playbook now name `COUNTIF` alongside `COUNT` (#105).
- **`explore profile` no longer scans blob-type columns by default.**
  `BYTES`/`BLOB`/`bytea`/`BINARY` columns, scalar or repeated, are excluded
  from the aggregate scan across every connector (DuckDB, BigQuery,
  Snowflake, Databricks, Postgres, Redshift): their profile can only ever be
  a null fraction and a distinct estimate, yet a columnar engine bills for a
  column's full stored bytes once it is referenced at all, so blob-heavy
  tables had these columns dominating scan cost for negligible signal.
  Excluded columns are named in the dataset's `data_quality` notes, the same
  convention `explore cluster` already uses for excluded keys. A new
  `blob_overrides` list in `.dex/config.yml` (mirroring `pii_overrides`)
  restores real stats for a specific column when they matter. Every
  connector's `profile_estimate` reflects the same exclusion, so the
  pre-execution cost estimate matches what the pruned scan actually runs
  (#108).
- **`explore query` now resolves CTE aliases across set operations.** `WITH`
  clause relations attached to `UNION`, `INTERSECT`, or `EXCEPT` roots are
  registered before either branch is inspected, including later CTEs that
  reference earlier ones. Multi-CTE probes no longer misdiagnose query-local
  aliases as tables missing from the `.dex` cache (#117).

## [1.2.2] - 2026-07-18

### Changed

- **`explore map` and `explore relationships` skip re-profiling an object whose
  cached profile is still fresh.** Before scanning a selected object, each
  command now checks `.dex/cache.json` for a same-connector profile of that
  exact object that was profiled within a freshness window and whose column
  signature (name, type, nullability) still matches the warehouse's free
  metadata; a match is reused wholesale instead of re-scanned, so it never
  enters the cost preflight or the billed handshake. Iterative workflows on a
  metered warehouse (map, tweak, map again) and `--verify` re-runs no longer
  re-pay the full profiling scan when nothing changed. The freshness check is
  fail-closed: a missing or unparseable `profiled_at`, a schema change, or a
  different connector re-profiles. The envelope gains a `cache_hit_count` field
  (distinct from the existing `carried_forward_count`, which covers
  below-rank-cutoff objects) and a note when reuse happened.
- **New `--refresh` flag on `explore map` / `explore relationships`** forces a
  full re-profile of every selected object even when the cache is fresh, for
  callers who know the source changed in a way the cheap metadata check cannot
  see.
- **New `profile_freshness_hours` config knob** (`DexConfig`, default `24.0`)
  sets how fresh a cached profile must be to be reused; `0` disables reuse
  (always re-profile). No cache schema change: `Dataset.profiled_at` and the
  stored column signatures already carry everything the check needs.
- Model validation's jinja stripping is parenthesis-aware: a jinja-only line
  inside parentheses (a macro rendering a whole SELECT, for example
  `from ( {{ unpivot_json_object(...) }} )`) is validated as a placeholder
  subquery instead of failing the SELECT-only parse; top-level jinja-only
  lines (a `{{ config(...) }}` header) vanish as before.

### Added

- **`transform plan` can author the two project-root config files** (#83). New
  edit kinds `project_yml` (`dbt_project.yml`) and `profiles_yml`
  (`profiles.yml`) bring project settings and connection targets into the same
  plan -> diff -> apply flow as models, schema, semantic, macro, and packages
  edits, so a project-wide config change is a reviewable, hash-pinned diff
  rather than a raw file write outside the guardrail. Each kind is pinned by
  name to the one root file it may target (and no other kind may reach those
  files), a `project_yml` edit must keep a `name` (and warns when it drops a
  `model-paths`/`macro-paths` entry that would orphan files), and both are
  gated by dbt's own parser at plan time. `profiles_yml` is secret-guarded: an
  edit is refused when it, or the file it would replace, inlines a literal
  credential, so no secret ever reaches the diff or agent context; reference
  secrets via `{{ env_var('NAME') }}`. As a side effect, the loader now carries
  root config files into its view, so edits to an existing `packages.yml` /
  `dependencies.yml` pin the real content hash instead of mis-registering as a
  create.
- **`explore query` can unnest JSON and array columns** (#78). The firewall's
  FROM clause now admits each connector's native unnest idiom (BigQuery
  `UNNEST`, Snowflake `LATERAL FLATTEN`, Databricks `LATERAL VIEW EXPLODE`,
  Postgres set-returning functions, Redshift PartiQL navigation and
  `UNPIVOT ... AT`, DuckDB `UNNEST`) when the unnested value derives from a
  column of a table the query already reads, either bare or through an
  allowlisted JSON/array function (`JSON_KEYS`, `JSON_EXTRACT_ARRAY`,
  `OBJECT_KEYS`, `jsonb_object_keys`, `jsonb_each`, and kin). Unnesting a
  subquery, another table, a literal, or a generator stays refused, and every
  column an unnest produces (values, keys, paths, offsets) inherits the source
  column's PII flags, so the reshape cannot launder a flagged value. This
  unblocks the headline schemaless-exploration probe, "which keys appear
  across every row of this JSON column".
- **A shipped dbt macro library, scaffolded, starting with
  `unpivot_json_object`** (#85). `transform macro` lists the macros dex
  ships; `transform macro <name>` proposes the macro file into the project's
  macro directory as a reviewable plan (dbt-parse-checked, applied with
  `transform apply`; re-running diffs the project's copy against the shipped
  version). `unpivot_json_object(relation, json_column, key_alias, value_alias,
  passthrough)` unpivots a dynamic-key JSON object column into one row per
  top-level key on every connector, key as a plain string, value in the
  warehouse's native semi-structured type, with BigQuery's two JSON gotchas
  (literal-only path arguments; `JSON_KEYS` recursing into nested objects by
  default) baked in. Plans gained the `macro_sql` edit kind: the editing
  surface now includes the project's macro paths, macro files are validated
  structurally and by dbt's parser, and a planned model that calls a shipped
  macro the project lacks warns with the scaffold command.

### Fixed

- **`.dex/config.yml` resolves from any subdirectory instead of silently
  defaulting to DuckDB.** Config was only ever looked for relative to the run
  directory, so a command issued from a subdirectory of a project (a scaffolded
  dbt project folder, say) found no config and fell back to a default whose
  connector is `duckdb`. The failure then surfaced far downstream as a phantom
  "config and profiles disagree about the connector" error naming a `duckdb` that
  appears in no file on disk. dex now walks up from the run directory to the
  enclosing git repository looking for the `.dex/config.yml` that owns the tree,
  the way git and dbt find their project roots, so the current directory no longer
  matters. The walk anchors on the config file (a subdirectory holding only a
  `.dex/` cache never shadows the real config higher up) and stops at the git root
  (a stray `.dex/config.yml` above the repo can never capture the session). When
  no config is found anywhere and no `--connector`/`--path` is given, dex refuses
  and names the fix rather than reading a wrong default. The skill wrapper that
  picks the install extra walks up the same way, so a subdirectory run installs
  the project's real connector, not the DuckDB on-ramp.
- **Redshift connections survive a Serverless cold start.** An idle Serverless
  workgroup resumes on first contact, and a slow resume can reset the startup
  handshake, so the first command to touch a cold workgroup failed hard while
  everything after it ran warm. The connect is now retried with backoff on the
  transient connection errors a resume produces (a wrong credential or database
  still fails immediately), across a window wide enough to cover the wake. A
  per-attempt connect timeout bounds a stalled handshake and is cleared once the
  connection is up so it never caps a later billed query's result read.
- **Relationship inference no longer floods `--verify` with generic id-column
  collisions** ([#77]). On warehouses where many unrelated tables share a
  generic id-shaped column name (the norm for Firestore/Mongo/DynamoDB-style
  CDC exports, e.g. every collection has its own `document_id`), name-based
  inference matched every such pair as a candidate join, spending real verify
  query cost confirming what was, essentially always, a naming convention
  rather than a relationship. A same-named-FK match is now withheld when its
  column name is held as a key by three or more unrelated datasets, and the
  withheld count and names are surfaced in `explore relationships`/`explore
  map`'s notes instead of silently inferring less.
- **`transform build` names dbt's real error on every connector, not just
  Snowflake** ([#76], a connector-parity follow-up to [#50]/[#55]). dbt wraps
  a failure's actual cause behind one or more generic, information-free
  headers: a per-node failure as "<Type> Error in <node> (<path>)", a
  whole-invocation fatal again in "Encountered an error:", a nested exception
  chain once more per level. For a per-node failure specifically, it also logs
  a bare progress line and a bare "Failure in <node> (<path>)" header before
  the message that actually names the cause. This shape is identical on every
  adapter (it comes from dbt_common, not a connector), but keeping only the
  first captured line let whichever of these uninformative lines happened to
  log first silently win the envelope's `errors[0]` slot, on Snowflake as much
  as BigQuery; #50/#55's own repro just never happened to hit it. The real
  cause line now rides alongside its header instead of being dropped, and
  dbt's own per-node/per-run "this is what actually failed" events are
  promoted ahead of a progress line or bare header the same way the #50 fix
  already promoted them ahead of a deprecation notice. Also fixed in the same
  pass: a stale `target/run_results.json` left over from a prior successful
  build, which a whole-invocation fatal never rewrites, is now cleared before
  each build so it can never be misreported as this invocation's node
  results; and ANSI color codes dbt bakes into its messages even under
  `--log-format json` no longer leak into the envelope.

## [1.2.1] - 2026-07-17

### Changed

- **The query firewall is confidence-aware.** A PII flag blocks projection at
  confidence 0.5 and above (`PII_BLOCK_CONFIDENCE`, a hard-coded engine
  constant, uniform across categories); a flag below the threshold projects
  with an envelope warning naming the column, category, and confidence, and
  the allowed entry in `.dex/queries.jsonl` records those warnings under
  `pii_warnings`. Every base confidence in the detector sits at or above the
  threshold, so nothing unblocks without value-shape evidence. Refusal
  messages now also point at the `pii_overrides` recovery path, and, on a
  cache written before value-shape profiling existed, suggest re-profiling.
  Min/max suppression and dbt `meta` stamping remain presence-based at any
  confidence.
- **Generic `name` flags are refined by value-shape evidence** (the standing
  over-flag reproduced on four datasets, most recently Snowflake TPC-H
  `R_NAME`/`N_NAME`/`P_NAME`). The profiling scan computes three in-engine
  shape statistics for generic `*_name` string columns (all-caps vocabulary
  fraction, given-plus-surname shape fraction, average token count) as regex
  predicates inside measuring aggregates, so only numeric fractions leave the
  engine. Evidence moves confidence in both directions and fails closed: a
  person-shaped distribution corroborates 0.6 to 0.75, a tiny closed all-caps
  vocabulary (at most 32 distinct values) or long multi-token labels de-rate
  0.6 to 0.3, and missing or ambiguous evidence changes nothing. The flag is
  never removed by evidence; detector recall is unchanged.
- **`.dex/cache.json` schema version is now 3** (column profiles gained the
  `pii_overridden` audit field, and flag confidence became load-bearing for
  the firewall). A v2 cache still loads; its stored flags keep blocking
  exactly as they did until a re-profile computes shape evidence.

### Added

- **`explore map`, `explore relationships`, and `explore profile` now emit
  periodic progress to stderr on long runs** ([#84]). Previously these commands
  produced no output until they completed or errored, so a slow profiling run
  (many objects, or `--verify` adding an overlap probe per inferred join) was
  indistinguishable from a hung one. A minimal `dex: profiled 40/90 objects`
  (and `dex: verified N/M joins` on `--verify`) line now goes to stderr as the
  slow loops advance, gated so fast runs stay completely silent. The stdout
  contract is untouched: progress goes only to stderr, never the JSON envelope.
- **`explore cluster <object>`: k-means segmentation over a bounded feature
  sample.** Discovers structure in a table without ever loading it into
  context. Cache-gated like `explore query`, so it auto-selects features from
  profiled numeric, non-PII, non-key columns (or takes an explicit
  `--features` list, where naming a PII column or a key opts it in deliberately
  and only its per-cluster mean, an aggregate, is reported). A key is never a
  feature: its mean is meaningless, and a fact table is mostly keys plus a few
  measures, so clustering on them just partitions surrogate ranges. Unique
  columns, columns that join out (per the joins `explore map` inferred), and
  columns named like a key are all excluded, and the notes name each one. The sample query scans only
  the feature columns and carries a dialect-aware sample clause (DuckDB
  `USING SAMPLE`, BigQuery/Postgres `TABLESAMPLE SYSTEM`, Snowflake `SAMPLE`,
  Databricks `TABLESAMPLE`, Redshift random top-N), so a metered warehouse
  reads a fraction and takes the same cost-before-spend handshake as the other
  scanning commands. Only aggregates cross the boundary: per-cluster sizes and
  fractions, centroids (feature means), inertia, and the silhouette score;
  with `-k` omitted the engine sweeps k and reports the silhouette it chose
  from. The sample is seeded where the dialect allows it (`cluster.sample_seed`,
  default 0; DuckDB `REPEATABLE`), because a re-drawn sample is a different
  dataset and can change the chosen k, not just the rounding. Where an engine
  has no seedable sample, nothing is invented: `sample_repeatable` is false and
  a note says the run cannot be compared to another. A cluster holding under 1%
  of the sample is called out as an outlier pocket rather than a segment, since
  it inflates the silhouette and a high score on it otherwise reads as a
  confident segmentation. scikit-learn rides behind a new `[cluster]` extra,
  lazy-imported so the light default install stays light and the explore skill
  wrapper adds it automatically for this subcommand.
- **`pii_overrides` in `.dex/config.yml`: a durable, reviewable way to clear a
  false-positive PII flag.** Each entry names a fully qualified column
  (`db.schema.table.column`, case-insensitive, no wildcards) with an optional
  reason. An overridden column's flag is suppressed at profile time (min/max
  return for safe types, no `contains_pii` in scaffolded dbt meta), the
  firewall honors the override immediately without a re-profile, drift-added
  columns in `maintain reconcile` honor it too, and the cache records which
  category the detector had matched (`pii_overridden`) as the audit trail.
  Profiling warns when an entry matches no column of a profiled table.

### Fixed

- **`explore map`, `explore relationships`, and `explore profile` now persist
  each object's profile as it completes on billed connectors** ([#75]).
  Previously the cache was written exactly once, at the very end of the command,
  after the whole profiling pass plus inference and ranking finished. When a run
  against a billed connector (BigQuery, Snowflake, Redshift, Postgres,
  Databricks) exhausted its budget partway through, the cost gate raised mid-pass
  and none of the profiling already paid for reached `.dex/cache.json` real
  spend, no cache. Each of the three commands now checkpoints every fully
  profiled object to the cache as it completes, so a run that dies at object 60
  of 90 leaves 60 objects' worth of raw profile behind, and reports how many of
  how many objects were saved. A fully successful run still overwrites the
  checkpoints with the authoritative composed cache (relationships, ranking,
  carry-forward), and the free DuckDB path is unchanged (its re-runs are free, so
  it never checkpoints).
- **`explore relationships` now folds same-lineage/replica duplicate edges
  before caching, matching `explore map`** ([#70]). `relationships` profiles
  the full inventory, so it is even more likely than `map` to pull a
  dev/replica schema into scope alongside its source; without folding, a
  cache last written by `relationships` could carry replica-duplicate edges
  that a `map` run would have folded away. The folded set now flows into both
  the envelope and the persisted cache, and a note reports how many edges were
  folded and how many objects mirror source lineage. Dev-schema matching is
  also fixed for two cases the original folding logic missed: a BigQuery-style
  qualified `dev_dataset` (`project.dataset`) is compared by its bare schema
  name, and schema names are compared case-insensitively so a lower-cased
  configured `dev_schema` still matches an upper-cased warehouse schema
  (Snowflake, Redshift).

## [1.2.0] - 2026-07-14

### Fixed

- **`explore profile` and `explore relationships` now persist their results
  to `.dex/cache.json`**, merging into any existing cache instead of
  discarding the scan they just paid for. Previously only `explore map` wrote
  the cache, so `explore query` on an already-profiled table demanded a
  second, redundant warehouse scan via `map`, and the query firewall's own
  refusal messages ("run `explore profile <table>` first") promised a path
  that did not work. The merge is keyed by identifier: refreshed datasets
  carry forward `map`'s rank score, untouched prior datasets keep their older
  `profiled_at` (and `profile` preserves prior relationships, while
  `relationships` replaces them with its authoritative full-set inference),
  `provenance.created_at` survives, and a prior cache built for a different
  connector is replaced wholesale with a loud note rather than poisoned by
  mixing. `relationships` also annotates candidate keys and grain before
  persisting, so its cached datasets match `map`'s shape. Known asymmetry:
  `relationships` does not fold same-lineage replica edges the way `map`
  does, mirroring the two commands' existing envelope behavior.

### Added

- **`--use-project`: explore can read the dbt project, on request.**
  Exploration still starts bare (default behavior is unchanged; a dbt project
  in the repo earns only a discovery note). With the flag, `explore
  relationships` and `explore map` report joins the project itself declares:
  every resolvable `relationships` test becomes a declared join at confidence
  1.0, resolved against the connection's inventory (manifest-first for exact
  physical names, with a name-based fallback when the project is not
  compiled). A declared join that matches nothing, or more than one object,
  is surfaced as a note instead of guessed. An inferred join that duplicates
  a declared one is folded into it and noted as independently confirmed.
- **Declared grain and declared-unique checks (under `--use-project`).**
  A semantic model's primary entity overrides the heuristic grain on the
  matching profiled dataset (disagreements are noted), and a profiled column
  that contradicts its declared `unique` test gets a data-quality note.
  Candidate keys stay measurement-only. `explore profile` takes the flag too.
- **Metric-aware ranking (under `--use-project`).** Models reachable from
  metric definitions feed the ranking hints alongside (never displacing) the
  configured `ranking_hints`, so metric-backing tables surface first.
  Declared joins also sharpen the existing connectivity signal.
- A stale compiled manifest (older than the model sources) is noted rather
  than trusted silently; a repo with no dbt project, several projects, or an
  unreadable one degrades to heuristics exactly as before.
- **Composite candidate-key detection in `explore profile`** ([#49]). When no
  single column proves unique, the profiler now tests a small ranked set of
  2-column combinations with exact distinct-combination counts, so fact tables
  like TPCH `LINEITEM` report their true grain (`L_ORDERKEY, L_LINENUMBER`)
  instead of "no candidate key detected; grain unknown". Pairs are pruned on a
  necessary condition (the product of the members' distinct counts must reach
  the row count), ranked id-shaped-first then smallest-product-first, and
  capped at three probes issued as one statement. Works on all connectors;
  on metered ones the probe spends only inside the already-confirmed budget and
  degrades to "grain unknown" with an explanatory note when the remaining
  budget cannot cover it. Proven composite keys flow into `candidate_keys`,
  `grain`, and downstream test scaffolding.
- **Composite grain drift in `maintain grain`.** A snapshot whose baseline
  carries a composite key now re-verifies the combination itself (estimated
  and gated like every other grain scan) and reports a combination-level
  `key_lost_uniqueness` finding; composite members are no longer checked one
  at a time, which would have fabricated findings on every run.

#### AWS Redshift

- **Amazon Redshift connector** (`[redshift]` extra), Serverless-first and
  provisioned-compatible: Postgres-catalog metadata (a `pg_class` census
  merged with `SVV_TABLE_INFO` size facts and `SVV_COLUMNS`, so empty tables
  the view omits still appear), the compute-time cost paradigm in seconds
  with an RPU-hour translation from the workgroup's base capacity (dollars
  when `redshift.rpu_price_usd` is set), the 60-second Serverless wake
  minimum floored into every estimate exactly once per command, and a
  per-statement server-side `statement_timeout` wound down to the remaining
  budget so a wrong heuristic cannot overrun the ceiling. Credential
  discovery spans both of Redshift's worlds: a pinned Serverless
  `redshift.workgroup` (or provisioned `cluster_identifier`) resolved through
  the AWS default credential chain into IAM temporary database credentials,
  the `REDSHIFT_*` environment, the committed non-secret config target
  (password via `REDSHIFT_PASSWORD`), or a dbt profile. `transform init`
  renders IAM or env-var-password dev profiles; the dev-target preflight asks
  the Postgres privilege question of the profile's user. Profiling uses
  `HLL(...)` approximate distincts (Redshift caps `APPROXIMATE
  COUNT(DISTINCT)` at three per statement, verified live) with exact
  escalation inside the confirmed budget; there is deliberately no
  sampled-profiling knob because Redshift has no TABLESAMPLE. Session
  read-only is attempted and reported honestly rather than assumed (verified
  live: Redshift accepts and enforces it), and inventory degrades with a
  named grant fix when an IAM-minted user cannot read `svv_table_info`. The
  five safety families are extended to the new connector against a stateful
  fake (`tests/fakes/redshift.py`), and `references/redshift.md` documents
  the cost story, including that Serverless bills metadata activity. The
  whole loop was verified live against a Redshift Serverless workgroup on
  both auth paths, including a keyless `method: iam` dbt build.

### Changed

- One shared read view in the engine's dbt project reader now feeds explore's
  declared joins, the semantic definitions, and `maintain snapshot`'s
  fingerprints (previously a separate parser); snapshot output is unchanged.

#### AWS Redshift

- The relationship-verification overlap probe now measures orphans with a
  LEFT JOIN against the DISTINCT parent keys instead of a `NOT EXISTS`
  projected into the SELECT list, which Redshift refuses outright (XX000:
  correlated subquery pattern not supported). Same aggregate-only result on
  every connector, same fanout safety, one dialect fewer surprises.

## [1.1.1] - 2026-07-12

### Added

- **`--scope`**, a portable, repeatable source-scope override that every
  warehouse connector reads in its own namespace vocabulary: a `dataset` on
  BigQuery, a `schema`, `database`, or `database.schema` on Snowflake, a
  `catalog`/`catalog.schema` on Databricks, a `schema` on Postgres. Nothing is
  written back to `.dex/config.yml`. A committed source allowlist is a cost
  boundary, so `--scope` may only narrow it, never widen it, and a scope that
  reaches outside is refused.
- **Source-scope validation on every warehouse connector.** BigQuery, Databricks,
  and Postgres now resolve each scope entry through their own free metadata path
  before anything is estimated, matching what Snowflake already did: a dataset,
  catalog, `catalog.schema`, or schema that names nothing is refused, and the
  message lists what does exist and names where the entry came from (the `--scope`
  or `--dataset` flag, or the allowlist in `.dex/config.yml`). `connect test`
  therefore fails for free on a bad scope.
- **A dev-target preflight on every warehouse connector.** The free check that
  runs before the cost gate now covers BigQuery, Databricks, and Postgres. What
  dbt cannot create for itself is refused; what it can create is not, and that
  lands differently per connector: dbt never creates a Databricks catalog, so a
  missing `dev_catalog` is refused with the `CREATE CATALOG` statement that fixes
  it; dbt *does* create its BigQuery dev dataset, so an absent one warns (naming
  the `bigquery.datasets.create` permission the build needs) while an unreachable
  dev project is refused; and dbt creates its Postgres dev schema only if the role
  may, so the privilege is what gets checked, asked of the role in the rendered
  profile rather than the one dex reads with, and refused with the `GRANT` that
  fixes it.
- **Snowflake scope resolution and validation.** Scopes now resolve against the
  account through free SHOW metadata before anything is estimated. A bare schema
  is qualified against the databases in scope; an ambiguous one asks for
  `database.schema`; one that names nothing is refused with the schemas that do
  exist listed. `connect test --scope <bad>` therefore fails for free.
- **A dev-target preflight before `transform build`.** It runs after the prod
  refusal and before the cost gate, and it is free, so a build that cannot
  succeed is refused before anyone is asked to weigh a budget. On Snowflake it
  refuses a missing `dev_database` and names the `CREATE DATABASE` statement that
  fixes it; dbt creates schemas but never databases, so the first build otherwise
  failed inside dbt's `list_schemas` macro with an opaque
  `002043: Object does not exist`. DuckDB's existing missing-file refusal moved
  into the same preflight unchanged.

### Fixed

- **The live Snowflake transform tests failed in CI rather than skipping.** Every
  test in that suite starts from `transform init`, which refuses a
  workload-identity connection because dbt-snowflake's profile carries no
  workload-identity provider field and so cannot authenticate that way. CI
  authenticates keylessly through GitHub OIDC, so two of the three tests asserted
  a successful init against a connection the engine refuses by design. The guard
  now covers the suite instead of a single test, and CI runs the dbt tests on a
  dedicated key-pair service user holding the same least-privilege role, so the
  coverage is restored rather than skipped. The refusal itself was correct and is
  unchanged.
- **`explore map --dataset <schema>` was accepted and silently ignored on
  Snowflake** (and, identically, on Databricks and Postgres). Scoping was
  governed solely by the config allowlist, so a nonexistent schema was accepted
  without error and the estimate spanned every table the allowlist permitted. A
  user could confirm a budget believing it bounded an eight-table schema while it
  in fact covered billion-row tables elsewhere. Scoping flags are now honored or
  named in an error, never dropped.
- **A `.dex/config.yml` edit to the dev target was inert after `transform
  init`.** `profiles.yml` was the sole source of truth thereafter, so retargeting
  `snowflake.dev_database` produced a green build against the old database.
  `transform build` now refuses when the two disagree, naming both values and
  both files. It never rewrites `profiles.yml`, which may legitimately be
  hand-edited.
- `transform build` surfaced a dbt deprecation warning (`[WARNING]
  PropertyMovedToConfigDeprecation`) as the failure cause instead of the real
  error. dbt 1.11 logs these notices before the actual failure on every
  normally-authored project, so the notice reliably won the `errors[0]` slot.
  `_collect_messages` now promotes dbt's own `MainEncounteredError` event (the
  structured summary of what actually failed) to the front and sinks
  `[WARNING]`-tagged lines to `warnings` instead. (#50)
- `semantic define`/`update`/`plan` reported `warnings: []` for a plan that
  parsed cleanly but whose YAML would go on to log dbt deprecation notices
  (e.g. `PropertyMovedToConfigDeprecation`) at `transform build`. `shadow_parse`
  only collected messages on a failed parse; it now collects them on a clean
  parse too, and the caller surfaces them as plan-time warnings instead of
  letting the author discover them for the first time at build (where they
  also poisoned the failure-error channel, #50). (#55)

### Changed

- **`--project` and `--dataset` now error on every connector except BigQuery**,
  where they remain as aliases of `--scope`. They were previously accepted and
  discarded, which is strictly worse than a refusal. `--scope` on DuckDB errors
  too: a DuckDB target is one file, selected with `--path`.
- **`--dataset` on BigQuery now narrows a committed `bigquery.datasets`
  allowlist rather than replacing it.** With no allowlist committed it still sets
  one, so the `connect test --project X --dataset Y` smoke test is unchanged.

## [1.1.0] - 2026-07-09

### Added

- **Databricks connector**, completing the planned cloud-warehouse set:
  explore, maintain, ad-hoc query, and dbt builds against Unity Catalog
  (`catalog.schema.table`), behind the `[databricks]` extra (which now
  carries dbt-databricks). Connections are discovered through the SDK's
  unified auth chain (`databricks auth login`, `DATABRICKS_*` env, or a dbt
  profile); only a coarse auth method is ever surfaced.
- The connector guards **warehouse-seconds** (DBUs and dollars alongside)
  with a deliberate client split: all metadata comes free from the Unity
  Catalog REST API, and the SQL session opens lazily on the first billed
  statement, so free commands never touch, or wake, the warehouse. Estimates
  start as an honestly labeled floor (Databricks has no dry-run and no free
  table sizes) and refine inside the confirmed budget via `DESCRIBE DETAIL`;
  every billed statement is capped server-side by `STATEMENT_TIMEOUT` wound
  down to the remaining budget, and actual seconds land in the
  `.dex/spend.jsonl` ledger.
- `transform init --connector databricks` renders a dbt-databricks `dev`
  profile: dev catalog.schema (refused when it overlaps a source scope), the
  pinned warehouse's HTTP path, one thread, and auth without a persisted
  secret (dbt's own OAuth flow for user connections, a `DATABRICKS_TOKEN`
  env reference otherwise).
- The Databricks safety-spine block (all five assertion families against a
  stateful fake Unity Catalog + DBAPI pair, including the lazy-open
  invariant), a live env-gated integration suite (`DEX_TEST_DATABRICKS_*`)
  reading the samples catalog, a scheduled `integration.yml` job
  authenticated by an OIDC federation policy (no stored keys), and
  `scripts/setup_databricks_ci.sh` automating the one-time provisioning
  (service principal, federation policy, dedicated 2X-Small serverless
  warehouse, scratch catalog, GitHub environment).

### Fixed

- `explore relationships` only recognized `_id`-style foreign key columns, so
  warehouses using a `_key` convention (dimensional surrogate keys, and
  TPC-H's own FK structure: `O_CUSTKEY`, `L_ORDERKEY`, `N_REGIONKEY`, ...)
  inferred zero joins. `_fk_stem` now recognizes `key` alongside `id`, and a
  new alias-stripping match handles TPC-H's convention of naming a foreign
  key after the child table's own alias rather than the parent's entity name
  (`L_ORDERKEY` on `LINEITEM` referring to `O_ORDERKEY` on `ORDERS`). (#45)

## [1.0.1] - 2026-07-06

### Fixed

- The `description` field in each skill's `SKILL.md` frontmatter
  (`explore`, `transform`, `maintain`) was an unquoted YAML plain scalar that
  itself contained a `: ` partway through the text (for example "DuckDB
  file: inventory..."), which a strict YAML parser reads as an ambiguous
  nested mapping and rejects. `npx skills install` uses such a parser, so it
  silently found zero valid skills and reported "No skills found" even though
  the repo installed and `/plugin install` worked. Quoted the field so the
  embedded colons are plain text.

## [1.0.0] - 2026-07-06

Release to the public

### Added

- **PostgreSQL connector**, the operational-database connector and the first
  on the db-load paradigm. Explore, transform, and maintain run against
  Postgres with the same guardrails as the billed connectors, adapted to what
  the paradigm actually protects (no dollars are billed; the guarded quantity
  is load on a production primary, in database-seconds):
  - Connection discovery, never prompting: a `pg_service.conf` entry pinned by
    `postgres.service`, `DATABASE_URL`, the `PG*` environment (resolved
    natively by libpq, including `~/.pgpass`), the committed non-secret
    `postgres.host`/`dbname` config target, or a dbt profile. Only a coarse
    auth method is surfaced; DSNs and passwords never cross the envelope.
  - Database-seconds budgets (`--budget`, `budget.ceiling`,
    `budget.session_ceiling`) through the same strict confirm handshake as the
    billed connectors. Query estimates come from the genuinely free planner
    preflight (`EXPLAIN (FORMAT JSON)`, so index-served queries are not quoted
    as full scans) and profile estimates from relation sizes, both honestly
    labeled `estimate_quality: "heuristic"`; the budget is hard-enforced
    regardless by a per-statement server-side `statement_timeout`. Actual
    wall-clock seconds land in the `.dex/spend.jsonl` ledger as
    `billed_seconds`. Sessions connect as `application_name = 'dex'`.
  - Read-only in depth: `default_transaction_read_only = on` on every session
    (autocommit, so no idle-in-transaction holds back vacuum), the SELECT-only
    guard in the postgres dialect through one execution door, an adapter that
    issues only catalog SELECTs / EXPLAIN / session SETs, and a documented
    least-privilege role shape.
  - Profiling that is deliberately light on the primary: one cheap single-pass
    aggregate batch (counts, nulls, safe min/max); distinct counts come free
    from `pg_stats.n_distinct` (never the value-carrying statistics columns),
    and near-unique keys escalate to exact `COUNT(DISTINCT)` inside the
    confirmed budget. The escalation scan also upgrades `reltuples` estimates
    to exact row counts, so uniqueness proofs and `maintain grain` verdicts
    never fabricate duplicates from a stale planner estimate. `json`/`jsonb`,
    arrays, `bytea`, and geometric types degrade to non-null counts; tables
    above `postgres.max_full_profile_bytes` profile from `TABLESAMPLE SYSTEM`.
  - `transform init --connector postgres`: a dbt-postgres dev profile from the
    discovered connection (password only as an `env_var('PGPASSWORD')`
    reference, never a value), writing to a dedicated `dev_schema` refused as
    a source, one thread. `transform build` injects the ceiling as
    `PGOPTIONS="-c statement_timeout=<ceiling>s"` (dbt has no dry-run; the
    per-statement cap is the binding cost control) and accounts per-node
    execution time into the ledger.
  - The `[postgres]` extra now carries `dbt-postgres`.
  - Testing per the established connector template: a stateful fake connection
    (catalog + pg_stats registry, size-derived EXPLAIN costs, simulated timing,
    psycopg's real `QueryCanceled` on timeout), safety-spine extensions across
    all five families for the db-load paradigm, and an env-gated live
    integration suite (`DEX_TEST_PG_DSN`) against the seeded database from
    `scripts/postgres_seed.sql`. No cloud setup script: CI runs the suite
    against a free, keyless `postgres:16` service container, and
    `scripts/setup_postgres_dev.sh` stands up the same seeded database locally
    in Docker.

### Fixed

- `explore map` replica folding now recognizes the Snowflake and Postgres dev
  schemas (`snowflake.dev_schema`, `postgres.dev_schema`); previously only
  BigQuery's `dev_dataset` fed the fold, so a mapped Snowflake dev schema
  could inflate one real foreign key into duplicate edges.

## [0.1.4] - 2026-07-06

### Added

- **Snowflake connector**, the second billed cloud connector and the first on
  the compute-time paradigm. Explore, transform, and maintain run against
  Snowflake with the same guardrails as BigQuery, adapted to the cost
  inversion (metadata is free via SHOW commands; scans bill warehouse time):
  - Connection discovery, never prompting: a `connections.toml` entry pinned
    by `snowflake.connection_name`, the default connection, `SNOWFLAKE_*`
    environment variables (including workload-identity tokens, the keyless CI
    path), or a dbt profile. Only a coarse auth method is surfaced.
  - Warehouse-seconds budgets (`--budget`, `budget.ceiling`,
    `budget.session_ceiling`) with the credit translation shown on every cost
    surface, and dollars when `snowflake.credit_price_usd` is configured.
    Estimates are an honestly labeled heuristic (`estimate_quality:
    "heuristic"`; Snowflake has no dry-run) floored by the 60-second resume
    minimum on a suspended warehouse; the budget is hard-enforced regardless
    by a per-statement server-side `STATEMENT_TIMEOUT_IN_SECONDS`. Actual
    wall-clock seconds land in the `.dex/spend.jsonl` ledger as
    `billed_seconds`, kept separate from byte entries so paradigms never sum
    together.
  - Strict warehouse pinning: billed statements run only on
    `snowflake.warehouse`; a connection-default warehouse is never spent on.
    Every session is tagged `QUERY_TAG = 'dex'`.
  - Free-path inventory and profiling estimation from SHOW metadata; batched
    aggregate profiling with semi-structured degradation (VARIANT, OBJECT,
    ARRAY, GEOGRAPHY) and opt-in `SAMPLE SYSTEM` above
    `snowflake.max_full_profile_bytes`.
  - `transform init --connector snowflake`: a dbt-snowflake dev profile from
    the discovered connection (key-pair as a path, SSO as externalbrowser, a
    password only as an `env_var` reference, never a value), writing to a
    dedicated `dev_database.dev_schema` refused as a source, one thread, on
    the pinned warehouse. `transform build` accounts per-node execution time
    into the ledger.
  - The `[snowflake]` extra now carries `dbt-snowflake` and requires
    `snowflake-connector-python>=3.17` (workload-identity support).
  - Testing per the established billed-connector template: a stateful fake
    connection with simulated timing and real connector error types,
    safety-spine extensions across all five families for the compute-time
    paradigm, an env-gated live integration suite (`DEX_TEST_SNOWFLAKE_*`)
    against `SNOWFLAKE_SAMPLE_DATA`, and a scheduled keyless CI job
    (Snowflake workload identity federation, GitHub OIDC). One-time
    provisioning automated by `scripts/setup_snowflake_ci.sh`.

## [0.1.3] - 2026-07-05

Hardening pass from the first billed-connector dogfooding sessions (BigQuery):
the full explore, transform, and maintain loop on a real warehouse.

### Added

- `packages_yml` edit kind: author the project-root `packages.yml` (or
  `dependencies.yml`) through the normal `transform plan`/`apply` contract, so
  declaring a dbt package dependency is a reviewable, hash-pinned diff like every
  other edit instead of a hand-written file outside the guardrail. The edit must
  carry a `packages:` or `dependencies:` list; writes stay confined to the dbt
  project (arbitrary project-root files are still refused).
- `connect test --project` and `--dataset` (repeatable) for BigQuery: convenience
  overrides of the config target, applied in memory only (never written to
  `.dex/config.yml`), so a first smoke test works before a `bigquery:` block
  exists. They mirror DuckDB's `--path`.

### Changed

- `explore map` folds same-lineage duplicate relationships when a dev/replica
  dataset is mapped alongside its source. A replica's models mirror source
  entities and keys, which otherwise inflated one real foreign key into source,
  replica, and cross-dataset lookalike edges; the canonical (source-schema) edge
  is kept, the duplicates are dropped, and the summary notes how many objects
  mirror source lineage. The replica schema is recognized from
  `bigquery.dev_dataset` or structurally (a matching entity and column set in a
  second schema).
- The query firewall's PII refusal now points at an unflagged column that
  plausibly carries the same readable value (for example `inventory_items.product_name`
  when `products.name` is flagged), computed from the cache. The flag itself is
  never weakened and no value is ever surfaced; only the guidance improves.

### Fixed

- dbt subprocess path doubling: with a relative `dbt_project_dir`, `--project-dir`
  and `--profiles-dir` resolved a second time against the already-pinned cwd
  (`project/project`), which broke `transform build` and the `semantic define`
  parse gate on a clean project. The engine now passes absolute dbt CLI paths, so
  a relative project dir no longer needs a hand-edit to an absolute path.
- BigQuery cost estimates now fold in the per-query billing floor (10 MiB per
  referenced table). The dry-run estimate summed raw scanned bytes and ignored
  the floor, so on small data (and fan-out commands like `maintain check`) it read
  far below what must be approved and produced a ladder of budget rejections. The
  surfaced estimate now reflects what BigQuery will bill, so the budget the agent
  proposes clears in one step.
- `maintain` no longer reports phantom dimension-cardinality drift from an
  approximate baseline. It compares an exact current count against the snapshot's
  distinct count, which for a low-cardinality categorical dimension is a
  HyperLogLog estimate; a delta within the sketch's error band is now suppressed
  as noise (the band scales with cardinality, so a genuine new category at low
  cardinality still fires, and an exact baseline still fires on any change).

- `transform init --connector snowflake` on a workload-identity connection
  now refuses with the working alternatives named (key-pair or SSO via
  `snowflake.connection_name`) instead of rendering a profile that references
  a `SNOWFLAKE_PASSWORD` that cannot exist. Stable dbt-snowflake does not
  support workload identity yet; the engine paths (explore, maintain, query)
  are unaffected. Surfaced by the first scheduled Snowflake integration run,
  where the whole suite authenticates keylessly.
- The live `connect test` assertion that no identity crosses the envelope now
  checks identity-shaped keys and credential values instead of a raw username
  substring, which false-positived when the CI username (`DEX_CI`) was a
  substring of the scratch database and warehouse names the envelope
  legitimately reports.

## [0.1.2] - 2026-07-04

### Added

- Maintain: the drift-detection and reconcile engine, closing the ETM loop. It
  compares current reality against the `.dex/snapshot.json` baseline on four
  axes and proposes the fix.
  - `maintain snapshot` captures the baseline: it pins the `.dex/` map (so the
    grain baseline is the exact-distinct verdicts `explore map` computed) plus
    per-layer fingerprints of the dbt project's definitions (file hashes,
    source declarations, semantic models and metrics with their referenced
    columns). Fingerprinting the definitions, not the compiled manifest, keeps
    the baseline stable across dbt versions. Without a cache it captures a
    metadata-only baseline and says the grain and cardinality axes have nothing
    to diff against.
  - `maintain schema` (structural: columns and tables added, dropped, retyped,
    renamed; nullability; dangling sources) and `maintain volume` (freshness:
    row counts that collapsed, emptied, or spiked) read metadata and are free
    on every connector.
  - `maintain grain` (lost key uniqueness and increased join fanout, from exact
    distinct counts and the verified overlap probes) and the categorical
    dimension-cardinality half of `maintain semantic` scan the warehouse, so on
    a billed connector they run the same `--confirm --budget` handshake as
    `explore profile`. `maintain semantic` also does the free half: definition
    changes against the baseline, dangling references, and impact analysis
    tracing warehouse drift through to the affected models and metrics.
  - `maintain check` sweeps every axis, ranked by blast radius (severity plus
    the count of impacted models and metrics). On a billed connector it is
    two-phase: the free axes complete immediately and their findings ride along
    in the `needs_confirmation` envelope with one combined estimate for the
    scanning axes.
  - `maintain reconcile` proposes the fixing edits as a stored plan of
    reviewable diffs, each tagged `mechanical` (a schema re-scaffold of a
    dex-generated staging model) or `advisory` (a decision surfaced, at most
    backed by a visibility test). Applied with `transform apply <plan-id>`, so
    the human-edit conflict handshake is inherited; reconcile itself writes
    nothing.
  - New-categorical-value detection is a cardinality delta only: no dimension
    value is ever stored in `.dex/` or surfaced in the envelope (naming a new
    value is left to a firewalled `explore query`).
- `.dex/drift.json`: a non-canonical cache of the last detection report, so
  `reconcile` reads what `check` found instead of re-scanning; axes merge across
  focused runs but are dropped when the baseline changes.

## [0.1.1] - 2026-07-04

The first cloud connector: the full explore and transform loop runs on BigQuery
with hard cost guards, alongside the existing DuckDB path.

### Added

- BigQuery adapter (`--connector bigquery`, behind the `[bigquery]` extra):
  free API-metadata inventory (never `INFORMATION_SCHEMA`), batched aggregate
  profiling with nested-type (`STRUCT`/`ARRAY`/`JSON`) handling, metadata-only
  degradation for partition-filter-required tables, and opt-in `TABLESAMPLE`
  block sampling for very large tables (`bigquery.max_full_profile_bytes`).
- Credential discovery for BigQuery: Application Default Credentials only
  (user, service account, impersonated, or federated), never a prompted or
  pasted key; the project resolves from `.dex/config.yml`, the environment,
  the ADC default, or a dbt profile, and every failure names the fix.
- Bytes-scanned cost guards: every billed command is estimated with free
  dry-runs and returns `needs_confirmation` until re-issued with
  `--confirm --budget <bytes>`; every job carries a server-side
  `maximum_bytes_billed` cap; billed bytes land in a `.dex/spend.jsonl` ledger
  (byte counts and statement hashes, never SQL text); and
  `budget.session_ceiling` bounds cumulative spend per UTC day against that
  ledger. Over-ceiling estimates are refused outright and confirmation cannot
  override them.
- `bigquery:` config block (`project`, `datasets` allowlist supporting
  qualified `project.dataset` entries such as public datasets, `location`,
  `dev_dataset`, `max_full_profile_bytes`).
- `transform init --connector bigquery`: renders a dev-only dbt profile with
  `method: oauth` (ADC, no secrets), pointed at a dedicated dev dataset that
  is refused when it collides with a source dataset; `transform build` on
  BigQuery requires `--confirm` with a `--budget`, inherits the profile's
  per-statement `maximum_bytes_billed` cap, and records billed bytes from
  dbt's run results into the spend ledger. The `[bigquery]` extra now carries
  `dbt-bigquery`.
- Live BigQuery integration suite (`tests/integration/`), gated on
  `DEX_TEST_BQ_*` environment variables and skipped otherwise, reading public
  datasets with per-query byte ceilings; a scheduled `integration.yml`
  workflow authenticates via Workload Identity Federation (no stored keys).
- Safety-spine coverage for the billed paradigm: SELECT-only in the BigQuery
  dialect (scripting, `MERGE`, `EXPORT DATA`, `CALL` refused), the
  unconfirmed-never-executes and over-ceiling-cannot-confirm guarantees, the
  server-side cap on every job, PII firewall checks for BigQuery
  value-carrying aggregates (`ANY_VALUE`, `ARRAY_AGG`, `STRING_AGG`,
  `TO_JSON_STRING`), secret-free generated profiles, and a sanitizer-checked
  capabilities payload (principal type only, never an identity).

### Changed

- Explore envelopes on billed connectors now stamp the preflight `cost` and
  report actual spend under `data.spend`; `connect test` reports the
  connector's cost paradigm and performs a real API round-trip (a stale
  credential no longer reports a healthy connection).
- The query firewall and `explore query` now parse in the active connector's
  SQL dialect instead of assuming DuckDB.
- Relationship verification probes are authored in portable SQL and transpiled
  per connector (BigQuery lacks `FILTER (WHERE ...)`).

## [0.1.0] - 2026-07-03


Hardening pass from two same-day dogfooding sessions across the full
explore/transform/semantic loop. The theme: stop layers from vouching for
something they did not fully check, and stop assuming a repo with nothing already
in it.

### Added

- `transform deps`: install or refresh dbt packages (repo-confined, no warehouse
  spend, no cost gate). `transform build` now also runs `dbt deps` automatically
  when the project declares packages but `dbt_packages/` is missing, so a project
  with dependencies builds on the first try.
- `semantic plan`: accepts a mix of new and existing names in one payload and
  classifies per name, reporting `defined` and `updated`, so one logical change no
  longer forces separate define and update calls.
- Authoritative validation for semantic plans: beyond MetricFlow's schemas, the
  engine resolves every metric input (ratio and derived inputs must reference
  metrics, not measures) and runs the emitted YAML through dbt's own parser against
  a throwaway copy of the project before the plan is stored. A plan that cannot
  parse is never stored. When dbt is unavailable the check degrades to a warning;
  `--no-parse` skips it.
- `transform plans`: list stored plans, pending and applied, newest first.

### Changed

- `explore map` no longer caps silently: past 50 objects it profiles the top
  `profile_top_n` (default 25) by rank and states the cutoff and `skipped_count` in
  the summary. On a re-map, objects outside this run's top set carry their prior
  profiles forward (`carried_forward_count`), each stamped with its own
  `profiled_at`, so coverage accumulates across runs.
- `transform apply` with no plan id applies the latest unapplied plan of any kind
  (semantic plans included), absorbing the one behavior `emit dbt` used to add.

### Removed

- The `emit` command group is gone. `emit dbt` was a redundant spelling of
  `transform apply` for semantic plans; its only distinct behavior (default to the
  latest unapplied plan) now lives on `transform apply`, so a stored semantic plan
  is applied the same way as any model plan. `emit osi` and the dormant OSI
  exporter (`exporters/`, the pinned `osi-schema.json`, and the OSI reference docs)
  are removed with it: dex reasons over the dbt project and authors into it
  directly, and does not project the model back out into other formats. This is a
  deliberate contract break, taken while pre-1.0; update any `emit dbt` call to
  `transform apply`. The base `jsonschema` dependency, which only the OSI validator
  used directly, is dropped.

### Fixed

- False "grain unknown" verdicts: approximate distinct counts could overshoot a
  genuinely unique column and hide a real key. Profiling now escalates near-unique
  columns to an exact `COUNT(DISTINCT)` (batched, read-only, bounded per table),
  and only an exact count is allowed to confirm a key or a table's grain.
- dbt subprocesses now pin their cwd to the project dir, so a relative `path:` in
  `profiles.yml` resolves inside the project instead of silently creating a stray
  empty database at the caller's shell cwd. A missing dev DuckDB database is an
  actionable refusal when the project reads from sources, a warning otherwise.
- Build failure envelopes surface the real cause: `errors[0]` carries the first
  actual dbt message, the rest land in `warnings`, deduplicated and per-entry
  capped, with a pointer to the full log when anything was trimmed (previously the
  cause was buried under kilobytes of duplicated tracebacks).

## [0.1.0a6] - 2026-07-03

### Added

- `transform init "<name>" --connector <c>`: engine-owned dbt project bootstrap,
  so an empty repo no longer hits a wall on step one. Renders a deterministic
  skeleton (`dbt_project.yml`, `models/staging/` and `models/marts/`, a
  project-local `profiles.yml` with a single duckdb `dev` target wired to the
  known warehouse) and records `connector`, `dbt_project_dir`, and
  `dbt_target: dev` in `.dex/config.yml`, all reported as create diffs. Strictly
  additive: refuses wherever a dbt project already exists. Unlike the read-only
  commands, init never falls back to a default connector (it bakes the connector
  into the generated profile): `--connector` wins, a committed `connector:` in
  `.dex/config.yml` is accepted and attributed in the envelope, and bare init is
  an error listing the valid connectors. DuckDB is the supported connector
  today; the cloud connectors return an actionable not-yet-supported error until
  their dbt adapters ship.
- Safety-spine coverage for init: refuses over an existing project, no connector
  fall-through, the generated profile is dev-only with no prod-named target and
  no secret-like keys, and the generated project round-trips through the loader
  and a real gated `dbt build`.

### Changed

- `.dex/config.yml` writes now persist only fields that were explicitly loaded
  or assigned, so the committed file records choices instead of every engine
  default.

## [0.1.0a5] - 2026-07-03

The authoring half of the loop goes live on DuckDB. `transform plan|apply|build`,
`semantic define|update`, and `emit dbt` now do real work; `maintain`, `emit osi`,
and `viz preview` still report `not_implemented`.

### Added

- The dbt project reader/writer (`dbt_project.py`): loads `dbt_project.yml`, the
  source files under the model paths, and `target/manifest.json` when compiled;
  resolves profile targets to name and adapter type only (credentials never leave
  the engine); writes plan edits back all-or-nothing with sha256 conflict
  detection, so a human edit made after planning is surfaced as a diff and never
  overwritten.
- Transform plans: agent-authored edits arrive via `--edits-file <path|->` (JSON:
  `{"edits": [{"path", "kind", "content"}]}`), are validated per kind (model SQL
  must be a single read-only SELECT once jinja is stripped; YAML must parse;
  semantic YAML is validated against MetricFlow's schemas via
  dbt-semantic-interfaces), diffed against the current project, and stored under
  `.dex/plans/<plan-id>.json`. Plan ids are content-addressed, so re-planning the
  same change is idempotent.
- `transform plan --scaffold <table>` (repeatable): deterministic staging
  skeletons (`stg_<table>.sql`, per-model YAML, one shared sources file) from the
  `.dex/` cache, with key tests and PII flags propagated into column `meta`,
  never example values.
- `transform build`: dev-target `dbt build` as an isolated subprocess with
  `--target`/`--select`, summarized from `run_results.json` (no raw log text in
  the envelope). Prod-looking targets (`prod`, `production`, `prd`, `live`,
  `release`, `main`) are refused outright, before the cost gate, and config
  cannot whitelist them.
- The cost guard (`guards/cost_guard.py`): preflight-before-spend with a strict
  order (over-ceiling blocks even when confirmed; billed paradigms require a
  ceiling; unconfirmed commands return `needs_confirmation` with the cost).
  DuckDB is free but the confirm handshake still gates `transform build`.
- Semantic authoring: `semantic define` refuses names already in the project,
  `semantic update` requires them; `emit dbt [plan-id]` applies the semantic
  plan's YAML (latest unapplied by default) through the same conflict-checked
  write path.
- Unified-diff rendering (`diffs.py`) feeding the envelope's `diffs` field, and a
  `needs_confirmation` envelope builder.
- `dbt_project_dir` in `.dex/config.yml` to pin the dbt project when discovery
  would be ambiguous.

### Changed

- Transform logic moved into its own `transform/` package (commands over pure
  engine modules), mirroring the `explore/` layout; the pre-refactor top-level
  stubs (`transform.py`, `semantic.py`, and the explore-era orphans) are removed.
- The three transform-touching safety-spine tests (prod-target refused,
  cost-guard binds, changes-are-diffs) are now real assertions instead of
  `xfail` placeholders, joined by an apply-refuses-overwrite case.

## [0.1.0a4] - 2026-07-02

### Added

- `explore query "<SELECT ...>"`: guarded ad-hoc SQL. The agent authors the
  query; the engine's new query firewall refuses or bounds it. Values may cross
  the envelope only from profiled, PII-cleared columns (every value path from a
  flagged column must pass through a measuring aggregate such as COUNT or AVG;
  MIN/ANY_VALUE/STRING_AGG and unknown functions fail closed). Results are
  columnar and hard-capped (rows, cell width, payload bytes, wall time), with
  every cut announced. Requires the `.dex/` cache, so profiling precedes probing.
- `.dex/queries.jsonl`: an audit log of every query decision (allowed, refused,
  failed) with SQL text and counts, never result values.
- `--verify` on `explore relationships` and `explore map`: measures each
  inferred join with one aggregate overlap probe and adjusts its confidence;
  relationships now carry `verified` and `orphan_fraction`.
- A probe playbook shipped with the `explore` skill: recipes mapping common
  analyst questions to effective, firewall-friendly probe shapes.
- Configurable `query:` limits in `.dex/config.yml` (`max_rows`,
  `max_cell_chars`, `max_payload_bytes`, `timeout_seconds`).

### Changed

- The boundary guarantee is stated precisely: nothing reaches agent context
  except through the sanitized envelope; credentials never, and data values only
  from profiled, PII-cleared columns, bounded and capped. Previously the docs
  said "raw rows never cross", which the guarded query path deliberately
  refines.
- The adapter protocol gains `run_query` (bounded, watchdog-interrupted
  execution of firewall-approved SQL); DuckDB implements it, cloud stubs do not
  yet.

- PII detection catches common name and contact columns, not just exact tokens:
  bare `name` and generic `*_name` columns (with a denylist of technical
  qualifiers like `table_name`), camelCase names (`firstName`), and free-text
  fields (`comments`, `notes`, `message`, `feedback`) under a new `free_text`
  category. Every new flag suppresses min/max the same way existing categories do.
- Grain and data-quality interpretation in `explore profile` and `explore map`:
  a non-unique id column now produces an explicit fan-out warning with the
  duplicate count, a table with no candidate key reports "grain unknown", and
  `profile` populates `candidate_keys` and `grain` (previously `map`-only).
- `explore relationships` and `explore map` envelopes carry `notes` explaining
  what inference examined, so an empty relationships array is distinguishable
  from "did not try".
- `explore profile` accepts comma-separated object lists in addition to
  space-separated ones.

### Changed

- Relationship inference now recognizes camelCase foreign keys (`raceId`),
  strips warehouse-layer prefixes (`raw_`, `stg_`, `dim_`, ...) when matching
  parent tables, matches parents keyed on `<entity>Id` / `<entity>_id` (not just
  `id`), and refines confidence with distinct-count and numeric-range
  containment from the aggregates already profiled. A parent whose key is not
  unique still yields the join at reduced confidence instead of being dropped.
- The `.dex/` cache schema version is now 2 (new `free_text` PII category).
- The skill wrappers drop `VIRTUAL_ENV` from the engine subprocess environment,
  silencing uv's mismatch warning on every call.
- The `explore` skill description triggers on casual, artifact-first prompts
  ("what's in my duckdb") in addition to analyst phrasings.

## [0.1.0a3] - 2026-07-01

### Changed

- Skill wrappers pin only the engine version; the connector extra is now selected
  at runtime from the active connector (an explicit `--connector`, then
  `.dex/config.yml`, then DuckDB), so a published release is connector-neutral
  instead of hard-coded to `[duckdb]`. The release tooling verifies the version
  pin rather than a connector-specific string.

### Added

- An `all` extra on `exmergo-dex-core` that installs every connector at once, for
  users who drive more than one warehouse. The light default and the `[duckdb]`
  on-ramp are unchanged.

## [0.1.0a2] - 2026-07-01

The ETM taxonomy correction. The three motions are now Explore, Transform, and
Maintain (previously Explore, Transform, Model). Explore remains the only live
stage; Transform and Maintain report `not_implemented` until they land.

### Changed

- The tagline and third motion: **Explore. Transform. Maintain.** "Model" is
  retired as a verb because it is overloaded (dbt model, data modeling, semantic
  model, LookML, ML); the ETM acronym is preserved.
- Semantic-layer authoring folds into the `transform` skill as a first-class
  capability. There is no separate `model` skill; both dbt SQL models and dbt
  semantic models are authored as reviewable diffs to the dbt project.
- Reconcile is promoted from an unnamed cross-skill behavior to the `maintain`
  skill, now backed by a real command group: `snapshot` (baseline), `check`
  (sweep), the per-axis detectors `schema` / `grain` / `semantic`, and
  `reconcile` (propose fixing diffs). Detection is read-only; only reconcile
  emits diffs. Manual and free; continuous, governed maintenance stays the
  commercial product.
- The engine CLI renames the `model` command group to `semantic`
  (`semantic define|update`), removing the "model" overload from the surface.

## [0.1.0a1] - 2026-06-30

First public alpha. The Explore stage of the ETM loop runs end to end on DuckDB;
the rest of the loop is scaffolded and reports `not_implemented` until it lands.

### Added

- Explore on DuckDB, fully read-only: ranked inventory, selective column
  profiling, PII flagged as (column, category, confidence) with no example
  values, and inferred plus declared relationship discovery.
- The dex-core command contract and sanitized JSON stdout envelope; credentials
  and raw rows never cross the boundary.
- The dbt project as the source of truth, with a non-canonical `.dex/` cache for
  exploration artifacts and the reconcile snapshot.
- A dormant OSI exporter validated against a pinned `osi-schema.json`; no OSI is
  emitted in this release.
- The Tier-1 safety spine: read-only enforcement, SELECT-only generation,
  prod-target refusal, cost preflight before any spend, PII flagged not
  surfaced, and propose-don't-impose diffs.
- The three skills (`explore`, `transform`, `model`) with thin `uv run` wrappers
  pinned to the engine.
- The Tier-2 agent-eval harness (`evals/`): triggering, output-quality, and
  uplift-over-baseline scoring behind a swappable agent backend.
- Release pipeline: tag-derived versioning via hatch-vcs, wrapper-pin coupling
  verification, and PyPI publishing through Trusted Publishing (OIDC).

### Not yet implemented

- The Transform, Model, and Reconcile stages of the loop.
- The cloud and operational connectors (BigQuery, Snowflake, Databricks,
  PostgreSQL) and their cost paradigms.
