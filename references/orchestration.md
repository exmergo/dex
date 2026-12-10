# Orchestration

Dex authors a dbt project and checks it, and an orchestrator runs it in
production. This document is where that layer is described for readers of the
repository. Dex never runs production.

So far this is configuration, the Dagster component and its diagnosis sensor,
and one library reader: `dex config` validates and edits the block below, the
component applies a schedule file in a Dagster project (see "The Dex dbt
component" below), its sensor writes each failing dbt test's cause onto the
test's asset (see "The diagnosis sensor"), and the run-history reader
(see "Reading Dagster's run history") reads the instance the block names,
though no command calls it yet. `dex transform orchestration eject` writes
the component out as Python a team owns (see "Ejecting the component").
Deriving the schedule file from declarations, authoring the orchestration
project, and `maintain` reading run history as an incident source are still to
come; until then, setting `vendor: dagster` or a
schedule changes what the skill wrappers install and nothing else.

## The `orchestration:` block

`.dex/config.yml` says where a project's orchestration lives and what its
defaults are, under `orchestration:`. Every key is optional, and a repository
that writes none has orchestration off.

```yaml
orchestration:
  vendor: dagster
  path: orchestration
  default_schedule:
    cron: "0 5 * * *"
    tz: UTC
  deadline_lead: 2h
  scheduled_checks_cron: "0 3 * * *"
  instance:
    url: http://localhost:3000/graphql
    token_env: DAGSTER_CLOUD_API_TOKEN
  observation:
    enabled: true
    minimum_interval: 15m
```

| Key | Default | What it is |
|---|---|---|
| `vendor` | unset | The orchestrator. `dagster` is the one Dex drives, read case-insensitively. Unset is orchestration off, and the skill wrappers install the `[dagster]` extra only where it is `dagster`. |
| `path` | `orchestration` | The orchestration project's folder, relative to the repository. |
| `default_schedule` | `{cron: "0 5 * * *", tz: UTC}` | When a model runs that nothing declares a deadline or a lag for, and the zone a capture-lag trigger takes. |
| `deadline_lead` | `2h` | How long before a declared freshness deadline its build is triggered. |
| `scheduled_checks_cron` | `"0 3 * * *"` | When the checks tagged to run on a schedule, rather than on every build, run. |
| `instance` | `{url: null, token_env: null}` | The orchestrator's API, and the environment variable its token is read from. |
| `observation` | `{enabled: true, minimum_interval: 15m}` | Whether observed sources are probed, and no more often than how often. A day divided by the interval is the probes a day a plan prices. |

What each refuses, and why:

- **A cron is five fields:** minute, hour, day of month, month, day of week.
  Each field takes `*`, a number, a range, a list and a step over a range
  (`*/15`, `0-30/10`), and the month and weekday fields take their
  three-letter names. A macro (`@daily`), a sixth field and the extensions
  `L`, `W`, `#` and `?` are refused, because cron dialects disagree on them
  and a schedule has to mean one thing to Dex and the orchestrator alike. A
  refusal names the setting, the line and the field at fault.
- **A time zone is an IANA name**, read the way a declaration's deadline
  `timezone` is read: `Europe/Rome` loads, and `CET+1` does not.
- **A duration is the declarations' grammar**, a whole number and one of
  `s`, `m`, `h`, `d` or `w`, stored in the largest unit that divides it
  (`120m` is `2h`, and `config get` shows what was written beside it).
- **`deadline_lead` is under a day.** Dagster refuses a freshness window
  longer than the smallest interval between a deadline's ticks, which is a day
  for any daily or weekday deadline, and it refuses it when the code location
  loads in production. So `24h` (or `1d`) is refused here, and `23h` loads.
- **`path` stays inside the repository's own folders.** An absolute path,
  `..`, a backslash and a glob are refused, and so are the repository root
  (`.`) and anything under `.dex/` or `.git/`, in any case (`.GIT/hooks` is
  git's hooks folder on a case-insensitive filesystem). Where the folder
  exists, a symbolic link that leads out of the repository, to its root, or
  into `.dex/` or `.git/` is refused too.
- **`instance.url` is a plain API base:** http or https, naming a host, with
  no user, password, query string or fragment, since this file is committed.
- **`instance.token_env` is a name, not a token.** It names the environment
  variable the token is read from at run time, in upper case, digits and
  underscores. The setting's own name reads as a credential's, so it is the
  one setting the credential-name rule names as an exception: it is written,
  read and shown by `dex config` like any other. A value that is not a
  variable's name, or that reads as a key (a part of sixteen or more
  characters holding a digit, as an AWS access key id does), is refused as
  credential-like, and no refusal repeats it. Anything credential-like
  beneath the block is refused as it is anywhere else in the file.

The block holds no store. What dex runs inside an orchestrated run (its checks
and probes, which go through dex's cost gate) spends through the repository's
own store, the one `cache.backend` selects. In development, where an
orchestrator's default launcher runs every run as a process on one machine,
that puts it under the same cumulative ceiling as the agent session that
started it; a `dbt build` the orchestrator runs directly does not pass through
dex's gate and is not in its ledger. The store's `lock_scope` (`host` for the shipped
file-backed stores; see `references/storage.md`) says how far that holds, and
`connect test` reports it. Production has no session to bound: there the
per-command ceiling, which dex hands the warehouse with every statement it runs
in each worker, and a schedule priced on the plan bound the spend (a `dbt build`
the orchestrator runs directly is capped only by whatever its profile sets,
which may be nothing; `transform preflight` reports whether a cap binds). A `store` key here is reported as
having no effect.

An unknown key under `orchestration:` rides every envelope's `warnings` with
the key it was probably meant to be, as anywhere else in the file. `dex config
get|set|unset|validate` cover the block through the same in-place editor as
every other setting.

## Reading Dagster's run history

`exmergo_dex_core.maintain.dagster_runs.read_dagster_runs` reads the newest runs
of the instance `orchestration.instance.url` names, through Dagster's GraphQL
API. Open-source Dagster and Dagster+ serve the same schema; only the endpoint
and the token differ. Where `orchestration.instance.token_env` is set, the token
is read from that variable when the read runs and sent in the
`Dagster-Cloud-Api-Token` header, as Dagster+ expects; an unset `token_env`
sends none, and a `token_env` naming a variable that is unset or empty sends
nothing at all (`token_missing`). The token is a header on the request and
nothing else: no result holds it.

- **Read-only, with a field allowlist.** Two queries, and nothing else: the
  runs (`runsOrError`) and the executions of their checks
  (`assetCheckExecutions`). They name a run's id, status, start and end times,
  the asset keys it selected, the checks it planned or evaluated (an asset key
  and a check name each), and each check execution's run id and status. Never
  an event message, error or stack text, run config or tag. Every query is
  held to the allowlist before it is sent, and anything but one plain `query`
  is refused, so no mutation can leave.
- **Bounded by a run count**, never a time window, as the Elementary read is:
  20 runs by default, at most 2,000. Asking for more is cut to 2,000 and the
  cut is counted. The checks whose executions are read are bounded the same
  way (500), and counted when cut.
- **Typed readings.** Counts are `Count` and shares `Ratio`
  (`exmergo_dex_core.readings`). A measured count serializes as a bare integer
  and an unmeasured one as `{"status": "unchecked", "reason_code": "<code>"}`;
  a measured ratio as `{"numerator": n, "denominator": d}`. Neither can be
  built from `None`.
- **A failed read is a reason, never an empty history.** `unreachable` (nothing
  answered, or a gateway error in front of the instance), `token_refused`
  (HTTP 401 or 403), `schema_unrecognised` (an answer outside the schema the
  reader knows, GraphQL's own errors included), `instance_error` (Dagster
  answered with its own error type), `instance_unconfigured` and
  `token_missing`. Each leaves every count unchecked and no runs, and no text
  the instance sent is kept.
- **A commit comes from two named tag keys and no other tag** (#1732):
  `dagster/git-sha` (Dagster+) and `dex/git-sha` (the Dex component's stamp),
  in that precedence. `Run.tags` takes no argument, so asking for it returns
  every tag a run carries, which the allowlist forbids. The read is in two
  steps instead: the values those two keys hold across the instance
  (`runTagsOrError(tagKeys: ...)`, at most 500), then, for each value that is a
  hexadecimal object name, which of the read's runs carry it (`runIdsOrError`
  filtered by run id and tag, 50 values a request). A value that is no commit
  is dropped unasked. A commit read that fails, or holds more than 500 values,
  leaves every run's commit unknown and `commits_read` unchecked with the
  reason (`commit_values_cut` for the bound), and the runs stand.
- **The component stamps the commit and names the run to dbt** (#1732). Each
  step the Dex component runs tags its run `dex/git-sha` (where the run does
  not carry it already) with `DAGSTER_CLOUD_GIT_SHA`, else the repository's
  `HEAD`, else nothing, and runs dbt with `ORCHESTRATOR=dagster` and
  `JOB_RUN_ID=<run id>`, so Elementary records the run on the invocation. The
  graph file names the dbt test each check runs (`checks[].unique_id`).
  `maintain incidents` reads the history as its third source
  (`references/incidents.md`).

## The schedule file, `dex_schedule.yml`

The schedule file is what an orchestration project applies: one entry per
model and per source, plus `jobs`. It is generated at plan time from the
declarations, and a person may edit it; the component applies it as it stands
and derives nothing. Version 1:

```yaml
version: 1
entries:
  - model: stg_shipments
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
    freshness:
      kind: materialized_by
      deadline_cron: "0 7 * * *"
      lower_bound_delta: 2h
    evidence: {kind: declaration, field: freshness.deadline, basis: capture}
  - model: stg_orders
    trigger: downstream
    freshness: {kind: materialized_within, fail_window: 1d, warn_window: 12h}
    evidence: {kind: consumer}
  - source: shop.shipments
    trigger: observation
    probe: {rung: metadata, column: loaded_at}
    evidence: {kind: declaration, field: loaded_at_field}
jobs:
  - name: dex_scheduled_checks
    cron: "0 3 * * *"
    tz: UTC
    select: "tag:dex_scheduled"
```

| Key | What it is |
|---|---|
| `model` or `source` | What the entry is for: a model as dbt names it, one version of a versioned model by its label (`dim_customers.v2`, and the bare name for the version an unversioned `ref()` resolves to), a source as `<source name>.<table name>`. |
| `trigger` | `on_cron`, `downstream` or `none` for a model; `observation` or `none` for a source. |
| `cron`, `tz` | An `on_cron` entry's five-field cron and its IANA zone. `tz` is the entry's one zone, read for its trigger and its freshness policy alike. |
| `freshness` | `kind: materialized_by` with `deadline_cron` and `lower_bound_delta`, or `kind: materialized_within` with `fail_window`, an optional `warn_window`, and an optional `margin` (shown, applied to nothing). Durations are the declarations' grammar (`2h`). |
| `probe` | An `observation` source's probe: `rung` (`metadata`, `pruned` or `scan`) and the `column` it reads, which `pruned` and `scan` need. |
| `evidence` | Where the entry came from: `declaration` (with its `field`, and a `basis` of `business` or `capture`), `default` or `consumer`. |
| `not_carried` | Declaration fields the entry could not carry. |
| `partitions` | Left out or null in this release. |
| `jobs` | Scheduled jobs, each a `name`, `cron`, `tz` and dbt `select`ion. Read and checked; what runs them is still to come. |

The file refuses to load, naming the entry, on: a `version` other than `1`; a
`trigger`, freshness `kind`, probe `rung` or evidence `kind` this version does
not read; a key it does not read; a key written twice; two entries for one
model or source; `materialized_by` without `deadline_cron` or
`lower_bound_delta`, or with no entry `tz` to read the deadline in; a `tz` (or
`timezone`) anywhere inside `freshness`; `on_cron` without `cron` or `tz`; a
`cron` on any other trigger; a `tz` on a `downstream` or `observation` entry; a
zone that is not an IANA name; `observation` without a `probe`, or a `probe` on
anything else; a value for `partitions`; and any `{{` in the file, comments
included, since nothing renders it. Only structure refuses: whether a trigger
reaches its window is judged at plan and at verify.
`exmergo_dex_core.orchestration_schedule` is the reader, and needs no Dagster.

## The Dex dbt component

`exmergo_dex_core.dagster.DexDbtProjectComponent` (the `[dagster]` extra) is
`dagster_dbt.DbtProjectComponent` plus the schedule file, configured in
`defs.yaml`:

```yaml
type: exmergo_dex_core.dagster.DexDbtProjectComponent
attributes:
  project: "{{ context.project_root }}/../dbt"
  schedule: "{{ context.project_root }}/dex_schedule.yml"
  target: "{{ env.DBT_TARGET }}"
  store: {backend: filesystem}
```

`store` names a backend dex ships (`filesystem`, `sqlite`), a dotted path, or
one an installed plug-in registers; left out, it is the repository's
`cache.backend`. A plug-in backend whose secret lives in the environment names
the variable with an option ending in `_env`, for example
`{backend: <plug-in>, dsn_env: DEX_STORE_DSN}`; the `[dagster]` extra ships no
such backend.

What it applies to each model an entry names:

- `on_cron`: `AutomationCondition.on_cron(cron, cron_timezone=tz) &
  AutomationCondition.all_deps_blocking_checks_passed()`, with `.ignore()` over
  every dbt source that no `observation` entry names. Nothing
  materializes or observes such a source, so it is never newly updated, and
  `on_cron`'s `all_deps_updated_since_cron` would never be true for a model
  reading it. An observed source stays in the condition, so its consumer still
  waits for new data. Every unobserved source is ignored, not only the model's
  own parents, because a `downstream` parent evaluates this condition against
  its own parents.
- `downstream`: `AutomationCondition.any_downstream_conditions()` (beta in
  Dagster; the `[dagster]` extra pins its floor). `none`: no condition. A model
  with no entry keeps the stock component's spec.
- `freshness`: `FreshnessPolicy.cron(deadline_cron, lower_bound_delta,
  timezone=tz)` or `FreshnessPolicy.time_window(fail_window, warn_window)`. A
  policy Dagster's own validation refuses (a lower bound longer than the
  deadline's interval) refuses to load, naming the entry.
- every dbt test's check is blocking exactly when the test's `severity` is
  `error` (the default). `on_cron` alone waits only for a parent to update, and
  a parent whose error-severity test failed has updated, so it is the
  `all_deps_blocking_checks_passed()` in a child's condition that stops the
  child after the failure; a `warn` test never stops it.

An entry naming a model or source the manifest does not have refuses to load,
naming it.

**The graph file.** At load the component writes `dex_schedule.graph.json`
beside the schedule file: each asset's key, its dependency keys (a `ref()` of a
versioned model is the latest version's key), its entry's text as the schedule
file wrote it, the source keys its trigger ignores, and its checks with whether
each blocks; each source's key and entry text; the unobserved sources; and the
schedule file's digest. Text as written, never a parsed condition or policy, so
the file cannot become a second reader that disagrees with the first, and a
plan reads it with no Dagster import and no connection. It is rewritten only
when it changes, and a write that fails (a read-only file system in a deployed
code location) is logged as a warning and never stops the load. Once the project
is ejected (`dex_ejected.yml` at its root) nothing writes it, so `maintain
incidents` does not read the one left behind (`graph: ejected`, with a warning).

**What it never does:** derive anything at load, call a Dex write verb, or read
a value from the warehouse.

**Templates.** The attributes may hold `{{ context.project_root }}`, and, in
`target`, `project` or `schedule` only, `{{ env.NAME }}` where `NAME` is a
`DEX_` or `DBT_` variable that is not credential-like (no part of it reads as a
password, token, key, DSN, URL or connection). Any other template (another
variable, a variable anywhere else, such as a `translation` description that
Dagster's UI would show, a block, a filter, the deprecated
`{{ project_root }}`) refuses to load, without repeating it. That is how a
deployment sets its own dbt target without its own `defs.yaml`. The component
file holds `type` and `attributes` only: `post_processing` and
`template_vars_module` refuse to load, since either could apply a condition or a
template variable beside the schedule. Dagster imports a `template_vars_module`
before the component is asked to load, so the refusal stops the code location
loading; it does not stop that module's import. The rule has one home,
`exmergo_dex_core.orchestration_templates`, with no Dagster import, so the
component and `transform classify` read a component file the same way.

**At load** the component builds an engine in values-free mode, under the
lower of the committed `budget.session_ceiling` and any cap the host already
pinned, on the store `store` names (`backend` and the backend's non-secret
options; the repository's `cache.backend` where it is left out). A secret is
named by an option ending in `_env`, which holds a variable's name and is read
where the backend runs; a connection string (a URL, or libpq's
`password=` form) or a credential-like option name, at any depth of the options,
is refused without being repeated, and a backend that refuses to build is named
with its message withheld, since it may repeat an option. The engine is the
component's `engine` attribute, and a Dex call made in the code location goes
through it. In a `deployment` load the component also sets
`DEX_RESULT_MODE=values_free` and `DEX_SESSION_CEILING_CAP` for the process.
Only the `dex` CLI reads those two variables: a `dex` command the process runs
inherits both. A library caller constructing its own engine does not, and pins
both itself, `DexEngine(result_mode="values_free",
session_ceiling_cap=component.session_ceiling_cap)`. The process's cap is the
lowest of every repository a deployment load in it pinned, never above the
host's own `DEX_SESSION_CEILING_CAP`; each component's own engine keeps its own
repository's cap, and a later load never reads an earlier load's value as the
host's.

**Two load modes.** `deployment`, the default for every `dg`, daemon or code
server load, refuses when the dbt target is a dev target Dex builds into (`dev`
or `dbt_target`), so a production deployment cannot write into Dex's dev
namespace, and refuses a load that names no target, since a profile's default
may be that dev target. `dev_build` requires the dev target (as `transform
build` does) and is selected only in-process by Dex's own build; no attribute,
environment variable or flag selects it. The component finds the repository's
`.dex/config.yml` at or above the dbt project, and refuses to load without
one.

## The diagnosis sensor

When a dbt test fails in a Dagster run, the cause is on the asset's page by the
time someone looks. The component registers one sensor beside the assets,
`dex_diagnose_<dbt project>` (the dbt project's name, so two components in
one code location keep two sensors, each with its own cursor; a name Dagster
would refuse is normalized and given a digest of the name as written), running
by default. For each dbt test's check a finished run
evaluated as failed, it diagnoses the incident the failure belongs to and
writes the answer into Dagster, and nowhere else, as one `dex_diagnosis`
metadata entry of an asset observation on the check's asset.

**What it watches.** Runs that finished, failed or succeeded, since a run that
succeeds can still carry a failed `warn` check. It reads each run's check
evaluations for their asset, check name and outcome. A run that failed with no
failed check, a model that did not build, contributes nothing: its tests did
not run, which is not a test failure to diagnose.

**Where the incident comes from.** The failing check's own history in the
Dagster instance, its last 50 evaluations, each a pass or a failure in a run.
That history is the only incident source the diagnosis reads (`dagster`), so
Elementary's tables and dbt's run results are reported `missing` with
`superseded_by_extra`, and the incident read spends nothing. The last pass
before the failure bounds the break; with no pass in what the instance holds,
the break begins before it (`after_run: unknown`).

**How it diagnoses.** With `DexEngine.diagnose_codes`, on the component's
values-free engine: `maintain diagnose`'s checks, run as the command runs them,
with only their reduction to codes leaving the call. `maintain diagnose`
itself stays refused in values-free mode. The engine's connection is closed
after each diagnosis, so the process holds no warehouse file and no spend
reservation between runs.

**One diagnosis per incident.** An incident is the test's subject (its claim,
else its `unique_id`) and the first run of its current failure, folded by the
lifecycle rule every incident follows (`references/incidents.md`): it closes
only after two consecutive passes, so a test that flaps stays one incident.
Before diagnosing, the sensor looks for that incident's id in its cursor and
in the asset's recent `dex_diagnosis` entries, so a second tick, a later run
where the test still fails, or a reset cursor writes nothing more. A failure
after the incident closed is a new incident. An incident that opened and closed
between two ticks (the test failed, then passed twice before the sensor read
it) still gets one entry, `not_diagnosed` with `not_open`. A failure older than the 50 evaluations read can be
keyed anew once its first failing run leaves that window. An entry recorded
`unchecked` (no committed ceiling, an unreadable ledger) is not retried once
the cause is fixed: committing a ceiling applies to the next incident.

**Spend.**

| Connector | Diagnosis |
|---|---|
| bills nothing (DuckDB) | runs |
| billed, `budget.ceiling` committed | runs within the ceiling; checks the ceiling leaves no room for are recorded as the offer (`spend.offered: true`, each such candidate `scan_offered`) |
| billed, no committed `budget.ceiling` | does not run: `status: unchecked`, `reason: no_committed_budget`, nothing spent |
| billed, the ledger unreadable | `unchecked`, `ledger_unreachable` |

The diagnosis runs confirmed, since nobody is present to confirm in a sensor,
and only the committed per-command ceiling admits spend: a per-call budget is
never read. The cumulative ceiling binds as far as the store's spend lock
reaches, which every entry records as `spend.lock_scope` and which never
blocks a diagnosis.

**What it never does:** read an event's message, description or metadata
(other than its own `dex_diagnosis` entries), log a value, or start a run.

### `dex_diagnosis`, version 1

The entry is `dex.dagster.diagnosis` version 1, published as the JSON schema
`exmergo_dex_core/schemas/dagster-diagnosis.v1.json` and loaded with
`exmergo_dex_core.maintain.diagnosis_codes.schema()`. Every string field is an
enum, a code (a lower-case token) or an identifier (a dbt `unique_id`, a
relation, a column, a package or a run id, in a charset with no space and no
quote). It holds no envelope and no free text. The full report, with every
candidate's detail and evidence, is `maintain diagnose`'s, over the incident
sources the CLI reads (Elementary's tables, dbt's run results): where neither
holds the failure, the CLI cannot rebuild a diagnosis made from Dagster's
history alone. A library caller rebuilds it by handing `DexEngine.diagnose` the
same history the sensor read (`extra=[...]`, `exclusive=True`), in full mode.

| Field | Holds |
|---|---|
| `schema`, `version` | `dex.dagster.diagnosis`, `1` |
| `incident` | `id` (64 hex characters, stable for one incident), `subject_kind` (`claim` or `unique_id`), `subject`, `tests` (the test `unique_id`s), `first_run` |
| `status` | `diagnosed`; `unchecked` (nothing was diagnosed, and `reason` says why: `no_committed_budget`, `ledger_unreachable`, `spend_lock_timeout`, `over_ceiling`); `not_diagnosed` (nothing to diagnose: `not_open`, `no_onset`, `not_found`, `unrepresentable` for a run id no identifier carries); `refused` (any other refusal, as a code) |
| `reason` | the code behind a status other than `diagnosed` |
| `verdict` | `cause`, `several` or `no_cause`, as `maintain diagnose` answers |
| `causes`, `ruled_out`, `not_checked` | each candidate's `owner` (`loader`, `seed`, `project`, `package`, `schedule`), `kind` (`duplicate_load`, `source_retyped`, `source_arrived_late`, `project_change`, `seed_edited`, `package_upgraded`, `built_before_parent`, `parent_build_failed`), `status`, `check` (`grain_axis`, `schema_axis`, `verify`, `package_lock`, `seed_hash`, `build_order`, `capture_time`, `onset_commits`), `finding`, `reason`, `relation`, `columns` |
| `next_steps` | each repair step's `code` (`keep_one_row_per_key`, `profile_retyped_relation`, `verify_changed_models`, `repair_seed`, `pin_packages`, `order_parent_before_child`, `reread_after_late_rows`) and the `relation`, `model`, `parent`, `models` and `packages` it names |
| `after_run`, `through_run` | the last run that observed the test passing (`unknown` where none precedes the failure) and the first that observed it failing |
| `unobserved_runs`, `missed_runs` | the runs in the range that recorded nothing, counted |
| `elided` | relations, columns and step identifiers left out because they are not identifiers (a quoted name with a space) |
| `spend` | `paradigm`, `offered`, `lock_scope` |

A candidate whose kind, check, finding or reason the projection cannot place
keeps its place with `reason: unmapped`, never with the text it could not
place. A new field or code is a new version.

## Ejecting the component

Some teams need run logic the component cannot express: another dbt command,
partitions, a custom op, their own sensors. `dex transform orchestration eject`
is the one-time way out (#1751). It stores one plan, applied with `dex
transform apply <plan-id>`, that:

- deletes the component's `defs.yaml`;
- writes `dex_dbt_assets.py` beside it, a module the team owns: `@dbt_assets`
  with `ScheduleTranslator`, a `DagsterDbtTranslator` that reads
  `dex_schedule.yml` at load through Dex's own reader
  (`exmergo_dex_core.orchestration_schedule.read_schedule`);
- writes `dex_ejected.yml` at the orchestration project's root, the marker that
  says the project was ejected, from which component, into which module, with
  which Dex release, and what was and was not carried.

After apply, the module is the team's: Dex never writes it again, and a second
eject is refused (`already_ejected`). `dex_schedule.yml` stays Dex's, so a
schedule Dex derives still reaches the assets, and the module is the one place
that imports Dex at run time.

**What the module carries** is what the component applies to the assets, so on
the orchestration fixture the ejected code location loads the same asset keys,
dependencies, automation conditions, freshness policies and check blocking as
the component (`tests/orchestration/test_eject.py`): each entry's condition and
policy, every dbt test's check blocking on `error` severity, code references on
(as a dbt component has them), the op named after the dbt project, the refusal
of a dev target Dex builds into, read from `.dex/config.yml` where the module
loads as well as the ones the eject read (and of a load naming no target), the
`dex/git-sha` commit stamp, and `ORCHESTRATOR=dagster` and `JOB_RUN_ID` for the
dbt each step starts. The component's `project`, `schedule`, `target`,
`dbt_executable`, `select`, `exclude` and `selector` are written as the same
Python: `{{ context.project_root }}` as the Dagster project's root, a relative
path resolved from the component's folder, and `{{ env.NAME }}` as the variable
read where the module loads (the whole value: `None` when unset, which the
target refusal then names; part of a value: refused at load when unset).

**What it does not carry**, named in the plan's `data.eject.not_carried` and in
the marker:

| Feature | Why |
|---|---|
| `diagnosis_sensor` | `dex_diagnose_<project>` needs the values-free engine the component builds; `dex maintain diagnose` still diagnoses from the CLI |
| `graph_file` | `dex_schedule.graph.json` is written by the component at load; the module writes none |
| `values_free_engine` | the module makes no Dex call, so it builds no engine and pins neither `DEX_RESULT_MODE` nor `DEX_SESSION_CEILING_CAP` |
| `template_rule` | Python reads what it likes; the `defs.yaml` template allowlist no longer applies |

A `store` attribute is read and named in `notes`: the module opens no Dex
store. The `project` keys pass to `DbtProject` as the component passes them:
only `project_dir` is resolved from the component's folder, and `target_path`,
`profiles_dir`, `profile` and `install_deps` are written as they stand.

**What it refuses**, each with `data.code`: anything the component would not
load on (`no_target`, `target_twice`, `dev_target`, `no_schedule`, a `template_*`
code the template rule refuses, a component file holding another document,
`several_documents`), anything it cannot write as the same Python
(`unsupported_attribute` for `translation`, `cli_args`, `op`,
`include_metadata`, `translation_settings` and the rest; `unsupported_project`
for a remote project), no component or more than one (`no_component`,
`several_components`, which `--component <folder>` settles,
`component_not_found`; only the component chosen has to load, so another
component's flaw never blocks naming this one), a module already at the path
(`module_exists`), a
`defs.yaml` that changed while the eject read it (`component_changed`), and a
project already ejected.

**How it is written.** The plan's edit target is `orchestration` and its edits'
kind `orchestration_eject`, and neither is admitted anywhere else: `transform
plan` refuses the kind wherever it is put, so no other route authors Python in
an orchestration project. The surface is exactly the three files the plan
names, pinned and applied as a semantic document's are: hash-checked and all or
nothing, so a `defs.yaml` edited after planning is a conflict, never an
overwrite. The module and marker are written before `defs.yaml` is deleted,
each to a sibling file first and moved into place, so a failed write leaves no
partial file; `defs.yaml` is read again just before it is deleted, and one
edited in that moment is `component_changed`; and a write that fails puts every
file back as it was. A path that passes through a link inside the orchestration
project is refused (`linked_path`), as is one that resolves out of it, or an
orchestration project that no longer resolves inside the checkout
(`outside_project`), whatever `--confirm` says. A retry over a tree that already
is the plan records the plan applied. A plan document of an eject (`transform export`) is refused by
`transform apply --plan-file`, which has no orchestration surface to re-check
it against. The module's code is the text of
`exmergo_dex_core/dagster/ejected.py` between its two `ejected` markers, which
this repository lints, type-checks and tests, followed by the wiring for the
one component; it is compiled, never run, before the plan is stored. The eject
imports no Dagster, runs no dbt and opens no connection.

**Deploying the module.** `@dbt_assets` reads the manifest at load, so the
deployment builds it with
`dagster-dbt project prepare-and-package --file <module>`, or with
`dbt parse --target <target>` in the dbt project. `dg dev` prepares it on its
own.
