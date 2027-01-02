# Orchestration

Dex authors a dbt project and checks it, and an orchestrator runs it in
production. This document is where that layer is described for readers of the
repository. Dex never runs production.

A model's declarations already say most of when it has to run: a freshness
deadline and its zone, a maximum lag, a source's `loaded_at_field`, a time
partition, and the cadence tag on each generated test. With `orchestration.vendor:
dagster`, Dex turns them into a Dagster code location it authors as reviewable
diffs, a component that applies it, read-only checks that run inside Dagster,
and Dagster's run history as evidence. The loop, end to end:

1. **Declare.** Freshness goes on a model's time column
   (`skills/transform/references/declarations.md`). A request such as "ready by
   7 in Rome" is a `freshness.deadline`, never a hand-written schedule.
2. **Plan.** `transform plan` derives `dex_schedule.yml` from the declarations
   in the same plan ("Deriving the schedule"), shows what it leaves and what
   observing sources costs each day ("What the plan shows of the schedule it
   leaves", "The probe price"), and loads the code location before the plan is
   stored ("Loading the code location before a plan is stored"). A person's
   edit to the file stands.
3. **Build on dev.** `transform build --target dev --for-plan` materializes the
   plan through Dagster in the component's `dev_build` mode ("Building through
   Dagster on the dev target").
4. **Run in production, as Dagster.** The Dex dbt component applies the file
   ("The Dex dbt component"), splits the checks between each materialization
   and a scheduled job ("Scheduled checks"), observes sources ("The source
   observation sensor"), runs Dex's verify checks ("Dex verify checks on each
   asset") and diagnoses a failing test into Dagster ("The diagnosis sensor").
5. **Maintain.** `maintain incidents` and `maintain diagnose` read Dagster's
   history ("Reading Dagster's run history"), `maintain verify` holds the
   schedule to the project ("Whether the schedule can run as it says"), and
   `maintain check` and `reconcile` follow its drift and its deadlines ("When the
   schedule drifts", "When a deadline is at risk").

The setup is in "The `orchestration:` block" and "Scaffolding the orchestration
project". `dex demo` writes a runnable one ("The demo's orchestration project").
A plan writes the project's files as `orchestration_yml` edits ("Orchestration
edits"), and `dex transform orchestration eject` writes the component out as
Python a team owns ("Ejecting the component"). With `orchestration.vendor` unset,
none of it runs. Install Dagster alongside your connector with
`uv tool install "exmergo-dex-core[duckdb,dagster]"`, replacing `duckdb` with your connector. What crosses between Dex and a Dagster worker is bounded in one
place: "The runtime boundary", below. The procedure every Dex skill carries
teaches the same loop to agents.

## The runtime boundary

Dagster runs production and Dex never does. Everything Dex runs inside a
Dagster process is bounded the same way, wherever it is described below:

- **No production run from Dex.** `transform build` refuses a prod-looking
  target before Dagster is imported, and a build through Dagster runs on the
  dev target in `dev_build` mode only. The component's own load refuses the dev
  target in a deployment, so the two never cross.
- **Codes and counts only.** What Dex writes into Dagster is a versioned,
  schema-published entry of codes, counts and manifest identifiers, never an
  envelope or free text: `dex_diagnosis`, `dex_observation` and `dex_verify`.
  The engine a worker runs is pinned to values-free mode (`DEX_RESULT_MODE`), so
  no value read from a table can reach one. A refusal the component raises
  carries a stable code, and the plan's load check reads only that code.
- **The spend it may make.** A worker has nobody to confirm a spend. A class
  that would go through the cost gate on its connector runs only within the
  committed per-command ceiling (`budget.ceiling`), which the warehouse enforces
  on every statement Dex runs there. Otherwise it records `unchecked` with a
  `reason` (`no_committed_budget`, `ledger_unreachable`) and runs no further
  paid statement: with no committed ceiling nothing is spent, and a ledger
  that becomes unreadable partway refuses the next admission that has to read
  it (a statement inside the reservation already held still runs), so what
  earlier statements spent stands. On a connector that bills nothing, every class runs.
- **How far the daily ceiling reaches.** `budget.session_ceiling` binds as far
  as the store's spend lock reaches, its `lock_scope` (`host` for the shipped
  file-backed stores, `references/storage.md`). Every diagnosis, observation
  and verify entry records it. In development, where Dagster runs every run on
  one host from the same checkout and `.dex/`, that is the agent's own day. In
  production, the per-command ceiling and the priced schedule bound the spend.
  A `dbt build` Dagster runs directly does not pass through Dex's gate, so only
  its profile caps it (`transform preflight` says whether one binds).
- **A steady cost is priced before it is approved.** A source probe runs on a
  cadence, so its per-day price is on the plan ("The probe price"), with each
  unknown said as unknown.
- **Tokens stay in the environment.** The instance token is read from the
  variable `orchestration.instance.token_env` names, when a read runs, and no
  result holds it. The run-history reader asks a field allowlist and no tag but
  the two commit keys.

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
  lag_margin: 2h
  scheduled_checks_cron: "0 3 * * *"
  instance:
    url: http://localhost:3000/graphql
    token_env: DAGSTER_CLOUD_API_TOKEN
  observation:
    enabled: true
    minimum_interval: 15m
  source_keys:
    shop.orders: fivetran/shop/orders
```

| Key | Default | What it is |
|---|---|---|
| `vendor` | unset | The orchestrator, read case-insensitively. Use `dagster` with `[dagster]` or `airflow` with `[airflow]`. Unset is orchestration off. |
| `path` | `orchestration` | The orchestration project's folder, relative to the repository. |
| `default_schedule` | `{cron: "0 5 * * *", tz: UTC}` | When a model runs that nothing declares a deadline or a lag for, and the zone a capture-lag trigger takes. |
| `deadline_lead` | `2h` | How long before a declared freshness deadline its build is triggered, and the deadline policy's `lower_bound_delta`. |
| `lag_margin` | `2h` | The room a capture lag's cadence leaves for a run's delay: the largest gap between its ticks plus the margin is at most the lag. Under a day, as `deadline_lead` is. |
| `scheduled_checks_cron` | `"0 3 * * *"` | When the `dex_scheduled_checks` job runs: the `dex_scheduled` tests and the monitors every materialization leaves out (see "Scheduled checks" below). The job's zone is `default_schedule.tz`. |
| `dagster_credit_price_usd` | unset | Your contract price per Dagster+ credit, in USD, zero or more. Set, a plan shows `estimated_cost` beside its count of materializations (see "Dagster+ credit estimate" below). |
| `instance` | `{url: null, token_env: null}` | The orchestrator's API, and the environment variable its token is read from. |
| `observation` | `{enabled: true, minimum_interval: 15m}` | Whether observed sources are probed, and no more often than how often. A day divided by the interval is the probes a day a plan prices. |
| `source_keys` | `{}` | The asset key each dbt source takes in Dagster, keyed `source_name.table`, so a model reading a source depends on the asset an ingestion tool already defines (see "Source asset keys" below). A key is `a/b/c` or a list of parts. |

What each refuses, and why:

- **A cron is five fields:** minute, hour, day of month, month, day of week.
  Each field takes `*`, a number, a range, a list and a step over a range
  (`*/15`, `0-30/10`), and the month and weekday fields take their
  three-letter names. A macro (`@daily`), a sixth field, the extensions
  `L`, `W`, `#` and `?`, and a range whose two ends are equal (`5-5`) are
  refused, because cron dialects disagree on them and a schedule has to mean
  one thing to Dex and the orchestrator alike. A refusal names the setting,
  the line and the field at fault.
- **A time zone is an IANA name**, read the way a declaration's deadline
  `timezone` is read: `Europe/Rome` loads, and `CET+1` does not.
- **A duration is the declarations' grammar**, a whole number and one of
  `s`, `m`, `h`, `d` or `w`, stored in the largest unit that divides it
  (`120m` is `2h`, and `config get` shows what was written beside it).
- **A source key is plain parts.** Each part is letters, digits, `_` and
  `-`, not starting with `-`, and two sources mapped to one key are refused,
  naming both, since one asset cannot stand for two tables.
- **`deadline_lead` is under a day.** Dagster refuses a freshness window
  longer than the smallest interval between a deadline's ticks, which is a day
  for any daily or weekday deadline, and it refuses it when the code location
  loads in production. So `24h` (or `1d`) is refused here, and `23h` loads.
  The derivation adds a zone's largest shift to the lead where the clocks
  change within it, so a lead near 24h that this check accepts still refuses
  every daily deadline in a zone with DST when the schedule is derived:
  `1410m` (23h30m) on a 07:00 daily deadline in `Europe/Rome` is a
  `lower_bound_delta` of 24h30m, longer than the day between its ticks, and
  the plan is refused naming the model, where the same deadline in `UTC`
  derives.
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

## Rendering Airflow DAGs with Cosmos

Set `orchestration.vendor: airflow` in `.dex/config.yml` and keep
`dex_schedule.yml` under `orchestration.path`. Install
`exmergo-dex-core[airflow]` in the scheduler environment. The adapter uses
Airflow 3.4.1 and Cosmos 1.16.1. The dbt executable can live in its own
environment. Run `dbt parse` for the same profile and target before loading
the DAGs. The adapter reads the manifest without invoking dbt at import time.

Copy that manifest to a path only the deployment writes, and name it as
`manifest_path` (absolute, or relative to the repository). Without it the
newest manifest in the project is read, so a later dbt or Dex run against
another target can change the DAGs.

**Install the project's packages before the DAGs run**, with `dbt deps`, when
the deployment is built and before that manifest is. A task uses the packages
already in the project and never runs `dbt deps`, so a run needs no package hub
and builds with the versions the manifest was built with.

Every task runs the dbt that `dbt_executable_path` names, as a separate
process, even where the Airflow environment has a dbt of its own.

Place a Python module like this in the Airflow DAG directory. The project
and its profiles must also be available to workers. Use a different prefix
for each project in the same Airflow deployment.

```python
from datetime import UTC, datetime

from exmergo_dex_core.airflow import build_dags

globals().update(
    build_dags(
        "/srv/analytics",
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        profile_name="analytics",
        target_name="prod",
        dbt_executable_path="/opt/dbt/bin/dbt",
        dag_id_prefix="analytics",
        manifest_path="/srv/analytics-deploy/manifest.json",
    )
)
```

Each distinct cron and time zone gets a stable DAG ID. Its tasks include the
`downstream` parents and the snapshots that the scheduled models need. A
shared parent or snapshot runs once in each DAG that needs it. Catchup is
off. The renderer refuses ambiguous model names, partitions and model
dependencies that would cross clocks or require an unscheduled model. One
refusal stops every DAG of the project, unrelated ones included: `maintain
verify` names each refused dependency and partitioned model beforehand.
Source observations, freshness policies, check jobs and run history are
outside this renderer.

**Dependencies across clocks.** A model and every model it reads run in one DAG,
so on one cron and time zone. Declarations alone can split them: a
`freshness.max_lag` with `basis: capture` on a staging model derives a cron of
its own, and a model that reads it on another cron is refused. Give both one
cron and time zone, or make the upstream model's entry `trigger: downstream`.

**Time partitions.** The DAGs build no partitions, so an entry with `partitions`
is refused whatever its trigger. A model that declares them gets such an entry.
Drop the declaration, or remove `partitions` from the entry by hand, which later
plans keep.

**Installed packages.** Dex derives no entry for a package's model, so the
derived schedule is refused where a scheduled model reads one. Add the entry by
hand, and one for each package model it reads in turn. Later plans keep them:

```yaml
  - model: package_model
    trigger: downstream
```

A version is scheduled by its label (`orders.v2`), and a versioned model's
bare name is its `latest_version`. An ephemeral model and a seed have no entry
and get no task: a model below one waits for the models above it. A snapshot has
no entry either, and gets a task. The refusals reach through all three: a model
and the models above a snapshot it reads still need one cron and time zone.

**Snapshots and seeds on Airflow** (#2258).

- **A snapshot runs with the models that read it**, directly or through a
  `downstream` or an ephemeral model: once in each run of their DAG, after the
  models it reads and before the models that read it. A failed snapshot stops
  the models below it for that run. A snapshot that no scheduled model reads has
  no task.
- **A snapshot read on two crons runs in both DAGs.** If both can run at the same
  time, two tasks write one snapshot table at once. To avoid that, run one task
  at a time, for example with a single slot in Airflow's `default_pool`.
- **A project that also runs its snapshots in a DAG of its own runs them twice.**
  Drop that DAG, or keep in it only the snapshots that no scheduled model reads.
- **No DAG loads a seed.** Run `dbt seed` once before the first run, and again
  when its CSV changes.

**The DAGs run no dbt tests.** A model whose `unique` test would fail is still
built, and so is every model that reads it. Run `dbt test` separately.

**DuckDB allows one writer.** Where two tasks run at once, in one DAG or in two,
the second fails with a lock error. On DuckDB, run one task at a time across the
project's DAGs: for example, give Airflow's `default_pool` a single slot.

The Dagster scaffolding, the `dg check defs` load check and builds through
Dagster apply only to Dagster projects. On an Airflow project:

- `maintain verify` holds the schedule to the project and names
  `orchestration_load` under `suppressed`, since Dex does not load the DAGs.
  Each dependency the renderer refuses is an `airflow_dependency_refused`
  finding, with both models and their crons. Without a dbt manifest, it cannot
  tell whether a package's model needs an entry, and a warning says so. Each
  entry with `partitions` is an `airflow_partitions_refused` finding.
- `maintain coverage` reads reach from the schedule file, and notes that
  whether Airflow loads it was not checked.
- `maintain check`, `reconcile` and `incidents` read no Dagster run history,
  even where `orchestration.instance` still names an instance from before a
  cutover. Deadlines are not held to run durations, and a warning says so.
- `maintain diagnose` answers a source that arrived late with a later cron or a
  declared deadline, never with an observation, since the DAGs ignore source
  entries.
- `transform plan` shows no Dagster+ credit estimate and no probe price, since
  the DAGs never probe a source.

## Scaffolding the orchestration project

`dex transform init --orchestrator dagster` writes a Dagster Components
project beside the dbt project, as create diffs (#1722). With a name
(`transform init <name> --connector <c> --orchestrator dagster`) it writes the
dbt project and the orchestration project in one command; with the flag alone
it writes the orchestration project around the dbt project the repository
already has, and is refused where there is none, or where discovery finds more
than one (the refusal says which). The flag alone refuses `--layered-schemas`
and `--in-place`, which shape a new dbt project, and a `--connector` that is not
one Dex supports. Only `dagster` is accepted, spelled exactly; any other value,
an empty one included, is refused naming it.

It writes under `orchestration.path` (`orchestration` unless the committed
config names another folder):

| File | What it holds |
|---|---|
| `pyproject.toml` | a `dg` project (`[tool.dg] directory_type = "project"`) naming its package as `root_module`, and one dependency, `exmergo-dex-core[dagster,<connector>]`, pinned to the running release (unpinned, with a warning, on a development build, and without the connector's extra, with a warning, where none is committed) |
| `src/<package>/__init__.py`, `definitions.py`, `defs/__init__.py` | the module `dg dev` loads, which loads the `defs/` folder |
| `src/<package>/defs/<package>/defs.yaml` | the Dex component: `project` is the dbt project's folder relative to `{{ context.project_root }}`, `schedule` is `{{ context.project_root }}/dex_schedule.yml`, and `target` is the committed `dbt_prod_target`, or `{{ env.DBT_TARGET }}` where none is committed |
| `dex_schedule.yml` | version 1 with no entries yet; the next `transform plan` that edits the dbt project derives them from the declarations (see "Deriving the schedule" below), and an entry written by hand, or as a plan's `orchestration_yml` edit, stands |

`<package>` is the dbt project's name made a Python package: folded to ASCII,
lower case, with anything an identifier cannot hold replaced by `_`. A name that
starts with a digit is prefixed `orchestration_`; a keyword, or a name that
would shadow a module the code location imports (the standard library's,
Dagster's, dbt's, PyYAML's, Dex's own, or any installed distribution's), takes
the suffix `_orchestration`; a name with nothing left is `orchestration`.
`data.orchestration.package_renamed` says why a name changed.

The component file is one document, with no tag and no anchor, naming
`exmergo_dex_core.dagster.DexDbtProjectComponent` and only the templates the
component admits (see "Templates" below). Every file is written with LF line
endings, and every path in one with forward slashes, on Windows too.

**Nothing is overwritten, and nothing is half written.** A file of the scaffold
already on disk (a partial earlier scaffold) is kept as it is and named under
`data.orchestration.found`. A component file Dagster would read in the
component's folder (`defs.yaml`, `defs.yml` or `component.yaml`) is a refusal,
naming it. Each path is checked to stay inside the repository, links followed,
before anything is written: a folder that leads outside it, to its root, or
into `.dex/` or `.git/` is refused. A write that fails part way (a path too long
for the file system, a folder that is a file), or is interrupted, removes what
it wrote. With a
name, the dbt project is rendered and checked first too, so a refusal of the
orchestration project writes neither, and the orchestration project is written
first, so a write that fails there leaves the dbt project and `.dex/config.yml`
unwritten too, and one that fails or is interrupted in the dbt project removes
the dbt files it made, puts back a `.dex/config.yml` it replaced, and takes the
orchestration project back. A plain `transform init`, with no
`--orchestrator`, takes its own write back the same way.

**Adopting an existing `dg` project.** Where `orchestration.path` already holds
a `dg` project, its `dg.toml`, or a `pyproject.toml` with a `[tool.dg]` table,
the scaffold is refused, naming the adoption route: commit that folder as
`orchestration.path` (`dex config set orchestration.path <folder>`), then run
the command again. A folder holding both files is read from its `dg.toml`, as
`dg` reads it. With the folder committed, the project is adopted: the
component's `defs.yaml` is the one file written, in the folder `dg` loads
components from (`src/` where the project has one, the `defs_module` it names,
else `<root_module>.defs`, or `<root_module>.definitions` where only that
exists, a dotted `root_module` read as nested folders). A project file that is
not a `dg` project's (another Python project's `pyproject.toml`) is refused as
that, committed or not, and so is a defs module that is a file. Adoption does
not write `dex_schedule.yml`; where it is absent, a warning says the component
refuses to load until it exists. The next `transform plan` that edits the dbt
project writes it, derived from the declarations, except where nothing derives,
as in a project with only ephemeral or disabled models and no observable
sources: a plan writes no empty schedule, so write a minimal version 1 file
(`version: 1` and `entries: []`) by hand.

**What it proposes.** The orchestration settings are never written. The
`orchestration.vendor` and `orchestration.path` the project needs are proposed
as one `dex config set` under `data.orchestration.config.command`, which
writes only once run with `--confirm`. A key the file already writes is shown
under `written` and left out of the proposal. With the flag alone, which edits
no config, a file that is a symbolic link or holds a YAML anchor or alias, which
`dex config set` does not edit, gets no command: `by_hand` is true and a warning
names the keys to add. With a name, init writes the new dbt project's keys into
`.dex/config.yml`, as plain `transform init` does, and refuses such a file before
anything is written. For an anchor or alias, write the anchored values out in
full; for a link, put a regular file in its place. Then run it again.

`dex init` lists the same command as an optional next step, under
`data.orchestration` (`offer: listed`), beside the Elementary install, and
writes none of it; where `orchestration.path` already holds a Dagster project
it offers nothing (`offer: not_offered`, `reason_code: present`), nor where it
holds another Python project's `pyproject.toml`, which the command would refuse
(`reason_code: occupied`).

## The demo's orchestration project

`dex demo` writes an orchestration project of its own beside its dbt project
(#1741), so `dex demo` then `dg dev` runs offline. It is the scaffold's shape,
with the settings a load with no network needs:

| File | What it holds |
|---|---|
| `demo_project/orchestration/pyproject.toml` | a `dg` project whose package is `dex_demo`, its dependency `exmergo-dex-core[dagster,duckdb]`, and `[tool.dg.cli.telemetry] enabled = false` |
| `demo_project/orchestration/src/dex_demo/...` | the module `dg dev` loads, as the scaffold writes it |
| `.../defs/analytics/defs.yaml` | the Dex component: `project` as a mapping (`project_dir` the dbt project, `profiles_dir` the orchestration folder, `target_path: target/dagster`, `install_deps: false`), `schedule`, and `target: prod` |
| `demo_project/orchestration/profiles.yml` | the `prod` output dbt runs on under Dagster: the demo's DuckDB file, by the absolute path it had when the demo ran, in a `prod` schema |
| `demo_project/orchestration/dex_schedule.yml` | the derivation `transform plan` writes for the same tree, written by the demo on its own clock with no plan stored: `fct_landed_shipments`' 07:00 `Europe/Rome` deadline, and `shop.shipments` observed |
| `demo_project/dagster_home/dagster.yaml` | the instance's settings, telemetry off: the `DAGSTER_HOME` the printed `dg dev` sets |

Each setting answers one thing a plain scaffold would stop on offline: a
deployment load refuses the dev target, so the component names `prod`;
dagster-dbt runs dbt from a copy of the project in the component's state folder,
where the dbt project's relative profile path would name a new, empty file, so
the orchestration project's own profile names the file absolutely; dagster-dbt
runs `dbt deps` at load unless `install_deps` is false; and the `dbt parse` it
runs at load writes to `target_path`, which keeps the demo's seeded build in
`target/` as it was. The scaffold itself is unchanged.

The demo's `.dex/config.yml` names `orchestration.path` alone. Not
`orchestration.instance.url`: with it set, every `maintain incidents` asks that
address for run history, whether `dg dev` runs or not. Not
`orchestration.vendor`: with it set, every later `transform plan` derives the
schedule and loads the code location. Its
next steps end with `dg dev`, then
`dex config set orchestration.instance.url http://localhost:3000/graphql`, the
instance `dg dev` serves, then `dex config set orchestration.vendor dagster`,
the step that keeps the schedule derived. The `dg dev` step, typed into a POSIX
shell from where the demo ran:

```bash
PATH=<env>/bin:"$PATH" DAGSTER_HOME=<demo>/demo_project/dagster_home <env>/bin/dg dev --target-path demo_project/orchestration
```

`DAGSTER_HOME` is spelled absolutely, since Dagster requires it, so the run
history stays under the demo whatever the environment sets. `<env>/bin` is the
folder Dex runs from: `uv tool install` puts `dex` alone on `PATH`, so `dg` is
named by its full path, and the folder comes first on `PATH` for that one
command because Dagster looks for `dbt` there. Where Dagster is missing (read
from the installed metadata, never by importing it) every file is still written,
and its install comes before `dg dev`.

DuckDB takes one writer at a time. The observation probe holds the file only
for its read, so a materialization that meets it fails on the file's lock and
is not retried (Dagster retries no run by default): run it again once the probe
has read. A probe that meets a materialization reads `unchecked`, never
"no new data".

Dagster creates the sensor that evaluates every asset's automation condition,
`default_automation_condition_sensor`, stopped. Until it is turned on (on the
Automation page of the UI `dg dev` serves), the schedule's crons and freshness
policies are applied but nothing runs on them; the observation sensor, which the
component defines running, ticks either way. And where port 3000 is taken,
`dg dev` serves on another port and says so as it starts: put that port in
`orchestration.instance.url`.

With no network, the demo still sends some requests, and they fail harmlessly.
Before its first dbt call, dagster-dbt runs `dbt --version`, and dbt answers it
by asking pypi.org for the latest dbt-core and the latest version of each
installed adapter. Offline, each of those requests fails within its one-second
timeout and dbt goes on without the answer, so `dg dev` loads and runs the demo
all the same.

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

- **Read-only, with a field allowlist.** The history queries read the
  runs (`runsOrError`) and the executions of their checks
  (`assetCheckExecutions`). They name a run's id, status, start and end times,
  the asset keys it selected, the checks it planned or evaluated (an asset key
  and a check name each), and each check execution's run id, status and
  nullable evaluation (`evaluation { success }`). A missing evaluation
  leaves the test unobserved even when the run failed. Never
  an event message, error or stack text, run config or arbitrary tag. Every query is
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
model and per source, plus `jobs`. `transform plan` derives it from the
declarations (see "Deriving the schedule" below), and a person may edit it, by
hand or as a plan's `orchestration_yml` edit (see "Orchestration edits"); an
entry edited by hand stands. The component applies it as it stands and derives
nothing. Version 1:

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
    select: "tag:dex_scheduled tag:dex_monitor"
```

| Key | What it is |
|---|---|
| `model` or `source` | What the entry is for: a model as dbt names it, one version of a versioned model by its label (`dim_customers.v2`, and the bare name for the version an unversioned `ref()` resolves to), a source as `<source name>.<table name>`. |
| `trigger` | `on_cron`, `downstream` or `none` for a model; `observation` or `none` for a source. |
| `cron`, `tz` | An `on_cron` entry's five-field cron and its IANA zone, both required. A model's `none` entry may name a `tz` too, the zone its freshness policy is read in. `tz` is the entry's one zone, read for its trigger and its freshness policy alike. A `tz` not written as the IANA database lists it (`utc`) is refused, as a job's is. |
| `freshness` | A model's only: `kind: materialized_by` with `deadline_cron` and `lower_bound_delta`, or `kind: materialized_within` with `fail_window`, an optional `warn_window`, and an optional `margin` (shown, applied to nothing). Durations are the declarations' grammar (`2h`). |
| `probe` | An `observation` source's probe: `rung` (`metadata`, `pruned` or `scan`) and the `column` it reads, which `pruned` and `scan` need. |
| `evidence` | Where the entry came from: `declaration` (with its `field`, and a `basis` of `business` or `capture`), `default` or `consumer`. |
| `not_carried` | Declaration fields the entry could not carry. |
| `partitions` | A model's only: `grain` (`day` or `hour`), `start` (a day, `YYYY-MM-DD`) and an optional `column`, the time column the window is cut on. The component builds the model as its own UTC-partitioned assets (see "Time partitions" below). |
| `jobs` | Scheduled jobs of checks, each a `name`, `cron`, `tz` and dbt `select`ion (see "Scheduled checks" below). A name beginning with `__` (Dagster's own), two names differing only by case, an empty `select` and a `tz` not written as the IANA database lists it (`europe/rome`) are refused. |

The file refuses to load, naming the entry (or the line, for a refusal made
before any entry is read: a key written twice, a `{{`), on: a `version` other
than `1`, checked before any other key; a
`trigger`, freshness `kind`, probe `rung` or evidence `kind` this version does
not read; a key it does not read; a key written twice; two entries for one
model or source; `materialized_by` without `deadline_cron` or
`lower_bound_delta`, or with no entry `tz` to read the deadline in; a `tz` (or
`timezone`) anywhere inside `freshness`; `freshness` on a source entry, since
the component defines no asset for a dbt source to carry a policy; `on_cron`
without `cron` or `tz`; a
`cron` on any other trigger; a `tz` on a `downstream` or `observation` entry; a
zone that is not an IANA name, or not written as the IANA database lists
it; a `tz` on a source entry; `observation` without a `probe`, or a `probe` on
anything else; `partitions` on a source entry, a `grain` other than `day` or
`hour`, a `start` that is not a calendar day written `YYYY-MM-DD`, or a key
`partitions` does not read; and any `{{` in the file, comments
included, since nothing renders it. Only structure refuses: whether a trigger
reaches its window is judged at plan and at verify.
`exmergo_dex_core.orchestration_schedule` is the reader, and needs no Dagster.

## Deriving the schedule

With `orchestration.vendor` set, `transform plan` derives `dex_schedule.yml`
whenever the plan edits the dbt project, from the project as the plan leaves
it, and writes it in the same plan as an `orchestration_yml` edit of
`<orchestration.path>/dex_schedule.yml`, so a declaration and the schedule
never disagree once the plan is applied. The derivation reads the static
reference index, since a plan is not yet applied (`references/project.md`,
"Which graph answers what"); the component that applies the file derives
nothing. A plan of orchestration files alone derives nothing, and a payload
that writes `dex_schedule.yml` itself is not derived over
(`data.orchestration.derived: false`).

| Declared | Entry |
|---|---|
| a column's `freshness.deadline`, with `timezone` and `days` | `trigger: on_cron` at the deadline less `deadline_lead` (or the deadline's own `lead`), in the deadline's zone; `freshness: {kind: materialized_by, deadline_cron, lower_bound_delta}` |
| `freshness.max_lag`, capture basis | `trigger: on_cron` at a cadence whose largest gap plus `lag_margin` is at most the lag, in `default_schedule`'s zone; `freshness: {kind: materialized_within, fail_window: <max_lag>, margin}` |
| `freshness.max_lag`, business basis | `freshness: {kind: materialized_within, fail_window: <twice the lag>, warn_window: <max_lag>}`, and no trigger of its own: `downstream` where a model below it has a trigger, else `on_cron` from `default_schedule` with `evidence: {kind: default}` |
| nothing, and a model below has a trigger, one from `default_schedule` included | `trigger: downstream`, `evidence: {kind: consumer}` |
| nothing, and no model below has a trigger | `trigger: on_cron` from `default_schedule`, `evidence: {kind: default}` |
| a source with `loaded_at_field` (the table's, else the source's) | `trigger: observation` with `probe: {rung, column: <loaded_at_field>}` |
| a source without one | no entry, and a note naming the cron its nearest consumer runs on |
| a model's `partitions`, on a model dbt materializes `incremental` | `partitions: {grain, start, column}` on its entry, whatever its trigger |

A model is named by its node id: a version by its label (`orders.v2`), each
version its own entry. An ephemeral model, a seed and a snapshot have no entry
(the file names models and sources only), and the edges through them join
their parents to their children, as dagster-dbt's graph draws an ephemeral
model, so a consumer below one still counts above it. What the Dagster
component does with a seed and a snapshot is under "When seeds and snapshots
run". A disabled model has
none. Both are read with dbt's precedence: the model's own `{{ config(...) }}`
(a commented-out one is read as nothing), else its YAML entry's `config`,
else the folder config of `dbt_project.yml` (`+enabled: false`,
`+materialized: ephemeral`), and the manifest's own answer where one was
read, for the models the plan does not restate (#1826): a model whose SQL or
YAML entry the plan edits, or every model where it edits the `models:` config
or a path of `dbt_project.yml`, is read from the files as the plan leaves
them, since the manifest predates the plan. The models are the ones under the
path families the plan's `dbt_project.yml` leaves: a dropped `model-paths`
folder takes its models out, an added one brings its models in. A source's
relation is the manifest's only where it agrees with the source's YAML
(its identifier, and its schema and database where written); a changed one is
read from the YAML, or is unknown. A hand-kept entry under a model's bare name,
which the plan then versions, stands for the version that name builds (its
`latest_version`), so no second entry is derived for it; the divergence names
it under `stands_for`. A model an installed package defines has no entry, since the
derivation reads no declaration or graph for it, and keeps the component's
own spec; a note names it. A package model of the project's own name is the
project's one model. A source nothing reads has no entry.

**Deadlines.**

- The trigger keeps the deadline's minute and its days, shifted back a day
  where the lead crosses midnight: a 01:00 weekday deadline with a 2h lead
  triggers `"0 23 * * 0-4"`, Monday's tick moving to Sunday. The policy keeps
  the declared days. A lead with seconds is taken to the whole minute, since a
  cron ticks on the minute, with a note.
- `lower_bound_delta` is the lead. Where the lead before the deadline holds a
  change of the clocks in the deadline's zone on any applicable day of the
  coming year, it is the lead plus that zone's largest shift over the year
  (an hour in `Europe/Rome`, 30 minutes on `Australia/Lord_Howe`, none in
  `UTC`, `Asia/Kolkata` or `America/Sao_Paulo`, which has kept no DST since
  2019), with a note naming the first such day. Europe's changes fall on
  Sundays, so a weekday deadline never takes the shift.
- A `lower_bound_delta` longer than the deadline's smallest interval between
  ticks (a day for any daily or weekday deadline, measured as Dagster measures
  it), or under a minute, refuses the plan, naming the model: Dagster would
  refuse it when the code location loads.
- Dagster ticks a local time the clocks skip at the first time after the gap,
  and a time that happens twice once, at the second; a deadline or a trigger
  at such a time gets a note naming the day.
- The coming year runs from when the plan is made, so a plan made on 31
  December reads the next year's changes.
- A zone is written as the IANA database lists it (`Europe/Rome`, and a
  deprecated alias such as `US/Eastern` as written): `europe/rome`, which one
  platform's `zoneinfo` finds and another's refuses, refuses the plan naming
  the model, and a `default_schedule.tz` spelled so refuses naming the setting.

**The basis.** A deadline derives the same policy on either basis and records
the basis in its evidence. A business-basis deadline carries a plan warning:
Dex's data check warns every day the load carries the previous day's events,
and the fix is a deadline on a capture column.

**Lags.** A capture lag's cadence is the longest a cron keeps regular whose
largest gap between ticks, plus `lag_margin`, is at most the lag: a step of
minutes that divides an hour, of hours that divides a day, or a day. The
margin is the room a run's delay needs (waiting for its parents, then the
build), as the lead is for a deadline: a run later than the one before by
more than the margin would let the policy's age pass the lag. With the
default `2h` margin, `6h` is every 4 hours, `7h` every 4, and `25h` every 12,
since a day would leave it 1h. A step of several hours, or a day, is a
wall-clock step, which the clocks changing lengthens by the zone's largest
shift, so in a zone with DST that shift is part of the gap; an hourly step and
a step of minutes keep their length, since Dagster ticks both passes of a
repeated hour and the first time after a skipped one. What the cadence leaves
the policy is written as `margin` (applied to nothing). A lag no cadence meets
with the margin (`30m`, `2h`) carries a plan warning naming the model, and takes
the longest cadence under the lag, or every minute; one under a minute refuses
the plan.

**Business lags.** A business-basis lag has no trigger of its own: a backfill
can leave the event time legitimately old, so its policy only warns at the lag
(and fails at twice it). Its model runs `downstream` of a triggered model below
it, else on `default_schedule` with `evidence: {kind: default}`, so a model
whose only declaration is a business lag is never left with nothing to run it.

**One policy per asset.** Of several freshness declarations on one model, the
entry carries the highest-ranked: capture deadline, business deadline, capture
lag, business lag; ties go to the earlier deadline, else the column name. The
rest are listed under `not_carried` (as `columns.<column>.freshness.<field>`,
and in `data.orchestration` with `reason: one_policy_per_asset`), with a plan
warning for each whose own trigger would need to run more often than the
carried one's.

**The probe rung.** `metadata` where no model at or below the source's readers
carries a capture-basis policy. Otherwise `pruned` where the catalog shows the
source partitioned on its `loaded_at_field`, or clustered with it first, and
`scan` where it shows anything else: unpartitioned, partitioned on another
column or on ingestion time, clustered on other columns. The catalog is read
where the connector keeps partitioning in its metadata (BigQuery's
`tables.get`, which reads no row and bills nothing), only for a source that
needs it, and only inside the source allowlist, which is a cost boundary
even for free metadata. A catalog with no such table, a source outside the
allowlist, a read that fails, and a connector with no partition metadata
(DuckDB, and every other connector in this release) are `scan`: the rung is
never guessed cheaper than the catalog shows. The row
in `data.orchestration` says why (`probe_reason`).

**Hand edits stand.** The file on disk is compared, entry by entry, with what
Dex last wrote: the derivation recorded on the newest applied plan that
derived one, else, where no plan recorded one (the plans are scratch state),
the derivation of the tree as it stood before the plan. Line endings, a
trailing comment and the entry's indentation are set aside; anything else
that differs is a hand edit.

- An entry that reads as Dex wrote it is re-derived, or removed where nothing
  derives it any more.
- An edited entry stands, byte for byte, and is listed under
  `data.orchestration.divergences` (`reason: edited`) with what the
  declarations give, where that differs from it.
- An entry Dex wrote that is gone from the file was removed by hand, and is
  not put back (`removed`); with no record of what Dex wrote, nothing shows it
  was removed, so it is added. The plan records each such removal apart from
  its derivation (`removed` beside `derived`, #1825), so an entry that stops
  deriving for a plan (its last consumer gone) and derives again later stays
  removed, and is reported again.
- An entry nothing derived is a hand-added one and stands (`added`, or
  `not_derived` for a model the derivation gives no entry, with a warning,
  since the component refuses to load an entry naming a model the manifest
  lacks).

An inline comment added to an entry is part of it, so it makes the entry a
hand edit. The derivation is recorded in the same write that stores the plan
(#1825): a store that cannot write the record stores no plan. A plan whose
derivation was not written (see below) records nothing, so the last
derivation written stays the reference. The plan is pinned to the file as the
derivation read it, an absent file included: a file saved, created or removed
between that read and the plan's storage refuses the plan, naming the file,
rather than being pinned as its preimage and overwritten on apply; plan
again. A plan document (`transform export`) carries the derivation inside its
digest, and `transform apply --plan-file` records it in this checkout's plan
store, where there is one, as an applied plan, so the next plan reads it as
the reference; with no store, nothing is recorded and the offline apply still
needs none. A file reverted through git, or written by a plan applied in a
checkout whose store never saw it, reads as hand edits where it differs from
the reference this checkout holds. To give an
entry edited or removed by hand back to Dex, write it as the derivation gives
it (each divergence carries it, under `derived`), and the next plan re-derives
it from then on.

The new file is the old one with only Dex's own entries replaced, removed or
added, and Dex's own job (see "Scheduled checks") added or brought up to the
settings by the same rule, so comments, other entries and other jobs keep their
bytes; the file's line
endings are the edit kind's (read as LF, written in the platform's). Entries
written as one flow sequence, or a flow mapping Dex would change, cannot be
spliced: the derivation is reported and not written. A file the schedule
reader refuses refuses the plan and is never overwritten. With no file and
nothing to schedule, no file is written. The same declarations, catalog and
file give the same bytes, whatever order the models are read in.

`data.orchestration` on the plan holds the file's path, whether it was
`derived` and `written`, the `reference` it was compared with (`last_plan`
with its `plan_id`, `tree_before_plan` or `no_file`), one row per entry with
its `status` (`added`, `changed`, `unchanged`, `hand_edit_stands`,
`hand_removal_stands`) and its `notes` and `warnings`, the `divergences`, the
`orphans` and the `probe_cost` (below).

### Dagster+ credit estimate

On a Dagster project, when the plan can read the schedule it leaves,
`data.orchestration.credits`
shows `materializations_per_month` for the 30 days after the plan time. Each
cron runs in its own time zone. For example, 50 models running once a day
give 1,500 materializations. Source observations, asset checks and seeds add
none.

A downstream model follows the schedules of the models that depend on it, and
so does a snapshot, which Dagster runs with them ("When seeds and snapshots
run" below). It counts once at each distinct moment any of them runs, however
many paths or schedules meet there, since Dagster builds it once. For example, a
staging model read by one mart on `0 */12 * * *` and another on `0 */4 * * *`
counts 6 times a day, not 8.

Set `orchestration.dagster_credit_price_usd` in `.dex/config.yml` to your
non-negative price per credit to include `estimated_cost` in USD. Without
a price, the plan reports only the count. The plan warns when the count and
cost omit scheduled models from installed packages. If the USD estimate exceeds
the numeric range of the plan, it reports the count and a warning. The
`probe_cost` field covers source observation probes only. It excludes warehouse
costs for model materializations, even when no sources are observed.

What the estimate leaves out:

- **Ops.** Dagster+ [defines a credit](https://dagster.io/pricing) as an asset
  materialization or an op executed, and every run executes at least one op.
  `estimated_cost` prices the materializations alone, so it is too low, most of
  all for small, frequent runs. A note under `data.orchestration.notes` says so
  whenever the plan shows `estimated_cost`.
- **Ticks that build nothing.** The count takes every tick as a build. A model
  that reads an observed source is skipped at a tick where the source has no new
  data ("What a model reads at its tick" below), so the count is too high where
  the source loads less often than the model's cron ticks.
- **Builds between ticks.** A model with a deadline is built once more when its
  source loads after the tick and before the deadline. The count leaves these
  builds out, so it is too low where a source often loads late.
- **A snapshot's own condition.** A snapshot whose own `meta.dagster` gives it an
  `auto_materialize_policy` is counted as if it ran with the models that read
  it, so the count can be too high or too low for it.

### What the plan shows of the schedule it leaves

Read from the file as the plan leaves it: the derived file, or, where the
derivation could not be written, the file on disk (#1724). A payload that
writes `dex_schedule.yml` itself, with or without a dbt edit, is not derived
over (`derived: false`), and the file it writes is read the same way: every
entry the derivation would not write as it stands is judged against its
window as a hand edit. The rows are the derivation's, so such a plan has none,
and each probe's cost is under `probe_cost.sources`.

- **The rows, changed first.** Every row whose `status` is not `unchanged`
  comes first, then the unchanged ones; within each group, models before
  sources, each by name, so the order is the same whatever order the models
  were read in. A model row carries `partitions` where its model declares
  them.
- **Orphans** (`data.orchestration.orphans`). A model no trigger reaches,
  which only a hand edit (or a derivation that could not be written) leaves:
  the derivation gives every model an entry. A model is reached by an
  `on_cron` entry of its own, or by a `downstream` entry with a model below
  it, at any depth, that has one, since `any_downstream_conditions()` runs it
  when that model's condition does. Each orphan carries its `reason`
  (`no_entry`, `trigger_none`, `no_scheduled_model_below`), its `trigger` in
  the file, what the declarations give it (`derived`), and the `declaration`
  that would schedule it: its own carried freshness
  (`columns.<column>.freshness.<field>`), else that of the first consumer
  below it that has one, else `orchestration.default_schedule`; a plan
  warning names it. An entry naming a versioned model's bare base name is
  read as reaching every version. The file's `jobs` reach no model, since a
  job runs checks alone, and a source is never an orphan:
  nothing materializes a source, and one not observed is said by the notes
  and the divergences.
- **A trigger outside its window** (`reason: outside_window` under
  `data.orchestration.divergences`, beside the entry's own `edited`, `added`
  or `not_derived`). An `on_cron` entry kept as a hand edit whose ticks miss
  its own freshness policy on some day of the coming year, the clocks'
  changes included, naming the `policy`, the first such `day` and a
  `detail`. For `materialized_by`, a deadline tick with no trigger tick in
  `[deadline - lower_bound_delta, deadline)`: a trigger at the deadline
  itself starts a run that ends after it, which is how a trigger at a time
  the clocks skip lands on a deadline at the gap's end on the day the clocks
  go forward. For `materialized_within`, a gap longer than `fail_window`:
  between two ticks, such as `0 */6 * * *` against a `6h` window in
  `Europe/Rome`, 7h apart on the day the clocks go back; from the last tick
  before the plan (else from the plan) to the first after it; or after the
  year's last tick, each only where the window passes within the coming
  year. The `day` is the one on which the window passes. A deadline's
  triggers are read back its whole `lower_bound_delta`, a monthly one's
  included. A `fail_window` longer than a year is judged the same way (#1851);
  an entry whose `lower_bound_delta` is longer than a year is not judged, and a
  warning names it and says why; any other entry the judge cannot read is said
  in a warning as not judged. Neither is a refusal. Ticks are placed as
  Dagster places them ("Deadlines", above), and a cron that ticks every
  hour, however written (`*`, `0-23`, `*/1`), ticks at both passes of a
  repeated hour. The two day fields combine as Dagster's iterator combines
  them (#1941): a day field restricts nothing when one of its items is a bare
  `*`, or when it names every day it can (`*/1`, `1-31`, `0-6`) and the other
  day field holds a `*`, and where both restrict, either matching is enough.
  So `0 2 */2 * 1` ticks on every other day of the month or on a Monday, and
  `0 2 */2 * 0-6` on every other day of the month only. An entry Dex wrote is
  not judged.

### The probe price

Each `observation` entry of the file names a probe that the source observation
sensor ("The source observation sensor", below) runs in production every
`orchestration.observation.minimum_interval`. Nothing in a plan runs a probe:
the plan prices what each probe would cost, in the shape of the generated
tests' cost (`references/command-contract.md`), from the read the probe makes
at its rung. That read is defined once, in `exmergo_dex_core.orchestration_probe`,
and the sensor runs the same statement:

| Rung | What it reads | What one tick costs |
|---|---|---|
| `metadata` | the relation's last-modified time in its catalog entry, no statement over its rows | the connector's own declaration, read off its adapter with no connection: `0` on DuckDB and BigQuery (`tables.get`), and on a provisioned Redshift cluster; the 60-second billing minimum on Redshift Serverless; unknown (`rung_cost_unknown`) where a connector declares nothing, or where the Redshift deployment cannot be told (no settings resolve, or the connection is a host's), never zero |
| `pruned` | the window statement (below) with `WHERE <column> >= <the older window bound>` | unknown (`rung_cost_unknown`): its bound moves every day, and no connector in this release prices that read before it runs |
| `scan` | the window statement, with no filter | the connector's size-based price for that statement (`size_estimate`), over the size production's catalog shows for each relation the statement reads, read from metadata alone, never a row |

The window statement counts, and never returns a value (the orchestrator pins
values-free mode, which refuses `MAX`): for two bounds, each a whole UTC
midnight, the rows whose capture time is at or after the bound and the sum of
their seconds after it, `dex_rows_previous`, `dex_seconds_previous`,
`dex_rows_current` and `dex_seconds_current`. The column is read as seconds the
way `maintain verify` reads a freshness, and the pruning bound is typed as the
column is (a date, a timestamp with or without a zone), so the filter compares
the raw column and a partitioned relation prunes.

When a plan changes a source's database, schema or table identifier, Dex
uses the new relation for partition metadata, probe pricing and tests that
read the source, including scheduled checks. For example, changing the
identifier from `orders` to `orders_v2` prices the scan of `orders_v2`
even while `orders` still exists. Unchanged sources keep their manifest
placement. A source override affects only its named package, including
tables that inherit the source's schema. Fields that stay inherited use
their parsed values. Removing an override can leave the underlying value
unknown until dbt parses the change.
If the changed relation needs dbt rendering or lacks a database,
its price is unknown (`placement_changed`) and the daily total is partial.
The same allowlist and catalog safeguards apply to the new relation.

Two costs are kept apart: the probe's own, per tick, and Dex's own read to
price it. A `metadata` probe needs no read; a `scan` probe's size is read only
inside the source allowlist (`outside_allowlist`), and not where reading the
catalog bills (`metadata_read_billed`: Redshift Serverless, decided before any
connection, or an adapter whose `catalog_read_billed()` says so). Each
observed source's row carries `cost`: its `rung`, and `status: estimated` with
`per_tick`, `unit`, `relation` and, for a `scan`, the `statement` priced, or
`status: unknown` with a `reason` (`prod_unset`, `relation_not_found`,
`no_size_in_metadata`, `outside_allowlist`, `metadata_read_billed`,
`connection_unavailable`, `rung_cost_unknown`, and the generated tests' own
`metadata_unreadable`, `no_size_estimator`, `estimate_failed`, and
`relation_unnamed` where the statement cannot be built for the relation in
the connector's dialect). With
`<connector>.prod` unset, every probe is `prod_unset`, with a warning naming
the key.

`data.orchestration.probe_cost`, present wherever a Dagster project's file is
read (with no source observed, `per_day` is a complete zero), holds the `basis`
(`prod`, `paradigm` and `unit` of the configured deployment,
`read_at`, and a `note` that each estimate is per tick at today's size),
`minimum_interval_seconds`, each source's record under `sources`, and
`per_day`: `ticks`, the most ticks one day holds (a day over the interval,
rounded up: 96 at `15m`, 206 at `7m`, 1 at `1d` or longer), and the sum of
each priced source's per-tick estimate times it, with how many sources were
`estimated` and `unknown`, and `complete` only where every source was priced.
A total is summed within one unit: where sources are priced in more than one,
`estimate` is null and `by_unit` gives each unit's.

## Loading the code location before a plan is stored

With `orchestration.vendor` set, a plan that derives the schedule (it edits the
dbt project) or edits files under `orchestration.path` is loaded by Dagster
before it is stored (#1724). With orchestration off, no `dg` runs.

- **The copy.** A throwaway copy of the repository as the plan leaves it: the
  dbt project, the code location at `orchestration.path`, and
  `.dex/config.yml` alone from `.dex`, at the same relative places, with every
  edit of the plan, the derived `dex_schedule.yml` included, overlaid. It leaves
  out what dbt's parse copy leaves out (`.git`, `.venv`, warehouse files, the dbt
  project's `target/` and `logs/`), keeps `dbt_packages/`, and leaves out
  Dagster's local state (`.local_defs_state`) and every `dex_schedule.graph.json`,
  so the load reads the plan and the comparison reads only the graph this load
  wrote. (Every `dg` command sets `DAGSTER_IS_DEV_CLI`, so the load refreshes the
  dbt component's state anyway; a stale state is never what it reads.) A
  symbolic link or a Windows junction is copied as what it points at where
  that is inside the repository and outside every folder the copy leaves out,
  and is left out, and named, otherwise; the copy holds no link, so nothing
  written into it reaches outside it. Apply writes through a link, so an
  edit is written at every path in the copy that names the edited file: the
  file itself, each link to it, and the same place under each folder link
  above it (a new file included). A delete of a link removes that link
  wherever the copy holds it; a delete of a file removes it wherever the copy
  holds it, and is refused where a file link the copy holds (one in the dbt
  project or the code location) that the plan does not delete would be left
  naming nothing, naming each such link, since the copy holds no link to
  leave dangling: delete or repoint it in the same plan. A link elsewhere in
  the repository is not checked. A link a delete removed stays removed when
  a later edit of the plan writes the file it named; a file a delete removed
  comes back at every path naming it when a later edit writes it. Files keep their mode, so an
  executable helper stays executable. A dbt project or code location folder
  that is itself a link out of the repository is refused. Where the dbt
  project is the repository's root, the copy is the whole repository less
  those folders, so a large folder there (`node_modules`, data files) is
  copied on every plan.
- **The load.** `dg check defs --use-active-venv` in the copy's code location,
  with the `dg` installed beside the interpreter running Dex (never one found on
  `PATH`) and the location's `src` on `PYTHONPATH`. The load gets its own
  `DAGSTER_HOME` with telemetry off, none of `DEX_RESULT_MODE` or
  `DEX_SESSION_CEILING_CAP`, none of the variables no dbt child of Dex holds
  (ClickHouse Cloud's control-plane keys), none of dbt's path variables (`DBT_PROJECT_DIR`,
  `DBT_TARGET_PATH`, `DBT_LOG_PATH` and their kin, so its parse never writes
  into the real tree), and every HTTP and gRPC proxy variable pointing at a
  closed loopback port, loopback excepted (dbt's `--version`, which
  dagster-dbt runs, otherwise asks PyPI for its latest release). That
  turns away a client that honours the proxy variables; it is not a network
  sandbox, and a client that opens its own connection is not stopped. Dex
  waits 600 seconds for it. Past that it stops the process tree
  (`os.killpg`, or `taskkill /T`), which can take up to a minute more, and
  refuses the plan, naming the 600 seconds. A plan that is interrupted
  (Ctrl-C, a signal) stops the tree the same way and then lets the
  interruption propagate; it is not reported as a timeout.
- **Packages.** dagster-dbt runs `dbt deps` at every load where
  `packages.yml` or `dependencies.yml` exists (`install_deps` defaults to
  true), and the load's proxies are closed. So each Dex component, and each
  plain `dagster_dbt.DbtProjectComponent`, is given
  `project.install_deps: false` in the copy (never in the tree), and the
  load parses the packages `dbt_packages/` holds. A declared package that is
  not installed refuses the plan with dbt's count of what it expects and
  finds, and `dex transform deps` installs it. An ejected module prepares
  its project in its own code, which the copy does not rewrite. The eject
  writes `install_deps=False` when the component leaves it unset, so the load
  runs no `dbt deps`. A module that sets it to `True`, or leaves it unset (as
  one ejected by an earlier version may), reaches for the package hub, and the
  plan is refused saying so. Give its `DbtProject` `install_deps=False`.
- **A file that moves while the load runs.** Each file the plan edits is
  hashed before the copy is built, again after the load, and again after
  the second load the held-out cases may run (below). One that changed
  during either load (a teammate's save) refuses the plan, naming it: the
  load read the earlier text, and the plan would pin the later one. The gap
  between the plan's first read and the copy is older than this check.
- **A load that fails** refuses the plan. Where the component refused, the
  refusal carries the component's own message, never Dagster's stack trace.
  The component reports a refusal by a stable code: its `DexComponentError`
  reads `[dex:<code> <key>=<value> ...] <message>`, and the plan shows the
  message Dex holds for that code, filling in only parameters shaped like
  identifiers (a target, a model, a line, an attribute path) and showing any
  other as `<withheld>`. Nothing after the bracket is read. Team code runs in
  the same `dg` process and can print a line that looks like the component's,
  so it can at most pick one of Dex's messages, never write one. Free text the
  component adds for a person reading the exception itself (Dagster's own
  words on a freshness policy, for example) is said to be withheld. Where
  something else failed (a Python error in a team's own defs file, a
  `defs.yaml` Dagster refuses), and where the line names no code Dex defines,
  the refusal names the file and the line, and the exception's type or that
  Dagster's component-file check refused it, and withholds the message, which
  comes from the team's files and may hold anything. Only the component's own
  exception line, by its fully qualified class, is read as the component's
  reason. A location with no Dagster project (no
  `pyproject.toml` with `[tool.dg]`, no `dg.toml`) is refused by name. Without
  the `[dagster]` extra the plan is refused, naming the extra and `--no-parse`.
- **A load that succeeds** leaves the graph the Dex component wrote. It is
  read only where it names `dex_schedule.yml` and that file's digest as
  what the component applied. It is compared only with a manifest this load
  wrote inside the copy: in the folder a Dex component's
  `project.target_path` names, else `target`. dagster-dbt runs the parse with
  that folder as `DBT_TARGET_PATH`, which overrides `dbt_project.yml`'s own
  `target-path`, so that setting never decides where the load writes. Those
  folders are left out of the copy, so a manifest found
  there is this load's, and one that resolves outside the copy is never
  read. It is compared with the index of the copy through
  `graph_check.compare_project`
  ("Which graph answers what" in `references/project.md`), the component's
  asset keys read back to the dbt nodes behind them. Each edge one side holds
  and the other does not (`only_in_index`, `only_in_graph`), each edge naming no
  node (`unresolved`, such as a versioned model's bare name), each node one
  side lists alone (`node_only_in_index`, `node_only_in_graph`) and each kind
  the two disagree on (`kind_differs`) is listed under
  `data.orchestration.graph_disagreements`, as codes and identifiers.
- **A `downstream` entry** of the schedule the plan leaves, whose reaching
  edges (the edges out of it and out of every model below it, on either side)
  hold an edge one side lacks or names no node, refuses the plan: it would be
  derived on one graph and run on the other. A disagreement no `downstream`
  entry reaches is listed and warned about, and the plan is stored.
- **Not compared, never agreement.** Where no graph is written, the comparison
  is reported `not_checked` with its `reason_code` and never refuses: `ejected`
  (an ejected location writes no graph file), `no_dex_component` (only the
  plain `dagster_dbt.DbtProjectComponent`), `graph_not_written` (the
  component's write failed, or its schedule is in another folder),
  `schedule_mismatch` (the graph was built from another schedule file, or
  another text of it), `graph_unreadable` (the file does not read, or is not
  the shape the component writes), `manifest_not_written` (the load left no
  manifest to compare with: without one, an edge into a disabled model
  would read as a disagreement), `manifest_outside_copy` (the manifest's
  folder resolves outside the copy) and `manifest_ambiguous` (the Dex
  components name more than one `project.target_path`).
  `graph_disagreements` is then absent.
- **`--no-parse`** runs neither the load nor the comparison, and says so in the
  plan's warnings (`load.status: not_run`, `reason_code: no_parse`).

- **The held-out cases** the graph file records (`scheduled_checks.cases`,
  see "Scheduled checks" below) are read against the code location as it
  stood before the plan (#1886). A refusable case the location did not have
  before the plan is one the plan's edits make, and refuses it, naming each
  unique id. The cases before the plan come from a second `dg check defs`,
  on a throwaway copy of the repository with no edit overlaid, so dbt parses
  on the component's own target and settings, as in the load of the plan's
  copy; a case whose unique id and kind are not among them is new. The
  second load runs only where the graph file records a case that can
  refuse, and costs as much as the first. A case already standing is a
  warning naming it, and the plan is stored. A `case_variant` is a note on
  Windows alone and never refuses, nor does a `tagged_parent`, new or not.
  Where the location before the plan cannot be judged (it holds no Dex
  component a load reads, its load fails, or the load writes no graph file
  recording cases), each case is a note, none refuses, and `before` says
  why. The cases are read whenever the graph file is: with `ejected`,
  `no_dex_component`, `graph_not_written`, `graph_unreadable` or
  `schedule_mismatch` above they are not, while with a `manifest_*` reason
  the graph comparison is skipped but the cases are still read, and can
  still refuse the plan. A graph file whose `scheduled_checks.cases` is
  absent or not a list reads `no_cases_recorded`; one whose list is empty
  is `clean`.

`data.orchestration` adds `load` (`status`: `loaded` or `not_run`, and any
`skipped_links`), `graph_check` (`status`: `agree`, `disagree` or
`not_checked`, with its `reason_code`, `counts` and `limits`),
`graph_disagreements`, `job_reach` (`status`: `clean`, `noted` with the
`jobs` reaching other tests, each `name` and its `tests` (one of the job's
own checks another op's build runs again among them, #1976), and `unread`, the
jobs whose selection dbt could not read at load; or `not_checked` with its
`reason_code`: the comparison's above, `no_parse`, or `no_reach_recorded`
where the graph file's jobs are not a list or a job's record has no
`reached`), and
`held_out_check` (`status`: `clean`, `noted` or
`not_checked`, with its `reason_code`; checked, the `exclude` form, the
noted `cases`, each `unique_id` and `kind`, and `before`: `compared`,
`not_needed` where no case can refuse, or `not_compared` with its
`reason_code`: `pre_plan_not_loadable`, `pre_plan_load_failed` or
`pre_plan_graph_unread`). Each note and refusal says what its case does
under the exclude the graph file records as in force: the tag exclude,
or one selector per test or none.

### When the schedule drifts

`maintain snapshot` fingerprints the schedule file and each `defs.yaml` as the
third project layer, and `maintain check` holds the file to what the
declarations and the catalog give now (#1736). An entry Dex wrote that would
now be derived differently is `orchestration_stale`, naming the fields (and,
for a probe, the `rung` it would take and why); an entry edited by hand is
`schedule_hand_edited`. `maintain reconcile orchestration` re-derives the stale
entries as a plan and keeps every hand edit. See
`skills/maintain/references/axes.md`.

### When a deadline is at risk

A deadline met today can be missed next month as a model's runs grow. Where
`orchestration.instance` names a Dagster instance, `maintain check` holds each
`materialized_by` entry to its model's successful runs among the instance's
newest 100 (#1734): a run's transit is the time from the trigger tick at or
before its start to its end (from its own start where it started more than 15
minutes after that tick, so the runs an earlier cron triggered are not
measured from a new lead's tick), and the lead is the time the schedule as it
stands leaves from a trigger tick to the next deadline tick. A run answers the
deadline after the tick it follows, however late it started (a run started at
07:05 for a 05:00 tick misses a 07:00 deadline, never meets the next day's),
and only the first successful run after a tick counts: a later one is a rerun. Where the 95th percentile of the transits exceeds the
lead the finding is `deadline_at_risk` (medium), high where a run already ended
after its deadline. Below five successful runs, or with the history unread, it
is `deadline_unchecked` (low), never clean. With no instance configured, a
warning says the deadlines were not held to their runs.

`maintain reconcile orchestration` proposes a longer lead as a plan
(`data.deadline_plan_id`, never applied): the percentile rounded up past itself
to the next 15 minutes, declared as the deadline's own `lead` on the model's
column, which the same plan derives into the entry's trigger and
`lower_bound_delta`. A lead is never proposed at or past the deadline's
smallest interval between ticks, or a day, since the run would then start
before the previous deadline: there the finding says the deadline cannot be met
by moving the trigger and names the declaration.

The lead is declared only on a column whose deadline is the one the runs were
measured against (the same time, zone and days): a deadline declared again
since `maintain check` gets no lead, with a warning to check again. The
proposal is mechanical only where the plan moves the entry's trigger: an entry
edited by hand stands, the declaration alone moves nothing, and the proposal
stays advisory and says so. A lead plan that would edit a file the project's
own reconcile plan edits is not offered, since the two would conflict: apply
that plan, then reconcile again. The same plan re-derives the schedule's stale
entries only where it writes each as the comparison does; any other stale
entry waits for the lead plan to be applied. Each re-derived schedule plan is
pinned to the file as the comparison read it, so a file edited in between
conflicts at apply rather than being overwritten. With no record of what Dex
wrote (no applied plan, no snapshot entry), an entry the file lacks is not
added, since it may have been removed by hand; with no file at all, the whole
derivation is written.

### Whether the schedule can run as it says

`maintain verify` holds the schedule to the project as it stands, with no
baseline and no run history (#1737): a declared deadline no trigger reaches in
its window (one listed under `not_carried` included, judged against the
trigger that carries the other) or an `on_cron` entry whose ticks miss its own
window is `deadline_unreachable`; a root model nothing triggers, above a model
that declares freshness, is `root_untriggered`; an entry naming a model or
source the project no longer defines is `schedule_entry_dangling`; on an Airflow
project, a dependency the DAG renderer refuses is `airflow_dependency_refused`
and an entry with `partitions` is `airflow_partitions_refused` ("Rendering
Airflow DAGs with Cosmos" above); and a code
location that does not load is `orchestration_unloadable`. With no
orchestration block, `data.suppressed.orchestration` says the contract was not
checked. See `skills/maintain/references/axes.md`.

### Which models the schedule reaches

`maintain coverage` answers the coverage question for the schedule (#1755),
read the same way and as free: `data.schedule` lists each selected model with
its own entry's `trigger`, `cron`, `tz`, `evidence` and `line`, and
`reached_by`, the `on_cron` entries whose runs build it. A model no trigger
reaches comes first, with a `reason` (`no_entry`, `trigger_none`,
`no_scheduled_model_below`) and the `declaration` that would schedule it, and
`summary.models.scheduled` is the share reached, `complete` when every model
is. An ephemeral model builds no asset and is counted under `not_assets`,
outside the ratio. Where the file was not read, `data.schedule` is `not_read`
with a `reason_code`, and no ratio is given.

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
  every dbt source that no `observation` entry names and every seed. No
  schedule materializes or observes either, so neither is newly updated, and
  `on_cron`'s `all_deps_updated_since_cron` would never be true for a model
  reading one. An observed source, and a parent on another cron that waits on
  one, are read against the model's own last build instead of the tick, and a
  parent on another cron that waits on none against its own latest tick (see
  "What a model reads at its tick", below). Every unobserved source and every
  seed is ignored, not only the model's own parents, because a `downstream`
  parent evaluates this condition against its own parents. A key is read through
  the component's translator, as the models' dependencies are, so a
  `translation` that changes keys (a `key_prefix`) changes the ignored keys
  alike.
- `downstream`: `AutomationCondition.any_downstream_conditions()` (beta in
  Dagster; the `[dagster]` extra pins its floor). `none`: no condition. A model
  with no entry keeps the stock component's spec. A snapshot, which no entry
  can name, carries the `downstream` condition (see "When seeds and snapshots
  run", below).
- `freshness`: `FreshnessPolicy.cron(deadline_cron, lower_bound_delta,
  timezone=tz)` or `FreshnessPolicy.time_window(fail_window, warn_window)`. A
  policy Dagster's own validation refuses (a lower bound longer than the
  deadline's interval) refuses to load, naming the entry.
- every dbt test's check is blocking exactly when the test's `severity` reads
  as `error` (the default, and any value other than `warn`, by the one rule
  `dbt_tests` reads a severity by), except a held-out test (a monitor, or a
  `dex_scheduled` test), which never blocks (see "Scheduled checks").
  `on_cron` alone waits only for a
  parent to update, and a parent whose error-severity test failed has updated,
  so it is the `all_deps_blocking_checks_passed()` in a child's condition that
  stops the child after the failure; a `warn` test never stops it.
- each `jobs:` entry: a job of checks and its schedule (see "Scheduled
  checks").

An entry naming a model or source the manifest does not have refuses to load,
naming it.

**What a model reads at its tick** (#1957). Dagster's `on_cron` counts a
dependency only where it updated after the tick, so a load that landed at 04:30
is not there for the 05:00 tick, and a parent built at 05:00 is not there for
its child's 06:30 one. The component replaces that reading for two kinds of
input, each found from the model up through its `downstream` parents (and
through snapshots and ephemeral models), stopping at a model on a cron:

| What the model reads | At its tick, it is built where |
|---|---|
| an observed source | the source changed since the model was last built |
| a parent on another cron, which no observed source holds back | the parent was built since the parent's own latest tick |
| a parent on another cron that waits on an observed source, directly or above it | the parent was built since the model was last built |
| a parent on the same cron, or any other dependency | it updated since the tick, or is requested with the model (Dagster's own reading) |
| a seed, or a source no entry observes | at every tick: it is not waited for |

So a source that changed before the tick is built at the tick, with the model's
`downstream` parents and once; one that changes after it is built when the
change is observed; and with no change since the last build nothing is
requested. Where a model reads several observed sources, it and its `downstream`
parents are requested together once the last one has changed. A model with
neither kind of input keeps `on_cron` as Dagster gives it.

A tick built from what came before it (a weekend's loads under a weekday cron)
may come before the day's own load. Where the model declares a deadline (a
`materialized_by` policy), an input that changes after the tick and before that
deadline builds the model once more, once per input and tick, so a source that
loads all day costs one more build and not one per load. It waits for a build
already running. Past the deadline, and for a model that declares none, such a
change waits for the next tick, since nothing tells a late load from the next
day's early one.

"Last built" is the model's last materialization, so a failed build uses up no
change and is tried again at the next tick. A change observed while the model is
requested or running still counts after it, since that build may not have
read it, and so does one observed in the same evaluation as a build's end: at
worst one more build. The conditions are Dagster's built-in ones, so its default
automation sensor evaluates them.

What follows from the rule:

- A source that loads in several parts is built at the tick from the parts that
  have landed, and with a deadline once more for the first part after it. Where
  the model has to hold all of them, move the tick past the last part (the
  deadline's `lead`).
- A tick with no load stays open, and the next load serves it when it lands,
  which can be before the next tick. A daily tick over a load that skips the
  weekend is built on Monday when the load lands, at 04:30, and each later day
  alike: the data is there by the deadline, while a `materialized_by` policy,
  whose window opens at the tick, reads that build as too early. A cron that
  names the days the source loads has no such tick.
- Where only one of a model and its `downstream` parent is partitioned, Dagster
  gives each its own run. At the tick the model waits for its parent; the one
  more build for a late input requests both at once, so the model may read the
  parent as the tick left it, and holds the late input at its next build.
- A child whose tick comes before its parent's is built at its own tick, from
  the parent's previous build, rather than held until the parent runs.
- Dagster keeps what changed from the first evaluation on. A change observed
  before the automation sensor first evaluates this condition (a new
  deployment, or an upgrade that brings the condition) is not known to it, so
  the model may wait for the next one.

**When seeds and snapshots run** (#2257). No entry in `dex_schedule.yml` names
either, a package's included, so the Dagster component and an ejected project
give each one rule:

- **No schedule loads a seed**, and no model waits for one. Load it once (`dbt
  seed`, or materialize it in Dagster), and again when its CSV changes. Until
  then, each tick's run of a model that reads it fails, because its table does
  not exist. An `error` test on a seed runs when Dagster materializes the seed
  (`dbt seed` alone runs no test). Its failure does not stop the models that
  read the seed at their later ticks, unlike a failed test on a model.
- **A snapshot runs with the models that read it**, as a `downstream` model
  does: at each tick of an `on_cron` model below it, at any depth, in one run
  with that model and the `downstream` models between them (a partitioned model
  has a run of its own, after it), and once more where a late load builds that
  model again. A failed `error` test on it stops the models below it, as one on
  a `downstream` model does. A snapshot that no scheduled model reads never
  runs.
- **A project that also runs its snapshots in a job of its own runs them
  twice.** The simple answer is to drop that job. To keep it, leave the
  snapshots out of the component (`exclude`), and have the job materialize the
  same snapshot assets in the same Dagster after the models that read them are
  due. Each model is then built right after its snapshot. Where the job runs
  before the tick, the model is built right after the snapshot too, from the
  second day on, and not at its tick. A job outside Dagster (dbt's own
  scheduler, a plain cron) reports nothing to Dagster, so with the snapshots
  excluded those models are never built.
- A snapshot whose own `meta.dagster` gives it a condition
  (`auto_materialize_policy`) keeps that one, and does not run with its readers.
  A model on a cron that reads it waits until that condition updates the
  snapshot after the model's tick, which may be never. Remove the policy to have
  the snapshot run with the model.

**Time partitions** (#1738). Each model whose entry carries `partitions` is
built apart from the rest of the project: one dbt assets per `grain` and
`start`, its partitions UTC days (`DailyPartitionsDefinition`) or hours
(`HourlyPartitionsDefinition`) from `start`'s midnight, with a single-run
backfill policy. The rest of the project is the unpartitioned assets
dagster-dbt builds, with those models excluded from its selection. A run of a
partition, or of a range of them, runs dbt once and passes the window as the
vars `min_date` (the window's first instant) and `max_date` (the first instant
after it), in UTC: `YYYY-MM-DD` at a day grain, `YYYY-MM-DD HH:MM:SS` at an hour
grain. A 90-day backfill is one run and one dbt invocation passed the 90 days;
a one-day materialization passes that day and the next. Where the component's
`cli_args` already pass `--vars`, the window is merged into them (its own keys
win, with a warning naming any it overrides). A run with no partition (a job
of checks, see "Scheduled checks") passes no window: one job holds checks of
partitioned and unpartitioned assets alike.

- An entry with `partitions` naming a model the manifest does not materialize
  `incremental` refuses to load, naming the entry: a table or a view is
  rebuilt whole by each run, so one partition's run would leave only that
  partition.
- A component that selects with a named dbt `selector` refuses to load where
  an entry has `partitions`, since dbt takes no `exclude` beside a selector:
  write the selection as `select` and `exclude`.
- The model's SQL decides what a window builds. The plan that declares
  `partitions` writes the window into the model's one
  `{% if is_incremental() %}` branch (#1739): a run passed both vars filters
  `>= min_date` and `< max_date` on the time column, and a run passed none
  takes the branch as it was written, its watermark kept as the fallback. A
  model that already reads both vars is left as written, and refused where it
  reads them only outside its `{% if is_incremental() %}` branch, whose
  incremental run would then keep its own filter (#1904). The rewrite, where
  the plan refuses it, and the unit tests that pin both runs are in
  `skills/transform/references/declarations.md` and
  `skills/transform/references/incremental-repairs.md`.
- A window is selected whole on every run, so a partition run again (a retry,
  a backfill over loaded days) selects its rows again. The plan refuses the
  rewrite, and a model left as written, where that run would add them twice: an `incremental_strategy` of
  `append` (set, or the adapter's default) or `merge` or `delete+insert` with
  no `unique_key`. Rows deleted upstream inside a window stay in the model,
  since replacing by key removes nothing.

**An unpartitioned child of a partitioned model** (#1740). No partition
mapping is written: the child's dependency keeps Dagster's default, which for
an unpartitioned asset on a time-partitioned one is `AllPartitionMapping`
(Dagster's `infer_partition_mapping`; dagster-dbt's
`DagsterDbtTranslator.get_partition_mapping` returns `None`). The component
relies on how Dagster's automation reads that dependency, and a contract test
pins it on Dagster's own evaluator (`evaluate_automation_conditions`) over the
component's own conditions:

- a dependency condition holds where at least one partition of the dependency
  matches (`AutomationCondition.all_deps_match`), and a parent's true
  partitions mapped down to an unpartitioned child give the whole child
  whenever any is true (`AssetGraphView.compute_mapped_subset`);
- so an `on_cron` child, `on_cron(cron, tz) &
  all_deps_blocking_checks_passed()`, is requested at the first tick after any
  parent partition was materialized since the cron tick: the latest one, or an
  older one a backfill re-ran. With nothing materialized since the tick it is
  not requested. A parent on another cron is read as "What a model reads at its
  tick" says, and any one partition answers for it alike;
- a failing blocking check on the parent holds the child back, and a passing
  one does not.

The wait on partitions that never exist is real for a condition that reads
missing partitions, such as `eager()`'s `~any_deps_missing()`; the component
gives a model no such condition. A Dagster release that changes any of the
three readings fails the contract test before it reaches a deployment.

**The first full refresh** (#1740). dbt's first run of an incremental model
runs its full program, with `is_incremental()` false, so it loads the whole
history, while Dagster records only the partitions the run selected; a
`--full-refresh` over a narrow range does the same. So each partitioned
model's dbt assets take a run config of their own, `full_refresh` (default
`false`), and every run that materializes a partition is checked before dbt
builds:

- **The flag.** `full_refresh: true` adds `--full-refresh` to the run's
  `dbt build`. It is honoured only on a run whose partition range is the
  partitions definition's first through latest partition, the latest read at
  the moment Dagster created the run, so a run queued past a partition
  boundary keeps the range it was launched over. A narrower range with the flag fails before any dbt
  runs, naming the range it selected and the range to select
  (`2026-01-01...2026-12-13`). For a selected already-built model whose
  manifest config sets `full_refresh: false`, the run proceeds as written and
  logs a warning naming the model, since dbt ignores `--full-refresh` and runs
  it incrementally over the range instead of rebuilding it from scratch (a
  never-built model still builds from scratch). The unpartitioned assets take no such run config,
  and the rest of the project is not changed.
- **A never-built model.** The run reads whether each of its selected models'
  relations exists with one
  `dbt run-operation dex_relations_exist --args '{unique_ids: [...]}'`, a
  macro Dex ships over `adapter.get_relation`: catalog
  metadata only, at the database, schema and alias the manifest resolved for
  the model (a custom `generate_schema_name` included), with the adapter's own
  case and quoting rules, the call dbt's own materialization reads the
  relation by. It passes the `--vars`, `--profile`, `--target` and
  `--profiles-dir` the run's `dbt build` passes (the last of each, as dbt reads
  them), and it runs under the build's job environment, `ORCHESTRATOR=dagster`
  and `JOB_RUN_ID` set to the run's id, restored after the read as they are
  after the build (#1921), so it reads the connection and schema the build
  writes to (a component's `cli_args: [build, --profile, other]` included) and
  a var or an `env_var()` a project's profile or `generate_schema_name` reads
  resolves as the build's does, and it runs at info log level whatever
  `DBT_LOG_LEVEL` or `DBT_QUIET` the deployment sets. It reads no row, and its one answer line, `DEX_RELATIONS_EXIST
  <JSON object>`, holds a boolean for each model asked about and nothing else;
  the read collects dbt's JSON log from the process directly without echoing
  dbt's events or unparsed lines to the step's stdout (#1913). Any other answer
  fails the run, and neither the failure message nor the step's stdout repeats
  the macro's text. A
  missing relation without the flag fails the run before dbt builds, naming
  the flag and the whole range; with the flag over the whole range the run
  goes on; a present relation runs as before. It costs one more dbt invocation
  per partitioned run.
- **dbt failing inside the read** (an adapter's approximate match on a relation
  written in another case, say) fails the run before dbt builds, naming the
  `dbt run-operation` command that shows dbt's error. dbt's own words are
  carried into neither the failure message nor the step's stdout.
- **The macro.** The plan that writes a `partitions` entry into
  `dex_schedule.yml` writes `dex_relations_exist` into the dbt project's macro
  paths where the project defines none, as a plan writes a generated test's
  macro; a copy the project already has, under any file name and however it
  differs, is the project's, and `dex transform macro dex_relations_exist`
  shows the difference. A macro edit is global to the downstream impact check, so a plan that also
  edits model SQL other than a partition window rewrite (#1739), and is not
  global already, leaves the macro out with a warning naming
  `dex transform macro dex_relations_exist`, the plan that writes it alone. A partitioned run whose manifest holds no macro of
  that name fails before any dbt, naming it, that plan, and
  `dex transform macro dex_relations_exist`, which writes it alone.
- A run with no partition (a job of checks) and a run materializing nothing
  read no relation and pass no flag.

**Owners and groups** (#1752), on every node, whether an entry names it or not:

- `meta.owner` becomes the asset's owners: an email or `team:<name>`, or a list
  of them. Dagster's own `meta.dagster.owners` wins over it. An owner Dagster
  cannot take (`alice`) is left out and logged as a warning naming the node, and
  the code location still loads. A node with no `meta.owner` keeps
  dagster-dbt's owners, which is none unless its dbt group names an owner.
- `group_by_folder: true` groups each model, seed and snapshot by its first
  folder under the dbt paths (`models/staging/stg_orders.sql` is `staging`), as
  dagster-dbt's own directory fallback reads it. An explicit `meta.dagster.group`
  or dbt `group` wins, a node at the top of its paths keeps `default`, a source
  keeps its own group, and a folder Dagster cannot take as a group name
  (`my-folder`) is logged and left out. Off by default: turning it on regroups
  every asset, and any job that selects a group.

```yaml
attributes:
  # ...
  group_by_folder: true
```

A `translation` set in the component still has the last word on both.

**Code references** (#1754). Each asset carries a code reference to the file
dbt reads it from (a model's `.sql`, a seed's `.csv`, a source's YAML), as
dagster-dbt's do, pointed at that file in the repository: under the
`project_dir` the `defs.yaml` names, not under the copy of the dbt project
Dagster keeps as the component's state (`.local_defs_state/`), which is not in
git. Dagster adds a second reference of its own, to the component's
`defs.yaml`. On by default; dagster-dbt's own setting turns them off:

```yaml
attributes:
  # ...
  translation_settings:
    enable_code_references: false
```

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
`DEX_` or `DBT_` variable that is not credential-like: no `_`-separated part of
it is `AUTH`, `CONN`, `CONNECTION`, `DSN`, `KEY`, `PASS`, `PWD`, `URI` or
`URL`, and it contains none of `PASSWORD`, `PASSWD`, `SECRET`, `TOKEN`,
`CREDENTIAL`, `API_KEY` and the like. A compound part is not read as its
words, so a credential's variable named that way passes this check: keep
credentials out of these templates, and read them where they are used. Any
other template (another
variable, a variable anywhere else, such as a `translation` description that
Dagster's UI would show, a block, a filter, the deprecated
`{{ project_root }}`) refuses to load, without repeating it. That is how a
deployment sets its own dbt target without its own `defs.yaml`. The component
file, whichever of `defs.yaml`, `defs.yml` or the deprecated `component.yaml`
Dagster loads, holds `type` and `attributes` only: `post_processing` and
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
where the backend runs. A `backend` that is not a name (a connection string
written there), a connection string (a URL, or libpq's `password=` form) or a
credential-like option name, at any depth of the options, is refused without
being repeated, and so is a backend this install cannot select (no shipped or
registered backend, or `module:attribute` that resolves, has the name), since a
credential such as `user:secret` reads as a name. A backend that resolves and
then refuses to build is named, with its message withheld, since it may repeat
an option. The engine is the component's `engine` attribute, and a Dex call made in the code location goes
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
may be that dev target. `dev_build` sets the dev target `transform build`
passed for that load only, whatever `defs.yaml` names, and holds it to
`assert_dev_target`; it is selected only in-process by Dex's own build (see
[Building through Dagster](#building-through-dagster-on-the-dev-target)); no
attribute, environment variable or flag selects it, and a thread or a process
the build did not enter it in loads in `deployment`. In either mode the target checked is
the one dbt runs on: the definitions and each run's dbt resource are built
from the project carrying it, so dbt is passed `--target` and never falls
back to the profile's default or to `DBT_TARGET`. That includes the
`dbt parse` Dagster runs when it prepares the project's state (a `dg` refresh,
`dagster dev`): the environment that prepares it must be able to render that
target's profile, and a macro that reads `target.name`, such as
`generate_schema_name`, sees the checked target there too. The component finds the repository's
`.dex/config.yml` at or above the dbt project, and refuses to load without
one.

### Source asset keys

dagster-dbt keys a dbt source `[source_name, table]`. An ingestion tool's
Dagster integration (Fivetran, Airbyte, dlt, Sling) keys the table it loads
its own way, so without a mapping the two are separate assets in one code
location: the model depends on a source asset nothing materializes, and the
ingestion asset has no downstream. `orchestration.source_keys` names the key
each source takes, the one the ingestion asset already has:

```yaml
orchestration:
  source_keys:
    shop.orders: fivetran/shop/orders
    shop.customers: [fivetran, shop, customers]
```

The component applies the mapped key to the source, with no `translation`
prefix, so every model reading it depends on the ingestion asset and the
lineage is one chain. Everything that reads a source's key reads the mapped
one: the dependencies, the `.ignore()` over unobserved sources, the source
observation sensor and the graph file.

dagster-dbt already honours a source's own `meta.dagster.asset_key`. Where a
source sets it and `source_keys` maps it too, the two must agree: equal keys
load, and different ones refuse the load, naming both, rather than one
winning silently. A mapped name the project defines no source for, and a
name two of the manifest's sources share, refuse the load too.

An observed source (`trigger: observation`) that is mapped keeps its probe:
the sensor still reads the dbt source's table and writes each observation on
the mapped key, but the component defines no observable asset for it, since
the ingestion asset already is that key and Dagster refuses two definitions
of one. Dagster reads a materializable key's updates from its
materializations, so on a mapped key the consumers' conditions start on the
ingestion asset's own runs; the probe's observations are recorded on the key
(its data version and the probe's reading) and do not start a run by themselves. An
unobserved mapped source is ignored by its consumers' conditions, as any
unobserved source is, so a model on cron is not held waiting for an ingestion
asset this location's schedule does not manage. A model that should wait for
the ingestion to land reads the source as observed, whose key its condition
does not ignore. `trigger: downstream` is not that: it follows demand from
the models below, and a model with none below it never starts on it.

## Scheduled checks

Dex tags what it generates by cadence: `dex_every_run` and `dex_scheduled` on
a generated test (`skills/transform/references/declarations.md`), and the
`dex_monitor` tag with a `meta.dex.monitor` marker on a monitor. The Dex
component reads them off the manifest its own load parsed
(`exmergo_dex_core.check_cadence`) and splits the checks between each
materialization and a scheduled job (#1725).

**Where a test runs.** A dbt test that is an asset check runs inside each
materializing `dbt build` of its asset, as dbt runs it today, unless it is
*held out*: it is a monitor, or its own tags hold `dex_scheduled` and not
`dex_every_run`. A run that materializes any asset, a `transform build` dev
build through Dagster included, runs dbt with the held-out tests excluded,
beside what the run selected; a held-out check such a run selected anyway (a
launch from the UI selects every check of an asset) records no evaluation in
it, so its failure never fails the run.

**How they are excluded** (#1886). The exclude is `--exclude
"tag:dex_scheduled tag:dex_monitor"`, one dbt criterion per item. In a
subsetted run whose selection holds more than 200 resources, dagster-dbt does
not pass a runtime `--exclude` to dbt: it folds it into a generated YAML
selector, one entry per whitespace-separated item, where dbt reads each entry
as a single criterion and a comma as part of its value. A tag item reads the
same either way. Measured on dbt-core 1.12.5 and dagster-dbt 0.29.32.

`tag:` reaches every node a tag is on, and dbt's eager indirect selection
takes each excluded node's tests with it. So where a model, seed or snapshot
the component materializes carries `dex_scheduled` or `dex_monitor` in its
node tags, or a source, model, seed or snapshot read by a test the run would
run does, the component keeps one selector per held-out test instead, as
before #1886: `fqn:<its fqn>,resource_type:test` with the last character of
its name written as a one-character class
(`fqn:analytics.staging.scheduled_fail[s],resource_type:test`). That form is
correct below 200 resources. Above them the comma makes each item match
nothing, so the held-out tests run in the materialization, as they did
before. No model stops building, and the plan names the node
(`tagged_node`, or `tagged_parent` for a node the component does not
materialize). A node's own tags never reach its tests in dbt 1.12, so the tag
does nothing for the checks, and the fix is to remove it. Under that form a
held-out test sharing its fully qualified name with a test that is not held
out (dbt allows two tests of one name) cannot be reached alone by any
selector: it runs in the materialization, and the load logs it. Under the tag
form the tag tells the two apart (#1882).

The graph file records the form under `scheduled_checks.exclude` (`form`:
`tag` or `per_test`, and its `items`). So:

- dbt's `tag:` reads a test's node `tags` (a unit test's `config.tags`), the
  same way Dex reads a cadence tag: exact and case-sensitive. dbt 1.12 gives a
  test its own tags, its column's (column tags reach the node's `tags` alone),
  and `dbt_project.yml`'s `data_tests: +tags` (both lists). It never gives a
  test its model's or a folder's `models: +tags`;
- a tag written as a template is read as written: dbt 1.12 renders no
  template in a test's tags, on any target, so the component and the plan both
  read it as no cadence tag, and the test runs in the materialization;
- a disabled test runs nowhere, as before;
- every other test, the ones Dex did not generate included, runs in each
  materialization, as before.

**Where dbt's reading and Dex's rule disagree.** The component records each
such test in the graph file under `scheduled_checks.cases`, and the load logs
each one, naming its unique id and what it does under the exclude the
component settled on. The plan's load check reads them (see "The plan's load
check" above): a case the project did not have before the plan refuses it,
naming the unique id; a case already standing is a note on every plan. The
cases before the plan are read as the component records them on a second
load, with dbt resolving the tags on the component's target, so a
description that names a tag makes none, and a tag moved from one test to
another, or from one folder to another under `data_tests`, makes a case
wherever the test it lands on becomes one. Only this component's tests count: a test it never runs
(a unit test on a model it does not build, a singular test beside no model it
builds) is no case here. The cases, each with how it moves once held-out tests
are excluded by tag:

- `both_cadences`: a test carrying both `dex_scheduled` and `dex_every_run`.
  The tag excludes it from each materialization, where it ran before, and no
  job holds it, so it runs nowhere. Drop one of the two tags;
- `not_a_check`: a test that is never an asset check, judged by the test
  itself: a unit test, a singular test reading more than one model, seed or
  snapshot with no `meta.dagster.ref`, or a test that reads only sources where the component does not make source tests checks. With a held-out tag, it is excluded from the `dbt
  build` that ran it before, and no job of checks can reach it. Drop the tag.
  A held-out test on a model this component does not select is none of
  these: it is another component's check, or on a model nothing materializes.
  The tag exclude applies only where one of this component's checks carries
  the tag, so with asset checks off a tagged test stays where dbt runs it;
- `marker_without_tag`: a monitor carrying the `meta.dex.monitor` marker
  without the `dex_monitor` tag. No single dbt criterion reaches the marker,
  a mapping, so it runs in the materialization, from which it was excluded
  before. Add the tag. Monitors Dex writes carry both;
- `tag_in_config_only`: a held-out tag in a test's `config.tags` and not in
  its node `tags`, which dbt's `tag:` reads. It runs in the materialization.
  dbt 1.12 writes every tag it gives a data test to its node `tags`;
- `tagged_node` and `tagged_parent`: the nodes above. Only a `tagged_node`
  refuses a plan;
- `case_variant`: a tag matching a held-out tag only by case
  (`DEX_SCHEDULED`). dbt's `tag:` compares with `fnmatch`, which folds case
  on Windows only, so there such a test is excluded although Dex does not hold
  it out, and such a node keeps the per-test form. The plan notes it on
  Windows and never refuses it.

On an ejected location, which writes no graph file, the plan's check reads
`not_checked` (`reason_code: ejected`), and the load logs each case.

**Whether a check blocks.** A held-out check never blocks, whatever its
severity: a monitor's, and a `dex_scheduled` test's. A monitor watches for
drift, and a child held back by every anomaly would never run. A
`dex_scheduled` test cannot block by its severity either: Dagster's
`all_deps_blocking_checks_passed()` counts a check as passed only when its
latest result targets the parent's latest materialization, and a check that
runs only in the job no longer does once the parent rebuilds, so a blocking
one would stop the child after every parent run, a passed check included.
A held-out check's failure is still a failed check in the job's run, for
`maintain` to read. Every check the materialization runs blocks
exactly when its severity reads as `error` (`dbt_tests.test_severity`: `warn`
in any case is warn, anything else, absent or unknown, is dbt's default
`error`). The generated YAML is unchanged, so a plain `dbt build` behaves as
it does today.

**The job.** Each `jobs:` entry is a Dagster job of checks only and a schedule
running it on the entry's `cron` in its `tz`, running by default as the
diagnosis sensor does. Dagster's names carry the dbt project and a digest of
the entry's name and the project together, so two components in one code
location never build two jobs of one name: the job is
`<name>_<dbt project>_<digest>` and its schedule
`<name>_<dbt project>_<digest>_schedule`, where each run of characters
Dagster refuses in the project's name is written `_` and the digest is the
first eight hexadecimal digits of the SHA-256 of `["<name>","<dbt project>"]`
(compact JSON, both names as written). The derived entry on a project named
`analytics` is `dex_scheduled_checks_analytics_e2eef67b` and
`dex_scheduled_checks_analytics_e2eef67b_schedule`. Without the digest,
`audit_daily` of the project `sales` and `audit` of `daily_sales` would both
be `audit_daily_sales`. The entry's `name` in `dex_schedule.yml` stays as written. Its checks are the held-out ones its
`select` reaches, read with dbt's own selection over the manifest. dbt's `tag:`
adds every test of a model it selects (and, read with `fnmatch`, folds case on
Windows and treats `*` and `?` as wildcards), and a graph
operator reaches models: whatever else the `select` reaches (a model, a seed, a
snapshot, a test the materialization runs, a test that is not a check) is left
out and counted. dagster-dbt runs the job as `dbt build`, selecting each test by
its bare fully qualified name, which dbt also matches as the beginning of a
longer one: a test `review` in `models/staging/` reaches a model in
`models/staging/review/`. So a run that selects checks and no asset (a job, or a
check launched by hand) passes `--resource-type test`, over 200 resources too,
and materializes nothing (#1887). The other tests such a name reaches still run
(see "What else a job runs" below). The flag is added where the component's
`cli_args` begin with `build`, the default (`dbt run` refuses it), and pass no
`--resource-type` of their own: theirs stands, never widened to tests, so one
naming `model` alone runs no test and still lets a model through. A job that
reaches no held-out check is not built, nor its schedule, and the load logs it.
A cron naming no day that
exists (`0 3 31 2 *`, `0 3 31 4,6 *`) is refused by the reader, naming the job:
one whose month is February alone and whose day is the 30th or the 31st alone
(`0 3 31 2 MON`) because Dagster refuses that schedule when the code location
loads, whatever the day of the week says, and one naming no day that exists
with a bare `*` day of the week because it never fires, which Dagster itself
accepts; one naming a
day that exists with no tick in the coming year (`0 3 29 2 *`) is built and
logged as never firing, which the load reads by whether the coming year
holds a first tick, never by counting the year's ticks. A name Dagster
refuses refuses the load, naming the job. The graph file records the split under `scheduled_checks`: each
held-out check and the jobs it is in, `unscheduled` (held out and reached by no
job: a monitor carrying the marker alone, or anything a hand-edited `select`
dropped), `not_checks`, per job its tests, what it left out, whether it
was built, and, built, its Dagster names (`dagster_job`, `schedule`), the
`exclude` form, and the `cases` (`unique_id`, `kind`, the `files` defining the
node, `refusable`, `node`, `in_project`, and for `not_a_check` its
`test_kind`).

**What else a job runs.** dagster-dbt runs a job of checks alone as one
`dbt build` per op, selecting each check's test by its fully qualified name
(or, under the translator's `enable_dbt_selection_by_name`, the check's name),
beside the op's own `--exclude`. dbt reads that name as a prefix, and with its
default eager selection adds every test of a model the name reaches, so the
job also runs another test of the check's name (a twin on another model), a
test in a folder of that name, and the tests of a model of that name,
`relationships` tests included. The component reads those once per job and op
with dbt's own `select_unique_ids`, keeps data tests (a unit test is not one),
leaves out each op's own checks, and records them per job under `reached`:
each test's `unique_id`, `name`, the `model` it is attached to (`<name>.v<N>`
for a version), the relations it `reads` (a project node by its label, any
other node or a source as a `ref()` or `source()`), `monitor`, and the `ops`
whose build runs it. A job whose checks sit on two ops (the unpartitioned dbt
assets and a partitions group) runs two builds, so a test both ops' names
reach runs twice, and one op's check that the other op's names reach runs in
both builds: that check is recorded under the other op, with `own: true`
(#1976). The load logs one line per reached test, naming the job and the ops
whose builds run it, and an own check as run a second time; an ejected
location logs them too. They are read as dbt's default
eager selection reads them: a deployment that sets `DBT_INDIRECT_SELECTION`
to another mode runs fewer (under `cautious`, a `relationships` test whose
other parent the job does not reach drops out). The record is per job; it does
not say which check's name reaches a test.

**The derived job.** Where `transform plan` derives the schedule, it derives one
`jobs:` entry:

```yaml
jobs:
  - name: dex_scheduled_checks
    cron: "0 3 * * *"                       # orchestration.scheduled_checks_cron
    tz: UTC                                 # orchestration.default_schedule.tz
    select: "tag:dex_scheduled tag:dex_monitor"
```

It is spliced by the entries' rule: the job reading as Dex last wrote it is
Dex's and is brought up to the settings; one reading otherwise stands, byte for
byte, and is listed under `data.orchestration.divergences` with `kind: job` and
what the settings give; one Dex wrote that is gone from the file stays gone;
any other job stands. No `jobs` key, `jobs: []` and `jobs: null` each gain the
block, and every other byte of the file is kept; a non-empty flow list, a flow
mapping that would change, an anchor or alias in the block, or a file written
as one flow mapping (`{version: 1, entries: [], jobs: []}`, which a block
would break) is reported and not written. A changed `scheduled_checks_cron` or zone reaches the file at the
next plan that derives the schedule, which is the next plan editing the dbt
project. A plan whose payload writes the schedule file itself lists Dex's job
as `left_behind` where it reads as the last plan wrote it and the settings
give another, with a warning; where the settings give no job (a
`scheduled_checks_cron` naming no day that exists), it lists Dex's job as
`not_compared`, read as written with no `settings`, and says the setting's
error under `data.orchestration.notes`; a plan touching neither the dbt
project nor the schedule file reads neither.

`data.orchestration.jobs` lists each job with its `status` (`added`, `changed`,
`unchanged`, `hand_edit_stands`, `hand_removal_stands`, `hand_added`,
`left_behind`, `not_compared`), its next three ticks in its zone (in order,
and each instant once: a repeated hour's two passes are read in time order,
and two times the clocks skip, placed at the same instant after the gap, are
one tick, as Dagster fires them), the most runs one day of the coming year
holds (`runs_per_day`), the coming year's average
(`runs_per_day_average`) and `never_fires`, with a warning for a cron that
never ticks in it. Each job the graph file records as reaching other tests
(above) lists them under `reached` (`unique_id`, `name`, `model`, and
`own: true` for one of its own checks another op's build runs again), with a
warning; a job reaching nothing beyond its checks carries no `reached`. A `scheduled_checks_cron` naming no day that exists refuses
a plan that derives the job from it, naming the setting; a plan whose payload
writes the schedule file itself applies that file, not the setting, and is
made, with the error as a note. A job is compared by its values, so one quoted
or ordered otherwise is unchanged. The derived job also carries `tests`, the
held-out tests the YAML as the plan leaves it lists for it (a column's tags
and the project's `data_tests: +tags` included; a versioned model's tests
counted as dbt attaches them, once for each version that has the test: a
version's own tests, else the model's shared ones, and the tests of the
columns it admits), `unscheduled` for a monitor
its `select` does not reach, and its price; with its `select` edited by hand
it is not priced (`not_priced`, `select_edited`), since the plan does not
evaluate a dbt selection. What a plan records as Dex's job is the job the file
holds as derived, else the one the last plan recorded, so a job the plan could
not write is never read later as removed by hand.

**The price.** Dagster runs the job on its cron, so the plan prices it per day
before it is approved: each test's per-run estimate from `test_cost`
(`data.generated_tests.cost`'s model: one statement over the production
relations of the model and every `ref()` or `source()` the test's arguments
name, a version's test over that version's relation, named in `by_test` by
its label `<name>.v<N>`), summed, under `price.per_run`; times `runs_per_day`
(the busiest day)
under `price.per_day.estimate`, and times `runs_per_day_average` under
`price.per_day.average`, a weekly job's average being a seventh of its busiest
day. The other tests the job reaches are priced in the same call, each over
every relation the manifest says it reads, listed in `by_test` with
`reached: true`, its `unique_id` and `runs`, and counted in `price.tests` and
`price.reached`. dagster-dbt runs one `dbt build` per op, so `runs` is the
number of the job's builds that run the test, and `price.per_run` counts its
estimate that many times; one of the job's own checks another op's build runs
again is listed a second time, `own: true`, its `runs` the builds beyond its
own op's (#1976), so `price.tests`, `price.reached` and `per_run.unknown`
count that entry too. The job is priced after the load check, which is what
reads them. Where they were not read (`--no-parse`, an ejected location, no Dex
component, a graph file not written, unreadable, built from another schedule
file or text, or recording no reach), the price counts the job's own tests
alone and is not complete, with `price.reach` (`status: not_read`,
`reason_code` as `job_reach` gives it) and a warning. So it is too where the
graph file was read and holds no reach for the derived job
(`job_not_recorded`, no job of its name; `selection_unread`, dbt could not
read the selection its checks run by when the location loaded), and for a
plan that stores nothing because every edit matches the tree, which loads no
code location (`not_loaded`). A hand-added job's
reached tests are named and not priced. Each is `complete` only where every
test in the job is priced and what else it reaches was read, with
`by_test` saying why one is not; a test reading another relation its arguments
do not name as a `ref()` or `source()` is unknown (`reads_unread`), and so is
one over a model whose alias, schema or database the plan changes
(`placement_changed`: the model's `config`, a version's own
`versions[].config` or `defined_in`, or the `config()` of the file that
builds it), since the
manifest names where it built before the plan. A monitor on a connector that bills is
unknown (`monitor_unpriced`): an Elementary monitor reads its own run history
beside the model, which no size-based estimate covers. A singular test is
unknown (`singular_test`). A job whose YAML lists no test, and which the
component records reaching none, is priced at zero. Where the YAML lists none
but the job reaches other tests (a cadence tag set where the YAML does not
show it, such as a generic test's own `config`), those are priced alone, and
where what it reaches was not read, the price is not complete. `transform
plan` refuses in values-free mode before it opens anything, so no job is
priced there.

**An ejected location** holds the same split: the copied module imports the
same rule, leaves the held-out tests out of each materialization, and builds
each `jobs:` entry's job and schedule.

## Building through Dagster on the dev target

`transform build --target dev --for-plan <id>` (or `--for-plan-file`) on a plan
that touched orchestration materializes the plan's selection through Dagster,
in the component's `dev_build` mode, so an orchestration change is shown to
work before anyone merges it (#1726). Every other build runs as it always has.

**Which plans.** `orchestration.vendor` is set and the plan holds an
`orchestration_yml` edit: it writes the schedule or a component's `defs.yaml`.
With orchestration on, a plan that edits the dbt project derives the schedule
and holds that edit wherever the derived file differs from the one on disk. A
plan with orchestration off, or one whose edits leave every file under
`orchestration.path` as it is, builds as a plain build.

**What is refused, before anything is built and before Dagster is imported:**
a target `assert_dev_target` refuses (first, as on every build); `--cold-deps`
(the component builds the dbt project its `defs.yaml` names, never a
reinstalled copy); a missing `[dagster]` extra, named; an orchestration project
that is not a `dg` project, is ejected (`dex_ejected.yml`: the Python module
has no `dev_build` mode), holds a plain `dagster_dbt.DbtProjectComponent`
(which runs dbt on its own target) or holds no Dex component. The cost
preflight then prices the run exactly as it prices a dbt build, with the same
handshake: an estimate over the ceiling is refused before Dagster is imported.
The price covers the nodes the run materializes and nothing else: the build's
own dbt steps (the pricing compile, a stale seed's reload, the compile
`guards.approved_functions` asks for, and the build) run on an exact selector
of the narrowed selection (each node pinned by its package, fully qualified
name and file), never on `--select` as given, so an expensive node `--select`
names outside the plan neither raises the estimate nor gets set up. Where the
narrowed selection is empty (no `--select`, and no plan model in the dev
target's manifest), those steps select nothing, so no model is priced; a
connector's fixed overhead (a stopped warehouse's resume, a per-query minimum)
can still be quoted.

**The selection.** The models the plan edits (each model file it writes, by
its label, `dim_customers.v2` for a version), with each model whose
`dex_schedule.yml` entry the plan adds or changes. An entry is compared, by
what it applies (trigger, cron, zone, freshness, probe), with the schedule as
it stood before the plan: what `transform apply` recorded, else the file on
disk (an unapplied plan) or git's `HEAD` blob, where either hashes to the
plan's preimage; where none reads, every model entry the plan's schedule holds
counts, and a note says so. What `transform apply` recorded is read only where
it hashes to the plan's preimage: a hand edit made before a confirmed apply,
which may already have made one of the plan's changes, is not read as the
schedule before the plan, and a note says so. That set is narrowed to what
`dbt ls` lists on the dev target for `--select` (the project's own default
selection without it), read before the build runs any dbt step (deps, a stale
seed's reload, the compile `guards.approved_functions` asks for). A `--select`
that leaves nothing of it is refused there, with nothing built, never built as
everything, and so is one where none of the plan's models is in the dev
target's manifest (an unapplied plan). Where that early `dbt ls` cannot run or
fails and `--select` was given, the build is refused there too, before deps,
a seed's reload or the compile run: packages declared and not installed are
named with `transform deps`, and anything else with dbt's first error. A model
of the plan outside `--select`, or a node `--select` names outside the plan,
is left out and said. With no `--select`, a plan whose model the dev target's
manifest lacks selects nothing of it, and says so, and a failed early listing
leaves the selection to the build's own; the build reads the working tree, as
every build does. Right before the Dagster load the build lists again, with
`--select` as given: a selection that changed since the first listing (a tag
or a path edited in between, or a selected model moved to another file) is
refused, with nothing materialized, since the
price and the setup were for the earlier one.

**The load.** Dex parses the project on the dev target into the build's
artifact directory (the `dbt ls` above), then constructs the code location in
its own process inside `dev_build`, with `ComponentTree.for_project` and
`build_defs`. For that load only, the component sets the dev target, reads the
manifest in that directory, writes its run's artifacts there, runs the `dbt`
and the `profiles.yml` folder a plain build runs, installs no package
(`transform build` installs, or refuses to with `--no-install-deps`, before
the load), and refuses a `project` naming another dbt project. It reads no
defs state, refreshes none, and writes no graph file. A load that fails is
refused with the component's own words where Dex's own code refused; a
duplicate asset key Dagster itself refused (its `DagsterInvalidDefinitionError`,
raised in Dagster's own package) names the key and each file defining it;
anything a project file raises (one of Dex's own error types, or Dagster's,
included, and words that read like a duplicate-key refusal too, also where
Dagster quotes them in a refusal of its own) names its type, the file and the
line, its message withheld as the plan's load check withholds it. Never a
traceback. What the code location writes to stdout while it loads
(a `print` at the top of a defs module, the output of a process it starts or of
native code, or the warning dbt logs when the held-out tests' tag selects
nothing, through the logger dbt bound to stdout) goes to stderr, so the CLI's
stdout stays its one JSON envelope. The load is the first thing the run does, after the cost
preflight, which refuses before Dagster is imported; a load refusal therefore
comes after Dex's own dbt steps (deps, a stale seed's reload).

**The run.** The selected assets run with the implicit global asset job on
`DagsterInstance.ephemeral()`, with exactly the checks of their own dbt tests:
a team's own asset check on a dbt key does not run in Dex's build, and the
deployment's `include_metadata` (row counts, column metadata), each a warehouse
statement the preflight did not price, is not run either. `DAGSTER_HOME` is not
read or written. dbt runs
`build` with the build's own flags (`--full-refresh`; the component's
`cli_args` are the deployment's) and the held-out tests excluded, as in every
materialization (see "Scheduled checks" above): a failing `dex_scheduled`
test or monitor runs only in its job, so it never fails the build, under the
environment Dex's own dbt child gets: `_CHILD_ENV_WITHHELD` left out
(forge and agent tokens), usage tracking off, the per-statement
caps a billed connector sets. Dagster's console logger is held silent and
dagster-dbt's echo of dbt's output is kept off the
command's stdout. A dbt still running at the build's 600-second cap, or one
running when the build is interrupted, is stopped, and no dbt process outlives
the build. An interrupted build stops there: it runs no `--verify` sweep and no
priced phase after the run.

**Flags.** `--select` narrows the selection, as above. `--full-refresh` is
passed to the run's dbt (`run_results.json` records it). `--no-install-deps`
is applied where Dex installs: a declared package not installed is refused
before the load, and the component installs nothing either way. `--verify`
sweeps what the run built, as on a plain build. `--cold-deps` is refused.

**What the build reads back.** The run's dbt writes `run_results.json` and its
manifest into the build's artifact directory, and its structured events are the
command's output, so the summary, `data.evidence`, `data.verification` and
`data.completion` read that run as they read a plain build. Beside them,
`data.completion.orchestration` holds the mode (`dev_build`, read from the
`dex/load_mode` metadata each materialization carries, or, where nothing was
materialized, from the run's own tag as the instance stored it; `unproven` where
neither says, `mixed` where a materialization carries another), the run's state
(`succeeded`, `failed`, `interrupted`, `timed_out`, `not_run`), the counts, and a
record per selected model: `built` (Dagster materialized it and dbt says
`success`), `skipped`, `failed`, `not_run`, `not_an_asset` (an ephemeral model)
or `disagrees`, with the checks that passed and each blocking check that failed,
by its dbt test's name. A model Dagster and dbt disagree about, or a
materialization the selection did not ask for, is `disagrees`, `agrees` is
false, and the outcome is `built_unverified` (`orchestration_disagrees`). A
selected model the run did not build (`failed`, `skipped`, `not_run`) leaves the
change unfinished too (`orchestration_not_built`), however dbt exited, since a
schedule-only plan's deliverables are undetermined. A change to the schedule's
`jobs:` selects nothing: the component applies no job in this release. The
records keep the 4096-byte budget: unfinished models first, the rest cut and
counted under `data.completion.elided`, the counts whole.

**Partitioned models in `dev_build`.** Dagster runs one selection in one run
only where every asset in it shares one partitions definition, so `dev_build`
builds a model whose entry carries `partitions` unpartitioned, as plain `dbt
build` builds it, with no window passed. The models it built so are listed
under `data.completion.orchestration.partitions_not_exercised`: the build shows
the model builds, not that a windowed run of it does. The plan's load check
(`dg check defs`, in deployment mode) still loads the partitioned assets.

**What it writes into the repository.** Only what a plain build writes: the
build's artifact directory under `target/dex/`. `dex_schedule.graph.json`, the
component's `.local_defs_state`, the rest of `target/` and `DAGSTER_HOME` are
left as the build found them. A profile whose dev output is the deployment's
warehouse file builds into it, as `dev_target_check` lets a plain build.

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
| `next_steps` | each repair step's `code` (`keep_one_row_per_key`, `profile_retyped_relation`, `verify_changed_models`, `repair_seed`, `pin_packages`, `order_parent_before_child`, `reread_after_late_rows`, and the schedule repairs `schedule_parent_downstream`, `observe_late_source` and `schedule_after_arrival`, #1735) and the `relation`, `model`, `parent`, `models` and `packages` it names; a step's `edits` payload is never projected |
| `after_run`, `through_run` | the last run that observed the test passing (`unknown` where none precedes the failure) and the first that observed it failing |
| `unobserved_runs`, `missed_runs` | the runs in the range that recorded nothing, counted |
| `elided` | relations, columns and step identifiers left out because they are not identifiers (a quoted name with a space) |
| `spend` | `paradigm`, `offered`, `lock_scope` |

A candidate whose kind, check, finding or reason the projection cannot place
keeps its place with `reason: unmapped`, never with the text it could not
place. A new field or code is a new version.

## The source observation sensor

A chain whose data arrives runs because it arrived, not because the clock said
so. For each source whose `dex_schedule.yml` entry is `trigger: observation`,
the component defines an observable source asset under the source's own key, so
Dagster reads that key's updates by data version, and registers one sensor,
`dex_observe_<dbt project>` (named as the diagnosis sensor is), running by
default and ticking no more often than
`orchestration.observation.minimum_interval`. A source without
`loaded_at_field` gets no `observation` entry (the derivation leaves it out), so
it is not observed and its consumers keep the cron the derivation named.
`orchestration.observation.enabled: false` turns every observation off: no
sensor and no observable asset, and every consumer ignores its sources, as it
does an unobserved one. The graph file marks each source `observed: true` or
`false`. A source `orchestration.source_keys` maps is observed on the mapped
key and gets no observable asset of its own (see "Source asset keys").

**What a tick reads.** Each observed source's probe at its rung, with
`DexEngine.observe_codes` on the component's values-free engine:

| Rung | Read |
|---|---|
| `metadata` | the relation's last-modified time from the catalog (BigQuery's `tables.get`), no statement, no ledger row. A connector that keeps none and bills nothing (DuckDB) reads the `scan` statement instead, recorded as `rung: scan, requested_rung: metadata`; one that bills records `unchecked`, `metadata_unavailable`, and spends nothing. |
| `pruned` | the window statement ("The probe price", above), filtered on the raw column from the older bound |
| `scan` | the window statement over every row |

Every statement goes through the query firewall, the values-free shape and the
cost gate, the path `explore query` takes, so it is priced and booked in the
ledger. Only counts come back. Each source's read is its own command against
the gate, admitted under the committed ceiling alone, so one source's read
never spends another's room and each books its own row. The firewall judges a
statement against the source's profile, so a tick that finds none in the
`.dex/` cache profiles the source first, priced with the statement under the
same ceiling; on BigQuery that is a handful of statements once per source.

**New data.** The sensor keeps, per source, the bound and fingerprint of the
window its last read started (a window holds the rows whose capture time is at
or after a UTC midnight a day before the tick; its fingerprint is a digest of
the rung, the bound, the row count and the seconds sum). The next tick reads
that same window again beside the one it starts. A fingerprint that changed is
`new_data`: the source's data version changes, chained from the last one, and a
consumer's condition reads the source as changed since its last build ("What a
model reads at its tick", above). The same fingerprint is `no_new_data`,
and nothing runs. A day of overlap means a load committed late, with a capture
time a little before the last tick, is still seen; a row whose capture time is
older than the window is not, which a capture time stamped at load never is. A
`metadata` read compares the modified time itself. A first tick, a reset cursor
or a rung the schedule changed is a `baseline`: it starts the comparison and
changes no version, so a restart never starts a run.

**Unchecked is never no new data.** A tick that could not read is `unchecked`
with a `reason`, writes the data version as it stood, and leaves the cursor
where it was, so the next tick that reads compares against the last window that
was read and sees what landed meanwhile:

| `reason` | Why |
|---|---|
| `no_committed_budget` | a billed connector with no committed `budget.ceiling`: nothing opens, nothing is spent, and the ledger is unchanged |
| `over_ceiling`, `spend_lock_timeout`, `ledger_unreachable`, `session_ceiling_undecided` | the cost gate refused the statement before it ran |
| `refused`, `values_free_refused` | the query firewall refused it |
| `metadata_unavailable` | a `metadata` rung on a billed connector that keeps no free last-modified time, or a relation with none for its data (a BigQuery logical view, whose `modified` is its own definition, or an external table) |
| `metadata_read_billed` | Redshift Serverless, or a Redshift deployment the settings cannot tell: opening the connection and listing the sources wakes a billed workgroup before any statement is admitted, so nothing opens |
| `source_not_listed`, `column_missing`, `not_temporal` | the connection does not list the source (outside the source allowlist, or not loaded), the probe's column is gone, or it is no date or timestamp |
| `unreachable`, `warehouse_error`, `unreadable` | the connection did not open, the warehouse failed the statement, or its answer could not be read |

**Spend.** The rule the diagnosis sensor follows: the read runs confirmed,
since nobody is present to confirm, and on a billed connector only under the
committed per-command `budget.ceiling`. The store's `lock_scope` is recorded on
every entry and never blocks. On a connector that bills nothing every rung runs.

**Every tick writes one observation per source**, an asset observation carrying
one `dex_observation` entry and the data version as it stands. Dagster reads a
version that went missing as a change, so a tick that changed nothing carries
the last version; a source never read carries none. On a Dagster instance whose
event log is empty, Dagster's automation has no cursor to compare from and
reads the first event as an update, whatever it carries: one evaluation on a
brand-new instance, never after.

**What it never does:** read or write a table value, start a run, or read an
event's message. The cursor holds bounds, row counts and digests.

### `dex_observation`, version 1

`dex.dagster.observation` version 1, published as
`exmergo_dex_core/schemas/dagster-observation.v1.json` and loaded with
`exmergo_dex_core.orchestration_observe.schema()`. Codes, counts and the
source's `unique_id`; no free text.

| Field | Holds |
|---|---|
| `schema`, `version` | `dex.dagster.observation`, `1` |
| `source` | the dbt source's `unique_id` |
| `status` | `new_data`, `no_new_data`, `baseline` or `unchecked` |
| `rung`, `requested_rung` | the rung read and the rung the schedule entry names; they differ only where a connector with no free last-modified time read `scan` for `metadata` |
| `reason` | an `unchecked` tick's code |
| `arrived_rows` | the rows that landed in the compared window since the last tick, on a capture-time rung; null on a metadata read or where rows were also removed |
| `paradigm`, `lock_scope` | the connector's cost paradigm, and how far the store's spend lock reaches |

## Dex verify checks on each asset

The component gives each dbt model's asset one Dagster check per claim
`maintain verify` can judge on it, read from the manifest when the code
location loads. A claim is a declared fact (`config.meta.dex` on the model or a
column) or a contract the project states without one. Every check is
non-blocking: a finding never fails a run and never stops a child.

| Kind | When | One per |
|---|---|---|
| `relation` | each materialization | model that builds a relation (not ephemeral) |
| `columns` | each materialization | model whose `schema.yml` documents columns |
| `row_population` | each materialization | model with a parent relation, not incremental |
| `joins` | the scheduled job | model reading at least two relations |
| `grain` | the scheduled job | declared `grain` |
| `unit` | the scheduled job | column declared `unit: fraction` or `percent` |
| `date_format` | the scheduled job | text column declaring a `date_format` |
| `additivity` | the scheduled job | column declared `additivity: additive` |
| `population_filter` | the scheduled job | `includes` or `excludes` list of a `population.filters` entry |
| `population_parent` | the scheduled job | declared `population.parent` |
| `history` | the scheduled job | declared `history` |
| `freshness` | the scheduled job | column declaring `freshness.max_lag` |
| `deadline` | the scheduled job | column declaring `freshness.deadline` |
| `not_future` | the scheduled job | column declaring `not_future` |

A package's models and an ephemeral model carry none. A grain the project
states only through a `unique` test, a semantic primary entity or a naming
guess is not a claim here: the dbt test is already a check, and a guess is not
a claim.

**Free after each materialization.** The first three kinds read metadata
only: the relation in the catalog, its columns against `schema.yml`, and its
row count against its driving parent's. They sit in one definition,
`dex_verify_<dbt project>`, with no automation condition, so Dagster runs them
in every run that materializes their assets, after the dbt step. On a connector
that bills, a row count the catalog does not keep (a view's) is declined rather
than paid for, and the check is `unchecked: no_catalog_count`. They run with or
without a committed ceiling, since they spend nothing, except on Redshift
Serverless, where opening a connection wakes a billed workgroup:
`unchecked: metadata_read_billed`.

**Paid on a schedule.** The other kinds run statements, so they sit in a second
definition, `dex_verify_scheduled_<dbt project>`, which joins the
`dex_scheduled_checks` job of `dex_schedule.yml` ("Scheduled checks", above) and
runs on `orchestration.scheduled_checks_cron`. A run that materializes an asset
selects these checks too (a check rides along with its asset) and gets no
result from them, as a held-out dbt test gets none, so a busy deployment never
has every materializing worker spending at once. A connector that bills
nothing runs them every time. One that bills runs them only under the committed
`budget.ceiling`, the per-command ceiling the warehouse enforces in every
worker; with none, every claim is `unchecked: no_committed_budget` and nothing
opens. A gate refusal is a code on each claim of the run: `ledger_unreachable`
where the store's ledger cannot be read, `over_ceiling` where the statements do
not fit, and `session_ceiling_undecided` where the project has never answered
the one-time cumulative-ceiling question (`budget.session_ceiling`, or its
recorded decline). Nobody in a run may answer it, so on a billed connector the
paid checks need that answer committed, or a host pin
(`DEX_SESSION_CEILING_CAP`), as well as `budget.ceiling`. Each result records the store's `lock_scope`, how far the cumulative
ceiling bound it; it is never a reason to block. With no
`dex_scheduled_checks` job in the file, the paid checks run nowhere: the load
says so, and the graph file lists them under `dex_checks.unscheduled`.

**A failed dbt step skips them.** dagster-dbt fails the dbt step when a test
fails at `error` severity, and Dagster then runs no step that depends on it: in
that run the free checks of every model the step built get no result, not
only the failing model's. No result is not a pass (Dagster reads the check as
not run for the new materialization), and the next run whose dbt step succeeds
checks them again.

**What a check reads.** The dbt artifacts of the run that built the model: in a
materializing run, the directory its own dbt invocation wrote; in the scheduled
job, which runs no dbt, the newest the component's project holds, else the
manifest the component loaded. That last has no compiled SQL, so a `joins` or
`row_population` claim it cannot read is `unchecked: not_compiled`, never
passed.

**Identity.** Each check is keyed by its claim: a hash of the model's label,
the claim's kind, its columns and its content as declared, with the check that
asserts it (`dex_verify`). It is named `dex_<kind>[_<column>]_<claim>` (the
claim's first eight hexadecimal digits) and carries the claim under the spec's
`dex/claim` metadata. Moving a model's file, or prefixing its asset keys, keeps
the claim; changing the declared fact starts a new check. A check's claim never
equals the claim of a dbt test Dex rendered for the same fact, which names its
own check. The graph file lists each check under `dex_checks.checks` with its
asset, model, kind, column, claim, cadence and the jobs that run it.

**Results.** Each result carries one metadata entry, `dex_verify`, and no
description. A claim is `passed` only where verify measured it and found
nothing, or found only
[acknowledged findings](command-contract.md#acknowledged-findings), which it says
with the reason `acknowledged` and their codes and counts attached; `failed` where a finding is about it; `not_applicable` where verify's
own record says there was nothing to judge (an empty input, a deadline not yet
due, a model whose SQL writes no equality join); otherwise `unchecked` with its
reason. Dagster records `passed` and `not_applicable` as a pass, everything
else as a failure. A `high` finding is an `ERROR`, `medium` and `low` a `WARN`,
so a missed deadline on a business-time column (`medium`) warns and the same
miss on a capture-time column (`high`) errors. The full report stays with
`dex maintain verify`, which rebuilds it on demand.

Dex's own build through Dagster ("Building through Dagster on the dev target")
defines none of these checks: `transform build --verify` verifies that build.

### `dex_verify`, version 2

`dex.dagster.verify` version 2, published as
`exmergo_dex_core/schemas/dagster-verify.v2.json` and loaded with
`exmergo_dex_core.maintain.verify_codes.schema()`. Codes, counts and manifest
identifiers; no free text. A finding's counts are copied only under the names
the module lists (rows, keys, entities, seconds), so a minimum, a maximum or a
sampled value a finding holds never leaves.

| Field | Holds |
|---|---|
| `schema`, `version` | `dex.dagster.verify`, `2` |
| `relation` | Full live identifier of the judged model, or `null` for unchecked, inapplicable, unresolved or unsafe identifiers. Inspect `reason` for the cause. |
| `model`, `column` | the model's label, and the column of a column-level claim |
| `claim`, `kind`, `cadence` | the claim id, its kind, and `materialization` or `scheduled` |
| `status`, `reason` | `passed`, `failed`, `not_applicable` or `unchecked`, and the code for the last two |
| `findings` | per finding: its `code`, `severity`, the `columns` it names, a `reason` code where it states one (a missed deadline's `not_today`), `counts` and `ratios` |
| `paradigm`, `lock_scope` | the connector's cost paradigm, and how far the store's spend lock reaches |

The closed v1 schema remains available through `schema(1)`. Dispatch on
`version` when reading historical results. Direct hosts can follow the
[production verification guide](host-integration.md#check-production-from-a-host-application).

## Orchestration edits (`orchestration_yml`)

A change reaches the orchestration project the way any change reaches the dbt
project: as a plan edit, here of kind `orchestration_yml`, with the same
diffs, hash pinning, stale-file protection and portability.

- **Where.** A path is written from the repository root, so
  `orchestration/dex_schedule.yml` for the default `path`. The kind writes two
  shapes of file, both YAML: `dex_schedule.yml` at the orchestration project's
  root, and a `defs.yaml` under `src/<name>/defs/`, at any depth there. Any
  other path, any Python file, a path that reaches its file through a
  symbolic link (or a Windows junction), and a folder Windows reads as a
  device or cannot hold (`CON`, `nul`, `com1.d`, a name ending in a dot),
  anywhere in the path, `orchestration.path`'s own folders included, are
  refused on every platform, so a plan names the same file in every checkout.
  So is an existing folder or file named otherwise than its folder lists it
  (#1942): `Y/` where `y/` exists, or an accent composed where the folder
  holds it decomposed, which a disk that ignores case or Unicode
  normalisation (macOS's, Windows' for case) would write into. Spell
  `orchestration.path` as the folder is listed; on a disk that keeps case
  apart, `Y/` beside `y/` is a folder of its own and plans. A folder on the
  way that exists and cannot be listed is refused too. With
  `orchestration.vendor` unset the kind is refused, naming the setting. A
  folder where the file goes, or a file where a folder on the way
  goes, is refused where the plan is made and again where it is applied.
- **What.** Each file is YAML whose documents are mappings. `dex_schedule.yml`
  is a generated declaration nothing renders, so a `{{` anywhere in it refuses
  the plan, naming the line, as the schedule reader refuses to load it, and
  that holds where the file on disk already reads the same. A document whose
  YAML aliases or merge keys expand it past 10000 values, or that nests deeper
  than 100 levels, is refused before PyYAML builds it. A store whose backend
  is not a backend's name, or whose options hold a credential, by the rule the
  Dex component refuses to load it by, is refused on either side of the diff
  (the proposed content, or the file on disk, there when planning and when
  applying), naming the option and never its value; a store that names an
  `*_env` variable is shown as any file is. A backend shaped like
  `module:attribute` is shown: the component resolves it before it repeats
  it, and a plan imports nothing to resolve one.
- **Classify.** `transform classify` reads a component file (a mapping with a
  `type`; `attributes` is optional) by allowlist, not by detection, and reads
  every document of a file that holds several, as Dagster's loader does, each
  as a component of its own; the verdict is the strongest any document
  reaches, and a document it cannot walk (an empty one, a scalar, one past the
  bounds above) leaves the verdict `unknown` unless another document settles
  it. A `type` other than
  `exmergo_dex_core.dagster.DexDbtProjectComponent` or
  `dagster_dbt.DbtProjectComponent` is `executable`, and so is a top-level
  `post_processing` or `template_vars_module`, and any template the Dex
  component's own template rule (above) refuses: anything but
  `{{ context.project_root }}` and, in `target`, `project` or `schedule`,
  `{{ env.NAME }}` where `NAME` matches `^DEX_[A-Z0-9_]+$` or
  `^DBT_[A-Z0-9_]+$` and has no credential-like part. The rule is
  `exmergo_dex_core.orchestration_templates`, the one the Dex component refuses
  to load by, so the two cannot disagree. The rest of the file is read as any
  YAML is: a hook inside it is still executable. An ordinary schedule file
  reads `declarative`; the verdict is read from the content, never the file
  name, so a schedule that also holds another signal (a hook key) reads by it.
- **Apply.** `transform apply` and `apply --plan-file` write orchestration files
  under the orchestration project the applying checkout's configuration names,
  re-checked there, a file under one of that checkout's dbt paths (as the plan
  leaves them) refused, as the planner refuses it. A file edited since planning
  is a conflict, and a conflict on
  either side of a plan that also edits the dbt project writes neither side.
  A plan holding more than one `dbt_project.yml` edit beside orchestration
  files is refused, so the dbt paths they are held to are the ones the plan
  leaves; the compiled manifest is never read for them. The orchestration
  files are written beside their paths (and a deleted one moved aside) before
  the dbt project is written, and moved into place after it, so a folder that
  refuses the write refuses the plan with nothing written on either side.

## Ejecting the component

Some teams need run logic the component cannot express: another dbt command,
partitions other than a model's declared time partitions, a custom op, their
own sensors. `dex transform orchestration eject`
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
policy, every dbt test's check blocking on `error` severity and no held-out
test's,
the scheduled-checks split (the held-out tests left out of each
materialization, and each `jobs:` entry's job and schedule), the owners from
`meta.owner` and the groups from folders, code references to each model's
file in the repository (on unless `translation_settings` sets
`enable_code_references: false`, the one translation setting it carries), each
`partitions` entry's model as its own partitioned assets with a single-run
backfill and the window passed as `min_date` and `max_date` (#1738), with the
first full refresh's `full_refresh` run config and the never-built check before
dbt builds (#1740), the op named after the dbt project, the refusal
of a dev target Dex builds into, read from `.dex/config.yml` where the module
loads as well as the ones the eject read (and of a load naming no target), the
`dex/git-sha` commit stamp, and `ORCHESTRATOR=dagster` and `JOB_RUN_ID` for the
dbt each step starts. The component's `project`, `schedule`, `target`,
`dbt_executable`, `select`, `exclude`, `selector` and `group_by_folder` are
written as the same
Python, and `orchestration.source_keys` is written into the translator as a
literal (`data.eject.carried` lists `source_keys`), so each mapped source keeps
its key and a meta key that disagrees still refuses the load: `{{ context.project_root }}` as the Dagster project's root, a relative
path resolved from the component's folder, and `{{ env.NAME }}` as the variable
read where the module loads (the whole value: `None` when unset, which the
target refusal then names; part of a value: refused at load when unset).

**What it does not carry**, named in the plan's `data.eject.not_carried` and in
the marker:

| Feature | Why |
|---|---|
| `diagnosis_sensor` | `dex_diagnose_<project>` needs the values-free engine the component builds; `dex maintain diagnose` still diagnoses from the CLI |
| `observation_sensor` | `dex_observe_<project>` and its observable source assets need the same engine; a model on cron that reads an observed source still waits for it to be observed changing after the model's last build, so define it as an observable source asset under the same key (Dagster reads no observation on a key nothing defines) and run a sensor or job that observes it, reporting a new data version when rows land; a source nothing observes that way leaves its consumer waiting, so set the source's entry to `trigger: none` instead |
| `verify_checks` | the `dex_verify_<project>` and `dex_verify_scheduled_<project>` asset checks need the same engine; `dex maintain verify` still verifies from the CLI |
| `graph_file` | `dex_schedule.graph.json` is written by the component at load; the module writes none |
| `values_free_engine` | the module makes no Dex call, so it builds no engine and pins neither `DEX_RESULT_MODE` nor `DEX_SESSION_CEILING_CAP` |
| `template_rule` | Python reads what it likes; the `defs.yaml` template allowlist no longer applies |

A `store` attribute is read and named in `notes`: the module opens no Dex
store. The `project` keys pass to `DbtProject` as the component passes them:
only `project_dir` is resolved from the component's folder, and `target_path`,
`profiles_dir`, `profile` and `install_deps` are written as they stand. An
unset `install_deps` is written as `False` and named in `notes`: the component
installed packages at load, and the module does not.

**What it refuses**, each with `data.code`: anything the component would not
load on (`no_target`, `target_twice`, `dev_target`, `no_schedule`, a `template_*`
code the template rule refuses, a component file holding another document,
`several_documents`), anything it cannot write as the same Python
(`unsupported_attribute` for `translation`, `cli_args`, `op`,
`include_metadata`, any `translation_settings` key but
`enable_code_references`, and the rest; `unsupported_project`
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
own. With `install_deps=False`, none of these installs the packages the dbt
project declares: run `dex transform deps` (or `dbt deps` in the component's dbt
project, if Dex is configured for another) before `prepare-and-package` or
`dbt parse`, and before `dg dev` on a fresh checkout or after changing packages.

### Verify schema compatibility

Consumers of `dex.dagster.verify` v2 should ignore unfamiliar fields and
handle unfamiliar claim kinds as unknown checks. Adding either is compatible
within v2. Removing a required field or changing its meaning requires a new
version. Dex validates its own output strictly before publishing metadata,
including the allowed counts and ratios. Use the published JSON schema for
forward-compatible reading.
