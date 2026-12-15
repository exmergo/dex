"""The demo's dbt project with a Dagster Components project beside it (#1719).

Every Orchestration item (#1716) is proved on this one fixture: the DuckDB warehouse
and dbt project ``dex demo`` writes, and ``demo_project/orchestration/``, a minimal
Dagster Components project whose one component is ``dagster_dbt.DbtProjectComponent``
over that dbt project. :mod:`.harness` loads its definitions and materializes a
selection on an ephemeral Dagster instance, in-process.

It needs no network and no credentials, by construction:

- the demo's ``packages.yml`` (Elementary, from the dbt package hub) is left out,
  and the component never installs packages (``install_deps: false``);
- the demo's mart, with its deadline, is left out: ``test_demo_orchestration.py``
  covers it end to end through ``dex demo``;
- the demo's seeded ``target/`` and ``dbt_packages/`` are left out, so every
  manifest the fixture reads is one dbt wrote;
- the profile names the warehouse by its absolute path: the component runs dbt
  from a copy of the project in its defs state folder, where the demo's relative
  path would name a new, empty file;
- the component runs the ``dbt`` beside this interpreter, so a host with dbt
  Fusion (``dbtf``) on PATH, which the component prefers, runs the same build;
- a variant that would need a secret is refused at collection
  (:func:`refuse_secret_variants`, called from this folder's ``conftest.py``).

| Variant | What it adds to the demo |
| --- | --- |
| ``clean`` | a ``warn`` severity on the unique test the demo's data fails |
| ``deadline`` | a 07:00 Europe/Rome deadline on ``shipped_at`` |
| ``capture_lag`` | a six-hour capture-basis lag on ``loaded_at`` |
| ``source_freshness`` | source freshness on ``shipments``; none on ``orders`` |
| ``incremental`` | ``fct_shipments``, incremental with a ``{{ this }}`` watermark |
| ``failing_test`` | the same unique test at ``error`` severity |
| ``broken_defs`` | a ``defs.yaml`` with a misspelled ``project`` attribute |
| ``scheduled`` | the Dex component, a ``dex_schedule.yml`` and a ``prod`` target |
| ``scheduled_error`` | ``scheduled``, with the unique test at ``error`` severity |
| ``dev_target`` | the Dex component pointed at Dex's dev target |
| ``versioned`` | ``scheduled``, plus a versioned ``dim_customers`` and its consumer |
| ``owned`` | ``scheduled``, plus ``meta.owner`` owners and ``group_by_folder`` |
| ``packaged`` | ``scheduled``, keeping the demo's package; ``install_deps`` unset |
| ``cadenced`` | ``scheduled``, plus held-out tests, a stand-in monitor and a job |
| ``partitioned`` | ``scheduled``, plus ``fct_shipments`` in daily partitions |
| ``partitioned_cadenced`` | ``partitioned``, held-out tests on both kinds, a job |
| ``partitioned_pooled`` | ``partitioned``, with a pool and tags on its ``op`` |
| ``partitioned_table`` | ``partitioned``, with ``fct_shipments`` a table |
| ``partitioned_no_macro`` | ``partitioned``, without ``dex_relations_exist`` |
| ``partitioned_schema`` | ``partitioned``, the macro renamed, a custom schema |
| ``partitioned_macro_raises`` | ``partitioned``, the project's macro raising |
| ``partitioned_macro_chatty`` | ``partitioned``, the project's macro, chatty |
| ``partitioned_two_groups`` | ``partitioned``, plus an hourly partitioned model |
| ``partitioned_profile`` | ``partitioned``, built under another profile |
| ``partitioned_window`` | ``partitioned``, the window rewrite, ``delete+insert`` |
| ``partitioned_window_append`` | ``partitioned_window`` under ``append`` |
| ``verified`` | ``scheduled``, plus what Dex verify's checks judge, and the job |

The ``scheduled`` variants load
:class:`~exmergo_dex_core.dagster.DexDbtProjectComponent` (#1720) over the same
dbt project, with ``order_item_lines`` reading ``stg_order_items`` so a blocking
check has a child. ``prod`` is the deployment's target: the same warehouse as
``dev``, under another name, since a deployment refuses to load on the dev
target. ``dex_schedule.yml`` observes ``shipments`` and leaves ``orders``,
which has no ``loaded_at_field``, unobserved.

``clean`` exists so a whole-project build succeeds: ``stg_order_items``' unique
test fails on the demo's double-loaded batch, and ``failing_test`` is the same
project with that failure at ``error``. ``source_freshness`` keeps the demo's
split: ``shipments`` has a ``loaded_at_field``, ``orders`` has none. Every
variant's freshness declaration is one Dex accepts
(:class:`~exmergo_dex_core.semantic_declarations.Freshness`).

What the fixture cannot show: one writer (DuckDB allows one), no billing, one
host, and only strings the project wrote. Those are the shared store's
two-process test (#1727) and the hostile-input test (#1743).

Opt-in, like the Elementary fixture: set ``DEX_TEST_ORCHESTRATION=1`` and the tests
marked :data:`requires_orchestration` run; without it they collect as skipped,
naming the variable. Where it is set, a missing Dagster or dbt fails rather than
skips. CI sets it on ci.yml's test step and runs the tests in their own groups
of ``tests/ci_groups.py``.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.config import DexConfig

ENV = "DEX_TEST_ORCHESTRATION"

#: Where the fixture writes, relative to its root: the layout ``dex demo`` uses,
#: with the Dagster project beside the dbt project.
WAREHOUSE = "dex_demo.duckdb"
DBT_DIR = "demo_project/dbt"
ORCHESTRATION_DIR = "demo_project/orchestration"

#: The Dagster project's Python package and code location.
ROOT_MODULE = "dex_orchestration"
CODE_LOCATION = "dex_demo"
#: The component's folder under ``defs/``, and so its defs state key's stem.
COMPONENT = "analytics"

#: The demo's models and tests a variant edits.
STAGING_YML = "models/staging/_staging.yml"
SHIPMENTS_YML = "models/staging/stg_shipments.yml"
SOURCES_YML = "models/staging/_sources.yml"
DUPLICATED_KEY_TEST = "unique_stg_order_items_order_item_id"
INCREMENTAL_MODEL = "fct_shipments"

#: The Dex component's variants (#1720): its schedule file, at the Dagster
#: project's root; the deployment's dbt target; the child of
#: ``stg_order_items``; and the versioned model and its consumer.
SCHEDULE = "dex_schedule.yml"
GRAPH = "dex_schedule.graph.json"
DEPLOY_TARGET = "prod"
CHILD_MODEL = "order_item_lines"
VERSIONED_MODEL = "dim_customers"
VERSIONED_CONSUMER = "customer_count"

#: How a rendered file can read the environment. A variant whose files do needs
#: something set where it runs, which CI never has.
#: Recognized: dbt's ``env_var(``, a Dagster ``{{ env.X }}`` template, a shell
#: ``${X}``, and Python's ``os.environ`` and ``getenv``. Anything else a variant
#: reads it must name in ``secrets``.
_ENV_READS = re.compile(
    r"env_var\s*\(|\{\{-?\s*env\.|\$\{[A-Za-z_]|\bos\.environ\b|\bgetenv\s*\("
)

requires_orchestration = pytest.mark.skipif(
    not os.environ.get(ENV),
    reason=f"runs dbt through Dagster on the demo project; set {ENV}=1 to run",
)

#: ``dbt`` files and Dagster project files, each a path under its project and the
#: file's text. A variant edits both in place.
Files = dict[str, str]
Edit = Callable[[Files, Files], None]


@dataclass(frozen=True)
class Variant:
    """One shape of the fixture: an edit over the base files, and what it needs.

    ``secrets`` names any environment variable a variant reads a credential
    from. CI sets none, so a variant naming one is refused at
    collection rather than left to fail, or skip, where it runs.
    """

    name: str
    summary: str
    edit: Edit = field(repr=False)
    secrets: tuple[str, ...] = ()


@dataclass(frozen=True)
class OrchestrationFixture:
    """A built fixture: where everything is, and the config that names it."""

    root: Path
    variant: str
    config: DexConfig

    @property
    def warehouse(self) -> Path:
        return self.root / WAREHOUSE

    @property
    def dbt_dir(self) -> Path:
        return self.root / DBT_DIR

    @property
    def orchestration_dir(self) -> Path:
        """Where the Dagster project is: read from ``.dex/config.yml``'s
        ``orchestration.path``, as every later item reads it."""

        return self.root / self.config.orchestration.path

    @property
    def schedule(self) -> Path:
        """The Dex component's ``dex_schedule.yml``, where a variant has one."""

        return self.orchestration_dir / SCHEDULE

    @property
    def defs_yaml(self) -> Path:
        return (
            self.orchestration_dir
            / "src"
            / ROOT_MODULE
            / "defs"
            / COMPONENT
            / "defs.yaml"
        )


class SecretVariantError(ValueError):
    """A variant needs something CI does not have."""


# --- the base files --------------------------------------------------------------


def dbt_executable() -> str:
    """The ``dbt`` installed beside this interpreter, else the one on PATH.

    Named explicitly in ``defs.yaml``: left unset, the component runs ``dbtf``
    whenever it is on PATH, so the same fixture would build with a different dbt
    on a host with Fusion installed.
    """

    beside = shutil.which("dbt", path=str(Path(sys.executable).parent))
    found = beside or shutil.which("dbt")
    if found is None:
        if os.environ.get(ENV):
            pytest.fail(f"{ENV} is set but no dbt executable is installed")
        pytest.skip("needs the dbt executable")
    return found


def _dbt_files(warehouse: Path) -> Files:
    """The demo's hand-authored dbt project, as ``dex demo`` writes it, less
    Elementary, with the warehouse named by its absolute path."""

    from exmergo_dex_core.demo import build_tables
    from exmergo_dex_core.demo.elementary import seeded_runs
    from exmergo_dex_core.demo.project import MART_MODEL, build_project

    # The sources do not depend on the clock: any runs will do, and these are
    # anchored so the files are the same on every call.
    runs = seeded_runs(datetime(2026, 1, 5, tzinfo=UTC))
    project = build_project(build_tables(), WAREHOUSE, runs)
    files = dict(project.sources)
    files.pop("packages.yml")
    files.pop(f"models/marts/{MART_MODEL}.sql")
    files.pop(f"models/marts/{MART_MODEL}.yml")
    project_yml = yaml.safe_load(files["dbt_project.yml"])
    # Elementary's folder config would name nothing without the package.
    project_yml.pop("models", None)
    files["dbt_project.yml"] = _dump(project_yml)
    profiles = yaml.safe_load(files["profiles.yml"])
    for profile in profiles.values():
        for output in profile["outputs"].values():
            output["path"] = warehouse.as_posix()
    files["profiles.yml"] = _dump(profiles)
    _set_key_test_severity(files, DUPLICATED_KEY_TEST, "warn")
    return files


def _orchestration_files(dbt: str) -> Files:
    """A minimal Dagster Components project over the dbt project beside it."""

    package = f"src/{ROOT_MODULE}"
    return {
        "pyproject.toml": (
            "[project]\n"
            f'name = "{ROOT_MODULE.replace("_", "-")}"\n'
            'version = "0.0.0"\n'
            'requires-python = ">=3.11"\n'
            "\n"
            "[tool.dg]\n"
            'directory_type = "project"\n'
            "\n"
            "[tool.dg.project]\n"
            f'root_module = "{ROOT_MODULE}"\n'
            f'code_location_name = "{CODE_LOCATION}"\n'
        ),
        f"{package}/__init__.py": "",
        # What `dg dev` and `dagster dev -m` load; the harness reads the same
        # folder through ComponentTree.for_project.
        f"{package}/definitions.py": (
            "from pathlib import Path\n"
            "\n"
            "import dagster as dg\n"
            "\n"
            "\n"
            "@dg.definitions\n"
            "def defs() -> dg.Definitions:\n"
            "    return dg.load_from_defs_folder(\n"
            "        path_within_project=Path(__file__).parent\n"
            "    )\n"
        ),
        f"{package}/defs/__init__.py": "",
        f"{package}/defs/{COMPONENT}/defs.yaml": _dump(
            {
                "type": "dagster_dbt.DbtProjectComponent",
                "attributes": {
                    # Resolved from this file's folder. `profiles_dir` is not
                    # (it reads from the process's working directory), so it is
                    # left to dbt's default, the project directory.
                    "project": {
                        "project_dir": "../../../../../dbt",
                        "target": "dev",
                        "install_deps": False,
                    },
                    "dbt_executable": dbt,
                },
            }
        ),
    }


def _dump(document: Any) -> str:
    return yaml.safe_dump(document, sort_keys=False)


# --- the variants ----------------------------------------------------------------


def _set_key_test_severity(files: Files, test: str, severity: str) -> None:
    """Give ``unique`` on ``stg_order_items.order_item_id`` a stated severity."""

    if test != DUPLICATED_KEY_TEST:
        raise ValueError(f"no test {test} to set a severity on")
    document = yaml.safe_load(files[STAGING_YML])
    (model,) = (m for m in document["models"] if m["name"] == "stg_order_items")
    (column,) = model["columns"]
    column["data_tests"] = [
        {"unique": {"config": {"severity": severity}}}
        if t == "unique" or (isinstance(t, dict) and "unique" in t)
        else t
        for t in column["data_tests"]
    ]
    files[STAGING_YML] = "version: 2\n\n" + _dump({"models": document["models"]})


def _edit_shipments_column(
    files: Files, name: str, change: Callable[[dict[str, Any]], None]
) -> None:
    """Apply ``change`` to the ``dex`` metadata of one column of ``stg_shipments``."""

    document = yaml.safe_load(files[SHIPMENTS_YML])
    (column,) = (c for c in document["models"][0]["columns"] if c["name"] == name)
    change(column["config"]["meta"]["dex"])
    files[SHIPMENTS_YML] = "version: 2\n\n" + _dump({"models": document["models"]})


def _clean(dbt: Files, orchestration: Files) -> None:
    """The base, as it is."""


def _deadline(dbt: Files, orchestration: Files) -> None:
    _edit_shipments_column(
        dbt,
        "shipped_at",
        lambda dex: dex["freshness"].update(
            {"deadline": "07:00", "timezone": "Europe/Rome"}
        ),
    )


def _capture_lag(dbt: Files, orchestration: Files) -> None:
    _edit_shipments_column(
        dbt,
        "loaded_at",
        lambda dex: dex.update(freshness={"max_lag": "6h", "basis": "capture"}),
    )


def _source_freshness(dbt: Files, orchestration: Files) -> None:
    document = yaml.safe_load(dbt[SOURCES_YML])
    for table in document["sources"][0]["tables"]:
        if "loaded_at_field" in table:
            table["freshness"] = {
                "warn_after": {"count": 12, "period": "hour"},
                "error_after": {"count": 24, "period": "hour"},
            }
    dbt[SOURCES_YML] = "version: 2\n\n" + _dump({"sources": document["sources"]})


_INCREMENTAL_SQL = """\
{{ config(materialized='incremental', unique_key='shipment_id') }}
select shipment_id, carrier, parcels, shipped_at, loaded_at
from {{ ref('stg_shipments') }}
{% if is_incremental() %}
where loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}
"""


def _incremental(dbt: Files, orchestration: Files) -> None:
    dbt[f"models/marts/{INCREMENTAL_MODEL}.sql"] = _INCREMENTAL_SQL
    dbt[f"models/marts/{INCREMENTAL_MODEL}.yml"] = "version: 2\n\n" + _dump(
        {
            "models": [
                {
                    "name": INCREMENTAL_MODEL,
                    "description": "One row per shipment, appended as it lands.",
                    "config": {"meta": {"dex": {"grain": ["shipment_id"]}}},
                    "columns": [
                        {
                            "name": "shipment_id",
                            "data_tests": ["unique", "not_null"],
                        },
                        {
                            "name": "loaded_at",
                            "config": {"meta": {"dex": {"role": "time"}}},
                        },
                    ],
                }
            ]
        }
    )


def _failing_test(dbt: Files, orchestration: Files) -> None:
    _set_key_test_severity(dbt, DUPLICATED_KEY_TEST, "error")


def _broken_defs(dbt: Files, orchestration: Files) -> None:
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    document["attributes"]["projekt"] = document["attributes"].pop("project")
    orchestration[path] = _dump(document)


#: The Dex component's schedule file, at the Dagster project's root.
SCHEDULE_TEXT = """\
version: 1
entries:
  - model: stg_orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
    evidence: {kind: default}
  - model: stg_shipments
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
    freshness:
      kind: materialized_by
      deadline_cron: "0 7 * * *"
      lower_bound_delta: 2h
    evidence: {kind: declaration, field: freshness.deadline, basis: business}
  - model: stg_order_items
    trigger: downstream
    freshness:
      kind: materialized_within
      fail_window: 1d
      warn_window: 12h
    evidence: {kind: consumer}
  - model: order_item_lines
    trigger: on_cron
    cron: "30 6 * * *"
    tz: Europe/Rome
    evidence: {kind: default}
  - source: shop.shipments
    trigger: observation
    probe: {rung: metadata, column: loaded_at}
    evidence: {kind: declaration, field: loaded_at_field}
"""

_VERSIONED_ENTRIES = """\
  - model: dim_customers
    trigger: downstream
    evidence: {kind: consumer}
  - model: customer_count
    trigger: on_cron
    cron: "0 6 * * *"
    tz: UTC
    evidence: {kind: default}
"""


def _dex_component(
    dbt: Files, orchestration: Files, *, target: str = DEPLOY_TARGET
) -> None:
    """Swap the stock dbt component for the Dex one, with its schedule file, a
    ``prod`` output beside ``dev``, and a child of ``stg_order_items``."""

    profiles = yaml.safe_load(dbt["profiles.yml"])
    for profile in profiles.values():
        profile["outputs"][DEPLOY_TARGET] = dict(profile["outputs"]["dev"])
    dbt["profiles.yml"] = _dump(profiles)
    dbt[f"models/marts/{CHILD_MODEL}.sql"] = (
        "select order_item_id, quantity\nfrom {{ ref('stg_order_items') }}\n"
    )
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    project = document["attributes"]["project"]
    project.pop("target")
    document["type"] = "exmergo_dex_core.dagster.DexDbtProjectComponent"
    document["attributes"] = {
        "project": project,
        "schedule": "{{ context.project_root }}/" + SCHEDULE,
        "target": target,
        "dbt_executable": document["attributes"]["dbt_executable"],
    }
    orchestration[path] = _dump(document)
    orchestration[SCHEDULE] = SCHEDULE_TEXT


def _scheduled(dbt: Files, orchestration: Files) -> None:
    _dex_component(dbt, orchestration)


def _scheduled_error(dbt: Files, orchestration: Files) -> None:
    _dex_component(dbt, orchestration)
    _set_key_test_severity(dbt, DUPLICATED_KEY_TEST, "error")


def _dev_target(dbt: Files, orchestration: Files) -> None:
    _dex_component(dbt, orchestration, target="dev")


def _versioned(dbt: Files, orchestration: Files) -> None:
    _dex_component(dbt, orchestration)
    dbt[f"models/marts/{VERSIONED_MODEL}_v1.sql"] = (
        "select distinct customer_id\nfrom {{ ref('stg_orders') }}\n"
    )
    dbt[f"models/marts/{VERSIONED_MODEL}_v2.sql"] = (
        "select customer_id, count(*) as orders\nfrom {{ ref('stg_orders') }}\n"
        "group by customer_id\n"
    )
    dbt[f"models/marts/{VERSIONED_MODEL}.yml"] = "version: 2\n\n" + _dump(
        {
            "models": [
                {
                    "name": VERSIONED_MODEL,
                    "latest_version": 2,
                    "columns": [{"name": "customer_id"}],
                    "versions": [{"v": 1}, {"v": 2}],
                }
            ]
        }
    )
    dbt[f"models/marts/{VERSIONED_CONSUMER}.sql"] = (
        f"select count(*) as customers\nfrom {{{{ ref('{VERSIONED_MODEL}') }}}}\n"
    )
    orchestration[SCHEDULE] = SCHEDULE_TEXT + _VERSIONED_ENTRIES


def _meta(files: Files, path: str, model: str, meta: dict) -> None:
    """Merge ``meta`` into one model's ``config.meta`` in the YAML at ``path``."""

    document = yaml.safe_load(files[path])
    (entry,) = (m for m in document["models"] if m["name"] == model)
    entry.setdefault("config", {}).setdefault("meta", {}).update(meta)
    files[path] = "version: 2\n\n" + _dump({"models": document["models"]})


def _packaged(dbt: Files, orchestration: Files) -> None:
    """The demo with its package declared, as `dex demo` writes it: its
    ``packages.yml`` (Elementary, from the dbt package hub) and the record of
    the installed release in ``dbt_packages/``, with the component's
    ``install_deps`` left unset, dagster-dbt's default. A load that ran
    ``dbt deps`` would reach the hub; a plan's load check runs none."""

    from exmergo_dex_core.demo.project import _RECORDED_RELEASE, RELEASE

    _dex_component(dbt, orchestration)
    dbt["packages.yml"] = _dump(
        {"packages": [{"package": "elementary-data/elementary", "version": RELEASE}]}
    )
    dbt["dbt_packages/elementary/dbt_project.yml"] = _RECORDED_RELEASE
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    document["attributes"]["project"].pop("install_deps", None)
    orchestration[path] = _dump(document)


def _owned(dbt: Files, orchestration: Files) -> None:
    """Owners from ``meta.owner`` and groups from folders (#1752): one owner, a
    list, one Dagster cannot take, one ``meta.dagster.owners`` overrides, and a
    ``meta.dagster.group`` the folder does not override."""

    _dex_component(dbt, orchestration)
    _meta(dbt, STAGING_YML, "stg_orders", {"owner": "team:finance"})
    _meta(dbt, STAGING_YML, "stg_order_items", {"owner": "alice"})
    _meta(
        dbt,
        SHIPMENTS_YML,
        "stg_shipments",
        {
            "owner": "team:finance",
            "dagster": {"owners": ["team:ops"], "group": "shipping"},
        },
    )
    dbt[f"models/marts/_{CHILD_MODEL}.yml"] = "version: 2\n\n" + _dump(
        {
            "models": [
                {
                    "name": CHILD_MODEL,
                    "config": {
                        "meta": {"owner": ["data@example.com", "team:analytics"]}
                    },
                }
            ]
        }
    )
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    document["attributes"]["group_by_folder"] = True
    orchestration[path] = _dump(document)


#: The ``cadenced`` variant's tests (#1725): a generic test that fails where
#: told to, and the tests it applies on ``stg_order_items`` and its child.
ALWAYS_TEST = """\
{% test always(model, fail=false) %}
select 1 as failed from {{ model }} where {{ 'true' if fail else 'false' }}
{% endtest %}
"""
SCHEDULED_FAILS = "scheduled_fails"
SCHEDULED_PASSES = "scheduled_passes"
SCHEDULED_WARNS = "scheduled_warns"
BOTH_CADENCES = "both_cadences"
EVERY_RUN_TEST = "every_run_passes"
MONITOR_STAND_IN = "monitor_stand_in"
MARKER_ONLY = "marker_only_monitor"
TAG_ONLY = "tag_only_monitor"
MONITOR_AT_ERROR = "monitor_at_error"
CHILD_TEST = "child_every_run"
DISABLED = "scheduled_disabled"
TEMPLATED = "templated_cadence"
UNIT_SCHEDULED = "unit_scheduled"
SINGULAR_SCHEDULED = "singular_scheduled"
SOURCE_SCHEDULED = "source_scheduled"
SCHEDULED_JOB = "dex_scheduled_checks"
_MARKER = {"dex": {"monitor": {"vendor": "elementary", "field": "columns.x.role"}}}
#: A cadence tag dbt renders for the target it parses for.
_ON_PROD = "{{ 'dex_scheduled' if target.name == 'prod' else 'dex_every_run' }}"


def _always(name: str, *, fail: bool, **config: Any) -> dict[str, Any]:
    return {"always": {"name": name, "arguments": {"fail": fail}, "config": config}}


CADENCED_JOBS = """\
jobs:
  - name: dex_scheduled_checks
    cron: "0 3 * * *"
    tz: Europe/Rome
    select: "tag:dex_scheduled tag:dex_monitor"
"""


def _cadenced(dbt: Files, orchestration: Files) -> None:
    """``scheduled``, plus what the scheduled-checks split acts on (#1725): on
    ``stg_order_items``, held-out tests that fail and pass, one at warn, one
    carrying both cadences, an every-run one, and stand-in monitors (Dex's two
    marks, either alone, and both with ``severity: error``), since the fixture
    cannot install Elementary offline; ``order_item_lines`` tagged
    ``dex_scheduled`` itself, with an untagged test of its own; and the job."""

    _dex_component(dbt, orchestration)
    dbt["tests/generic/always.sql"] = ALWAYS_TEST
    document = yaml.safe_load(dbt[STAGING_YML])
    (model,) = (m for m in document["models"] if m["name"] == "stg_order_items")
    model["data_tests"] = [
        _always(SCHEDULED_FAILS, fail=True, tags=["dex_scheduled"]),
        _always(SCHEDULED_PASSES, fail=False, tags=["dex_scheduled"]),
        _always(SCHEDULED_WARNS, fail=True, tags=["dex_scheduled"], severity="warn"),
        _always(BOTH_CADENCES, fail=False, tags=["dex_every_run", "dex_scheduled"]),
        _always(EVERY_RUN_TEST, fail=False, tags=["dex_every_run"]),
        _always(MONITOR_STAND_IN, fail=True, tags=["dex_monitor"], meta=_MARKER),
        _always(MARKER_ONLY, fail=True, meta=_MARKER),
        _always(TAG_ONLY, fail=True, tags=["dex_monitor"]),
        _always(
            MONITOR_AT_ERROR,
            fail=True,
            tags=["dex_monitor"],
            meta=_MARKER,
            severity="error",
        ),
        _always(DISABLED, fail=True, tags=["dex_scheduled"], enabled=False),
        # Rendered on the target dbt parses for: held out on the deployment's.
        _always(
            TEMPLATED,
            fail=False,
            tags=[_ON_PROD],
        ),
    ]
    dbt[STAGING_YML] = "version: 2\n\n" + _dump({"models": document["models"]})
    sources = yaml.safe_load(dbt[SOURCES_YML])
    (orders,) = (t for t in sources["sources"][0]["tables"] if t["name"] == "orders")
    orders["data_tests"] = [
        {
            "not_null": {
                "name": SOURCE_SCHEDULED,
                "arguments": {"column_name": "order_id"},
                "config": {"tags": ["dex_scheduled"]},
            }
        }
    ]
    dbt[SOURCES_YML] = "version: 2\n\n" + _dump({"sources": sources["sources"]})
    dbt[f"tests/{SINGULAR_SCHEDULED}.sql"] = (
        "select 1 as failed from {{ ref('stg_order_items') }} i\n"
        "join {{ ref('stg_orders') }} o on false\n"
    )
    dbt[f"tests/{SINGULAR_SCHEDULED}.yml"] = "version: 2\n\n" + _dump(
        {
            "data_tests": [
                {"name": SINGULAR_SCHEDULED, "config": {"tags": ["dex_scheduled"]}}
            ]
        }
    )
    dbt[f"models/marts/_{CHILD_MODEL}.yml"] = "version: 2\n\n" + _dump(
        {
            "models": [
                {
                    "name": CHILD_MODEL,
                    "config": {"tags": ["dex_scheduled"]},
                    "data_tests": [_always(CHILD_TEST, fail=False)],
                }
            ],
            "unit_tests": [
                {
                    "name": UNIT_SCHEDULED,
                    "model": CHILD_MODEL,
                    "config": {"tags": ["dex_scheduled"]},
                    "given": [
                        {
                            "input": "ref('stg_order_items')",
                            "rows": [{"order_item_id": 1, "quantity": 2}],
                        }
                    ],
                    "expect": {"rows": [{"order_item_id": 1, "quantity": 2}]},
                }
            ],
        }
    )
    orchestration[SCHEDULE] = SCHEDULE_TEXT + CADENCED_JOBS


#: The ``partitioned`` variants' first partition (#1738).
PARTITIONS_START = "2026-01-01"

_PARTITIONED_ENTRY = f"""\
  - model: {INCREMENTAL_MODEL}
    trigger: downstream
    partitions: {{grain: day, start: "{PARTITIONS_START}"}}
    evidence: {{kind: consumer}}
"""


def shipped_macro(name: str) -> str:
    """A macro Dex ships, as ``transform macro`` writes it."""

    from importlib import resources

    asset = resources.files("exmergo_dex_core.transform").joinpath(
        "assets", "macros", f"{name}.sql"
    )
    return asset.read_text(encoding="utf-8")


#: Where the ``partitioned`` variants hold the macro a partitioned run reads its
#: relations through (#1740), as the plan writing a ``partitions`` entry does.
RELATIONS_MACRO_PATH = "macros/dex_relations_exist.sql"


def _partitioned(dbt: Files, orchestration: Files) -> None:
    """``scheduled``, plus ``fct_shipments`` incremental, declaring daily
    partitions, with its schedule entry carrying them (#1738), and the macro a
    partitioned run reads its relations through (#1740)."""

    _dex_component(dbt, orchestration)
    dbt[RELATIONS_MACRO_PATH] = shipped_macro("dex_relations_exist")
    _incremental(dbt, orchestration)
    path = f"models/marts/{INCREMENTAL_MODEL}.yml"
    document = yaml.safe_load(dbt[path])
    (entry,) = document["models"]
    entry["config"]["meta"]["dex"]["partitions"] = {
        "grain": "day",
        "start": PARTITIONS_START,
    }
    dbt[path] = "version: 2\n\n" + _dump(document)
    orchestration[SCHEDULE] = SCHEDULE_TEXT + _PARTITIONED_ENTRY


def _partitioned_table(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, with ``fct_shipments`` a table: the component refuses
    to load the entry's partitions (#1738)."""

    _partitioned(dbt, orchestration)
    path = f"models/marts/{INCREMENTAL_MODEL}.sql"
    dbt[path] = (
        dbt[path]
        .replace(
            "materialized='incremental', unique_key='shipment_id'",
            "materialized='table'",
        )
        .replace(
            "{% if is_incremental() %}\nwhere loaded_at > (select max(loaded_at) from "
            "{{ this }})\n{% endif %}\n",
            "",
        )
    )


def _partitioned_no_macro(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, with no ``dex_relations_exist``: a partitioned run
    fails before dbt, naming it (#1740)."""

    _partitioned(dbt, orchestration)
    del dbt[RELATIONS_MACRO_PATH]


#: The ``partitioned_schema`` variant's schema for ``fct_shipments`` (#1740),
#: which its own ``generate_schema_name`` names as written.
CUSTOM_SCHEMA = "dex_marts"
CUSTOM_SCHEMA_MACRO = """\
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}
    {%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
"""


def _partitioned_schema(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, with the shipped macro under another file name, and
    ``fct_shipments`` in a schema of its own, which the project's
    ``generate_schema_name`` names (#1740)."""

    _partitioned(dbt, orchestration)
    dbt["macros/ops/relation_reads.sql"] = dbt.pop(RELATIONS_MACRO_PATH)
    dbt["macros/generate_schema_name.sql"] = CUSTOM_SCHEMA_MACRO
    path = f"models/marts/{INCREMENTAL_MODEL}.sql"
    dbt[path] = dbt[path].replace(
        "unique_key='shipment_id'",
        f"unique_key='shipment_id', schema='{CUSTOM_SCHEMA}'",
    )


#: The project's own ``dex_relations_exist`` of the ``partitioned_macro_*``
#: variants (#1740): one raising inside dbt, one logging lines around a
#: correct answer.
RAISING_MACRO = """\
{% macro dex_relations_exist(unique_ids=[]) %}
    {{ exceptions.raise_compiler_error("the project's relation read is broken") }}
{% endmacro %}
"""
CHATTY_MACRO = """\
{% macro dex_relations_exist(unique_ids=[]) %}
    {%- do log('reading relations; the answer reads DEX_RELATIONS_EXIST {}',
              info=true) -%}
    {%- set answer = {} -%}
    {%- for unique_id in unique_ids -%}
        {%- set node = graph.nodes.get(unique_id) -%}
        {%- set relation = adapter.get_relation(
            database=node.database, schema=node.schema, identifier=node.alias
        ) -%}
        {%- do answer.update({unique_id: relation is not none}) -%}
    {%- endfor -%}
    {%- do log('DEX_RELATIONS_EXIST ' ~ tojson(answer), info=true) -%}
    {%- do log('done reading ' ~ (unique_ids | length) ~ ' relation(s)', info=true) -%}
{% endmacro %}
"""


def _partitioned_macro_raises(dbt: Files, orchestration: Files) -> None:
    _partitioned(dbt, orchestration)
    dbt[RELATIONS_MACRO_PATH] = RAISING_MACRO


def _partitioned_macro_chatty(dbt: Files, orchestration: Files) -> None:
    _partitioned(dbt, orchestration)
    dbt[RELATIONS_MACRO_PATH] = CHATTY_MACRO


#: The ``partitioned_two_groups`` variant's second model (#1740): hourly
#: partitions from a start of its own, so one run's range is judged against
#: the group's own definition.
HOURLY_MODEL = "fct_shipments_hourly"
HOURLY_START = "2026-12-01"


def _partitioned_two_groups(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, plus ``fct_shipments_hourly``, incremental in hourly
    partitions from :data:`HOURLY_START` (#1740)."""

    _partitioned(dbt, orchestration)
    dbt[f"models/marts/{HOURLY_MODEL}.sql"] = _INCREMENTAL_SQL
    document = yaml.safe_load(dbt[f"models/marts/{INCREMENTAL_MODEL}.yml"])
    (entry,) = document["models"]
    entry = {**entry, "name": HOURLY_MODEL}
    entry["config"] = {
        "meta": {
            "dex": {
                "grain": ["shipment_id"],
                "partitions": {"grain": "hour", "start": HOURLY_START},
            }
        }
    }
    entry["columns"] = [
        {"name": "shipment_id"},
        {"name": "loaded_at", "config": {"meta": {"dex": {"role": "time"}}}},
    ]
    dbt[f"models/marts/{HOURLY_MODEL}.yml"] = "version: 2\n\n" + _dump(
        {"models": [entry]}
    )
    orchestration[SCHEDULE] += (
        f"  - model: {HOURLY_MODEL}\n"
        "    trigger: downstream\n"
        f'    partitions: {{grain: hour, start: "{HOURLY_START}"}}\n'
        "    evidence: {kind: consumer}\n"
    )


#: The ``partitioned_cadenced`` variant's held-out tests (#1738): one on the
#: partitioned model, one on an unpartitioned model, and the job reaching both.
PARTITIONED_SCHEDULED = "partitioned_scheduled"
UNPARTITIONED_SCHEDULED = "unpartitioned_scheduled"


def _partitioned_cadenced(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, plus a ``dex_scheduled`` test on ``fct_shipments`` and
    one on ``stg_shipments``, and the scheduled-checks job (#1725) reaching
    both: one job of checks over a partitioned and an unpartitioned asset."""

    _partitioned(dbt, orchestration)
    dbt["tests/generic/always.sql"] = ALWAYS_TEST
    for path, model, name in (
        (
            f"models/marts/{INCREMENTAL_MODEL}.yml",
            INCREMENTAL_MODEL,
            PARTITIONED_SCHEDULED,
        ),
        (SHIPMENTS_YML, "stg_shipments", UNPARTITIONED_SCHEDULED),
    ):
        document = yaml.safe_load(dbt[path])
        (entry,) = (m for m in document["models"] if m["name"] == model)
        entry["data_tests"] = [_always(name, fail=False, tags=["dex_scheduled"])]
        dbt[path] = "version: 2\n\n" + _dump({"models": document["models"]})
    orchestration[SCHEDULE] += CADENCED_JOBS


#: The ``partitioned_pooled`` variant's op settings (#1738).
POOL = "dex/fixture_pool"
OP_TAGS = {"team": "data"}


def _partitioned_pooled(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, with the component's ``op`` naming a concurrency pool
    and tags: the partitioned assets carry them as the rest do."""

    _partitioned(dbt, orchestration)
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    document["attributes"]["op"] = {"pool": POOL, "tags": dict(OP_TAGS)}
    orchestration[path] = _dump(document)


#: The ``partitioned_profile`` variant's second profile and its schema (#1740):
#: the component builds with ``cli_args: [build, --profile, other]``.
OTHER_PROFILE = "other"
OTHER_SCHEMA = "other_marts"


def _partitioned_profile(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, built under a second profile its ``cli_args`` name,
    which writes every model into a schema of its own (#1740)."""

    import copy

    _partitioned(dbt, orchestration)
    profiles = yaml.safe_load(dbt["profiles.yml"])
    (profile,) = profiles.values()
    other = copy.deepcopy(profile)
    for output in other["outputs"].values():
        output["schema"] = OTHER_SCHEMA
    profiles[OTHER_PROFILE] = other
    dbt["profiles.yml"] = _dump(profiles)
    path = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"
    document = yaml.safe_load(orchestration[path])
    document["attributes"]["cli_args"] = ["build", "--profile", OTHER_PROFILE]
    orchestration[path] = _dump(document)


def _partitioned_window(dbt: Files, orchestration: Files) -> None:
    """``partitioned``, with the partition window written into
    ``fct_shipments``' branch by the rewrite a ``partitions`` declaration
    plans (#1739), replacing rows by ``shipment_id`` with ``delete+insert``."""

    from exmergo_dex_core.transform.partition_window import rewrite

    _partitioned(dbt, orchestration)
    path = f"models/marts/{INCREMENTAL_MODEL}.sql"
    keyed = dbt[path].replace(
        "unique_key='shipment_id'",
        "unique_key='shipment_id', incremental_strategy='delete+insert'",
    )
    dbt[path] = rewrite(keyed, INCREMENTAL_MODEL, "loaded_at")


def _partitioned_window_append(dbt: Files, orchestration: Files) -> None:
    """``partitioned_window`` under ``append``: the replay the plan refuses
    (#1739), written by hand, so a re-run partition adds its window again."""

    _partitioned_window(dbt, orchestration)
    path = f"models/marts/{INCREMENTAL_MODEL}.sql"
    dbt[path] = dbt[path].replace(
        "incremental_strategy='delete+insert'", "incremental_strategy='append'"
    )


#: The ``verified`` variant (#1728): a documented column ``stg_order_items``
#: never builds, a model reading ``stg_orders`` whose capture time has a
#: deadline, and the scheduled-checks job with no held-out test to run.
GHOST_COLUMN = "ghost_column"
CAPTURED_MODEL = "orders_captured"
VERIFIED_JOBS = """\
jobs:
  - name: dex_scheduled_checks
    cron: "0 3 * * *"
    tz: UTC
    select: "tag:dex_scheduled"
"""
#: A deadline every row of the demo's orders has missed: they are years old,
#: and midnight in UTC has passed on any clock the tests run on.
_MIDNIGHT = {"deadline": "00:00", "timezone": "UTC"}


def _verified(dbt: Files, orchestration: Files) -> None:
    """``scheduled``, plus what Dex verify's asset checks judge (#1728): a
    documented ``ghost_column`` on ``stg_order_items`` that the model never
    builds; ``orders_captured``, reading ``stg_orders``, whose two timestamps
    have a midnight deadline, one on business time and one on capture time
    (the demo's own ``placed_at`` is text, which verify reads as
    ``not_temporal``); and the scheduled-checks job."""

    _dex_component(dbt, orchestration)
    document = yaml.safe_load(dbt[STAGING_YML])
    models = {m["name"]: m for m in document["models"]}
    models["stg_order_items"]["columns"].append(
        {"name": GHOST_COLUMN, "description": "Documented, never built."}
    )

    def deadline(name: str, basis: str) -> dict[str, Any]:
        return {
            "name": name,
            "config": {
                "meta": {
                    "dex": {"role": "time", "freshness": {**_MIDNIGHT, "basis": basis}}
                }
            },
        }

    document["models"].append(
        {
            "name": CAPTURED_MODEL,
            "columns": [
                {"name": "order_id"},
                deadline("placed_on", "business"),
                deadline("captured_at", "capture"),
            ],
        }
    )
    dbt[STAGING_YML] = "version: 2\n\n" + _dump({"models": document["models"]})
    dbt[f"models/staging/{CAPTURED_MODEL}.sql"] = (
        "select order_id,\n"
        "    cast(placed_at as timestamp) as placed_on,\n"
        "    cast(placed_at as timestamp) as captured_at\n"
        "from {{ ref('stg_orders') }}\n"
    )
    orchestration[SCHEDULE] = SCHEDULE_TEXT + VERIFIED_JOBS


VARIANTS: tuple[Variant, ...] = (
    Variant("clean", "the demo; a whole-project build succeeds", _clean),
    Variant("deadline", "a 07:00 Europe/Rome deadline on shipped_at", _deadline),
    Variant("capture_lag", "a six-hour capture-basis lag on loaded_at", _capture_lag),
    Variant(
        "source_freshness",
        "dbt source freshness on shipments, none on orders",
        _source_freshness,
    ),
    Variant("incremental", "fct_shipments, incremental on loaded_at", _incremental),
    Variant("failing_test", "an error-severity test the data fails", _failing_test),
    Variant("broken_defs", "a defs.yaml loading refuses", _broken_defs),
    Variant("scheduled", "the Dex component applying dex_schedule.yml", _scheduled),
    Variant(
        "scheduled_error",
        "the Dex component, an error-severity test the data fails",
        _scheduled_error,
    ),
    Variant("dev_target", "the Dex component on Dex's dev target", _dev_target),
    Variant("versioned", "the Dex component over a versioned model", _versioned),
    Variant(
        "owned",
        "the Dex component with meta.owner owners and folder groups",
        _owned,
    ),
    Variant(
        "packaged",
        "the Dex component over the demo with its package declared",
        _packaged,
    ),
    Variant(
        "cadenced",
        "the Dex component with held-out tests, monitors and a job",
        _cadenced,
    ),
    Variant(
        "partitioned",
        "the Dex component with fct_shipments in daily partitions",
        _partitioned,
    ),
    Variant(
        "partitioned_cadenced",
        "partitioned, with held-out tests on both kinds of asset and a job",
        _partitioned_cadenced,
    ),
    Variant(
        "partitioned_pooled",
        "partitioned, with a pool and tags on the component's op",
        _partitioned_pooled,
    ),
    Variant(
        "partitioned_table",
        "partitions on a model dbt materializes as a table",
        _partitioned_table,
    ),
    Variant(
        "partitioned_no_macro",
        "partitioned, without the macro a partitioned run reads relations by",
        _partitioned_no_macro,
    ),
    Variant(
        "partitioned_schema",
        "partitioned, the macro under another file name, a custom schema",
        _partitioned_schema,
    ),
    Variant(
        "partitioned_macro_raises",
        "partitioned, the project's own relation macro raising",
        _partitioned_macro_raises,
    ),
    Variant(
        "partitioned_macro_chatty",
        "partitioned, the project's own relation macro logging more",
        _partitioned_macro_chatty,
    ),
    Variant(
        "partitioned_two_groups",
        "partitioned, plus a second model in hourly partitions",
        _partitioned_two_groups,
    ),
    Variant(
        "partitioned_profile",
        "partitioned, built under a second profile the component's cli_args name",
        _partitioned_profile,
    ),
    Variant(
        "partitioned_window",
        "partitioned, with the window rewrite applied, delete+insert by key",
        _partitioned_window,
    ),
    Variant(
        "partitioned_window_append",
        "partitioned_window under append, the replay the plan refuses",
        _partitioned_window_append,
    ),
    Variant(
        "verified",
        "the Dex component with what Dex verify's checks judge, and a job",
        _verified,
    ),
)

NAMES: tuple[str, ...] = tuple(v.name for v in VARIANTS)


def variant(name: str) -> Variant:
    for known in VARIANTS:
        if known.name == name:
            return known
    raise ValueError(
        f"no orchestration fixture variant {name!r}; known: {', '.join(NAMES)}"
    )


# --- rendering and building -------------------------------------------------------


def render(chosen: Variant, root: Path, dbt: str) -> tuple[Files, Files]:
    """The dbt and Dagster project files for ``chosen`` under ``root``. Pure."""

    dbt_files = _dbt_files(root / WAREHOUSE)
    orchestration_files = _orchestration_files(dbt)
    chosen.edit(dbt_files, orchestration_files)
    return dbt_files, orchestration_files


def refuse_secret_variants(variants: Iterable[Variant]) -> None:
    """Refuse every variant that would need a secret where it runs.

    A variant needs one when it names one (``secrets``) or when a file it
    renders reads the environment in a way :data:`_ENV_READS` recognizes (dbt's
    ``env_var``, a Dagster ``{{ env.X }}`` template, a shell ``${X}``, Python's
    ``os.environ`` or ``getenv``). A read of any other shape is not seen, so a
    variant that makes one names it in ``secrets``. CI runs
    with none set, so such a variant could only fail or skip there.
    """

    refused: list[str] = []
    for chosen in variants:
        if chosen.secrets:
            refused.append(f"{chosen.name} (names {', '.join(chosen.secrets)})")
            continue
        dbt_files, orchestration_files = render(chosen, Path("/fixture"), "dbt")
        reads = sorted(
            f"{prefix}/{path}"
            for prefix, files in (
                ("dbt", dbt_files),
                ("orchestration", orchestration_files),
            )
            for path, text in files.items()
            if _ENV_READS.search(text)
        )
        if reads:
            refused.append(
                f"{chosen.name} (reads the environment in {', '.join(reads)})"
            )
    if refused:
        raise SecretVariantError(
            "the orchestration fixture runs with no secret, so these variants cannot "
            "run there: " + "; ".join(refused)
        )


def variants_collected(items: Iterable[Any]) -> list[str]:
    """The variant names collected tests are parametrized with (as
    ``variant_name``), in order."""

    found: list[str] = []
    for item in items:
        callspec = getattr(item, "callspec", None)
        name = callspec.params.get("variant_name") if callspec is not None else None
        if isinstance(name, str) and name not in found:
            found.append(name)
    return found


def refuse_collected(
    items: Iterable[Any], known: tuple[Variant, ...] | None = None
) -> None:
    """Fail the collection of this folder's tests when any variant needs a
    secret, or a test is parametrized (as ``variant_name``) over an unknown one.

    Every registered variant is checked, not only those a test names in its
    parameters: most tests reach a variant through the ``built`` fixture, inside
    the test body, where collection cannot see which one. Called from this
    folder's ``conftest.py`` with the items under it.
    """

    registered = VARIANTS if known is None else known
    by_name = {chosen.name: chosen for chosen in registered}
    unknown = [name for name in variants_collected(items) if name not in by_name]
    if unknown:
        raise pytest.UsageError(
            f"unknown orchestration fixture variant(s): {', '.join(unknown)}"
        )
    try:
        refuse_secret_variants(registered)
    except SecretVariantError as error:
        raise pytest.UsageError(str(error)) from error


def _write(base: Path, files: Files) -> None:
    for relative, text in files.items():
        path = base / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")


def _config_text() -> str:
    return _dump(
        {
            "connector": "duckdb",
            "duckdb": {"path": WAREHOUSE},
            "dbt_project_dir": DBT_DIR,
            "orchestration": {"vendor": "dagster", "path": ORCHESTRATION_DIR},
        }
    )


def build(root: Path, name: str) -> OrchestrationFixture:
    """Write variant ``name`` under ``root``: the warehouse, the dbt project, the
    Dagster project, and the ``.dex/config.yml`` that names them.

    The warehouse is the demo's, with the loader's ``shipments`` dated back from
    now, so ``stg_shipments``' twelve-hour freshness test passes on a build that
    follows. ``root`` must not hold a fixture already.
    """

    from exmergo_dex_core.demo import generate_demo_warehouse
    from exmergo_dex_core.demo.elementary import seeded_runs
    from exmergo_dex_core.demo.project import shipments_table

    chosen = variant(name)
    refuse_secret_variants([chosen])
    dbt_files, orchestration_files = render(chosen, root, dbt_executable())
    generate_demo_warehouse(
        root / WAREHOUSE, extra=shipments_table(seeded_runs(datetime.now(UTC)))
    )
    _write(root / DBT_DIR, dbt_files)
    _write(root / ORCHESTRATION_DIR, orchestration_files)
    config_path = root / ".dex" / "config.yml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_text = _config_text()
    config_path.write_text(config_text, encoding="utf-8")
    config = DexConfig.model_validate(yaml.safe_load(config_text))
    return OrchestrationFixture(root=root, variant=name, config=config)
