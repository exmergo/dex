"""Shared builders for the schedule derivation's tests (#1723).

A graph and settings for :mod:`exmergo_dex_core.orchestration_derivation`, and a
repository with orchestration on for the plan-level tests: a dbt project of
plain models, a sources file, and ``.dex/config.yml`` naming the orchestration
project. The clock is pinned: no test reads the wall clock.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.transform import orchestration_schedule_plan as osp
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

ROME = "Europe/Rome"
WEEKDAYS = ("mon", "tue", "wed", "thu", "fri")
#: A Sunday in January: the coming year from it holds Rome's 2027 transitions.
NOW = datetime(2027, 1, 10, 12, 0, tzinfo=UTC)
ORCH = "orchestration"
SCHEDULE = f"{ORCH}/dex_schedule.yml"


def settings(**overrides: Any) -> od.Settings:
    values: dict[str, Any] = {
        "lead_seconds": 7200,
        "default_cron": "0 5 * * *",
        "default_tz": "UTC",
        "now": NOW,
        "partition_metadata": False,
    }
    values.update(overrides)
    return od.Settings(**values)


def deadline(
    at: str = "07:00",
    *,
    column: str = "loaded_at",
    tz: str = ROME,
    days: tuple[str, ...] | None = WEEKDAYS,
    basis: str = "capture",
) -> od.Declared:
    hour, minute = (int(p) for p in at.split(":"))
    return od.Declared(
        kind="deadline",
        column=column,
        basis=basis,
        deadline=(hour, minute),
        timezone=tz,
        days=days,
    )


def lag(seconds: int, *, column: str = "loaded_at", basis: str = "capture"):
    return od.Declared(kind="lag", column=column, basis=basis, lag_seconds=seconds)


def graph(
    models: Mapping[str, Iterable[od.Declared]],
    edges: Iterable[tuple[str, str]] = (),
    sources: Mapping[str, str | None] | None = None,
    relations: Mapping[str, str] | None = None,
) -> od.ProjectGraph:
    children: dict[str, set[str]] = {}
    for parent, child in edges:
        children.setdefault(parent, set()).add(child)
    return od.ProjectGraph(
        models={n: od.ModelNode(name=n, declared=tuple(d)) for n, d in models.items()},
        sources={
            n: od.SourceNode(
                name=n, loaded_at_field=f, relation=(relations or {}).get(n)
            )
            for n, f in (sources or {}).items()
        },
        children={k: frozenset(v) for k, v in children.items()},
    )


def entry(derivation: od.Derivation, name: str) -> od.Entry:
    (found,) = (e for e in derivation.entries if e.name == name)
    return found


def row(derivation: od.Derivation, name: str) -> dict[str, Any]:
    found = entry(derivation, name)
    return derivation.rows[found.identity]


# --- a repository ------------------------------------------------------------------


SOURCES_YML = """\
version: 2
sources:
  - name: shop
    tables:
      - name: orders
        loaded_at_field: loaded_at
      - name: items
"""


def repo(
    root: Path,
    models: Mapping[str, str],
    *,
    orchestration: Mapping[str, Any] | None = None,
    sources: str = SOURCES_YML,
    connector: str = "duckdb",
) -> Path:
    """A repository at ``root``: ``models`` (name to SQL) under
    ``analytics/models``, ``sources``, and orchestration on."""

    project = root / "analytics"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        'name: t\nversion: "1.0.0"\nprofile: t\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (project / "profiles.yml").write_text(
        "t:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {(root / 'dev.duckdb').as_posix()}\n",
        encoding="utf-8",
    )
    for name, sql in models.items():
        (project / "models" / f"{name}.sql").write_text(sql, encoding="utf-8")
    (project / "models" / "sources.yml").write_text(sources, encoding="utf-8")
    block: dict[str, Any] = {"vendor": "dagster", "path": ORCH}
    block.update(orchestration or {})
    document: dict[str, Any] = {
        "connector": connector,
        "dbt_project_dir": "analytics",
        "orchestration": block,
    }
    if connector == "duckdb":
        document["duckdb"] = {"path": "dev.duckdb"}
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )
    (root / ORCH).mkdir()
    return root


def schema(models: Mapping[str, Mapping[str, Mapping[str, Any]]]) -> str:
    """A properties file: per model, per column, its ``freshness``."""

    return "version: 2\n" + yaml.safe_dump(
        {
            "models": [
                {
                    "name": name,
                    "columns": [
                        {
                            "name": column,
                            "config": {
                                "meta": {"dex": {"role": "time", "freshness": dict(f)}}
                            },
                        }
                        for column, f in columns.items()
                    ],
                }
                for name, columns in models.items()
            ]
        },
        sort_keys=False,
    )


def yml(content: str, path: str = "models/schema.yml") -> PlanEdit:
    return PlanEdit(path=path, new_content=content, kind=EditKind.SCHEMA_YML)


def sql(name: str, content: str) -> PlanEdit:
    return PlanEdit(
        path=f"models/{name}.sql", new_content=content, kind=EditKind.MODEL_SQL
    )


def airflow(root: Path) -> None:
    """Hand the repository's schedule to Airflow, everything else kept: what a
    cutover from Dagster leaves, its instance included."""

    path = root / ".dex" / "config.yml"
    text = path.read_text(encoding="utf-8")
    assert "vendor: dagster" in text, text
    path.write_text(
        text.replace("vendor: dagster", "vendor: airflow"), encoding="utf-8"
    )


def plan(root: Path, *edits: PlanEdit, **kwargs: Any):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("schedule", edits=list(edits), no_parse=True, **kwargs)


def apply(root: Path, plan_id: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.apply(plan_id)


def pin_clock(monkeypatch: Any, at: datetime = NOW) -> None:
    monkeypatch.setattr(osp, "now", lambda: at)


def schedule_text(root: Path) -> str:
    return (root / SCHEDULE).read_text(encoding="utf-8")


def reach_read(
    monkeypatch: Any, reached: Mapping[str, list[dict[str, Any]]] | None = None
) -> None:
    """The plan's load check stood in for by what the Dex component records in
    its graph file (#1887): each job named in ``reached`` with the other tests
    its dbt build runs, the derived job with none unless named. Read through
    the plan's own reader, so a plan priced here reads the reach as read."""

    from exmergo_dex_core.check_cadence import SCHEDULED_CHECKS_JOB
    from exmergo_dex_core.transform import orchestration_load_check as lc

    jobs = {SCHEDULED_CHECKS_JOB: [], **dict(reached or {})}
    document = {
        "scheduled_checks": {
            "jobs": [{"name": name, "reached": list(r)} for name, r in jobs.items()]
        }
    }
    monkeypatch.setattr(
        lc, "check_code_location", lambda *a, **k: lc.reach_check(document)
    )
