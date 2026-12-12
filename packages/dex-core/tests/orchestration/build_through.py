"""What the build-through-Dagster tests share (#1726): a copy of the fixture
with its own warehouse, plans stored and applied, the build, and the run's own
``run_results.json``."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import textwrap
from dataclasses import replace
from pathlib import Path

import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.transform.commands import BuildFailedError
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .fixture import DBT_DIR, WAREHOUSE, OrchestrationFixture

NEW_MODEL = "stg_refunds"
NEW_ENTRY = (
    f"  - model: {NEW_MODEL}\n"
    "    trigger: on_cron\n"
    '    cron: "0 6 * * *"\n'
    "    tz: UTC\n"
    "    evidence: {kind: default}\n"
)
BROKEN_SQL = (
    "select order_id from {{ source('shop', 'orders') }}\n"
    "where no_such_column > 0\n"
)
FIXED_SQL = "select order_id from {{ source('shop', 'orders') }}\n"
PARENT = "stg_order_items"


# --- the copy and the plan ---------------------------------------------------------


def copy_fixture(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    """A copy of ``fixture`` with its own warehouse: the profile names the
    warehouse by its absolute path, so it is pointed at the copy's."""

    root = into / "copy"
    shutil.copytree(
        fixture.root,
        root,
        ignore=shutil.ignore_patterns(".local_defs_state", "target", "logs"),
    )
    profiles = root / DBT_DIR / "profiles.yml"
    document = yaml.safe_load(profiles.read_text(encoding="utf-8"))
    for profile in document.values():
        for output in profile["outputs"].values():
            output["path"] = (root / WAREHOUSE).as_posix()
    profiles.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    return replace(fixture, root=root)


def schedule_edit(fixture: OrchestrationFixture, text: str) -> PlanEdit:
    return PlanEdit(
        path=fixture.schedule.relative_to(fixture.root).as_posix(),
        new_content=text,
        kind=EditKind.ORCHESTRATION_YML,
    )


def model_edit(name: str, body: str, folder: str = "staging") -> PlanEdit:
    return PlanEdit(
        path=f"models/{folder}/{name}.sql", new_content=body, kind=EditKind.MODEL_SQL
    )


def applied_plan(fixture: OrchestrationFixture, *edits: PlanEdit) -> str:
    """A plan stored and applied. Stored with ``no_parse``, which skips #1724's
    ``dg check defs`` (a plan on the dev-target project is stored no other
    way, and the load check is not what these tests are about)."""

    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan = engine.plan("orchestration build", edits=list(edits), no_parse=True)
        engine.apply(plan.plan_id)
        return plan.plan_id


def build(fixture: OrchestrationFixture, plan_id: str, **kwargs):
    """The build's result, a failed one's included."""

    with DexEngine.from_repo(str(fixture.root)) as engine:
        try:
            return engine.build(target="dev", verify=True, for_plan=plan_id, **kwargs)
        except BuildFailedError as failed:
            return failed.result


def run_results(fixture: OrchestrationFixture) -> dict:
    """The ``run_results.json`` the build's dbt wrote into Dex's artifact
    directory."""

    (found,) = (fixture.root / DBT_DIR / "target" / "dex").glob("*/run_results.json")
    return json.loads(found.read_text(encoding="utf-8"))


def by_model(completion) -> dict[str, object]:
    return {m.model: m for m in completion.orchestration.models}


FRESH = textwrap.dedent(
    """\
    import json, sys
    from exmergo_dex_core import DexEngine

    root, plan_id, target = sys.argv[1:4]
    try:
        with DexEngine.from_repo(root) as engine:
            engine.build(target=target, verify=True, for_plan=plan_id)
        outcome = "built"
    except Exception as error:
        outcome = type(error).__name__ + ": " + str(error)
    print(json.dumps({
        "outcome": outcome,
        "dagster": sorted(
            m for m in sys.modules
            if m.split(".")[0] == "dagster" or m.split(".")[0].startswith("dagster_")
        ),
    }))
    """
)


def fresh_build(fixture: OrchestrationFixture, plan_id: str, target: str, tmp: Path):
    script = tmp / "fresh_build.py"
    script.write_text(FRESH, encoding="utf-8")
    done = subprocess.run(  # noqa: S603 - this interpreter, a script it wrote
        [sys.executable, str(script), str(fixture.root), plan_id, target],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


def with_config(fixture: OrchestrationFixture, **settings) -> None:
    path = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document.update(settings)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def add_output(fixture: OrchestrationFixture, name: str) -> None:
    profiles = fixture.root / DBT_DIR / "profiles.yml"
    document = yaml.safe_load(profiles.read_text(encoding="utf-8"))
    for profile in document.values():
        profile["outputs"][name] = dict(profile["outputs"]["dev"])
    profiles.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def dg_check_defs(fixture: OrchestrationFixture) -> subprocess.CompletedProcess:
    dg = Path(sys.executable).with_name("dg.exe" if os.name == "nt" else "dg")
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")
    }
    env["PYTHONPATH"] = str(fixture.orchestration_dir / "src")
    return subprocess.run(  # noqa: S603 - a fixed argv naming this venv's dg
        [str(dg), "check", "defs", "--use-active-venv"],
        cwd=fixture.orchestration_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
