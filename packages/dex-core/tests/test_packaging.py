"""The installed package, exercised the way a consumer gets it from PyPI.

Every other test imports `exmergo_dex_core` from the source tree, which is a
different thing from what `pip install` produces: it cannot see a module missing
from the wheel, a dependency that is only present because the dev environment
happens to have it, or an `__init__` that imports something living behind an
extra. That last one is not hypothetical: this package's exports are resolved
lazily precisely so a bare install imports, and nothing else in the suite would
notice if that regressed.

So these build a real wheel, install it into an isolated environment, and run
code against it as a consumer would. They are the slowest tests here (a wheel
build plus a resolve), hence the `packaging` marker: `-m "not packaging"` skips
them, and CI runs them because a broken install is a broken release.
"""

from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.packaging

PACKAGE_ROOT = Path(__file__).resolve().parents[1]
QUICKSTART = PACKAGE_ROOT / "examples" / "quickstart.py"


@pytest.fixture(scope="module", autouse=True)
def _isolated_installs_use_this_interpreter():
    """Every fresh install here resolves for the Python running the suite.

    Without this, uv picks whichever interpreter it discovers first, so a CI
    matrix leg on 3.14 could build and import the wheel under another Python
    and report a fresh-install check it never ran on its own version (#795).
    """

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("UV_PYTHON", sys.executable)
        yield


def _uv() -> str:
    found = shutil.which("uv")
    if found is None:  # pragma: no cover - uv is the documented toolchain
        pytest.skip("uv is not on PATH; it builds and isolates the environment")
    return found


@pytest.fixture(scope="module")
def wheel(tmp_path_factory: pytest.TempPathFactory) -> str:
    """Build the distribution once and reuse it across these tests."""

    out = tmp_path_factory.mktemp("dist")
    subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [_uv(), "build", "--wheel", "--out-dir", str(out), str(PACKAGE_ROOT)],
        check=True,
        capture_output=True,
        text=True,
    )
    built = list(out.glob("*.whl"))
    assert len(built) == 1, built
    return str(built[0])


def _run_isolated(
    wheel: str,
    code: str,
    *,
    extras: list[str] | None = None,
    pins: list[str] | None = None,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess:
    """Run ``code`` against the built wheel in a fresh environment.

    ``--isolated --no-project`` keeps the repo's own virtualenv, lockfile, and
    settings out of it, so what runs is the wheel and its declared dependencies
    and nothing else. That isolation is the whole point: without it the dev
    environment would satisfy imports the wheel never declared.

    ``pins`` adds extra requirements to the resolve, which is how a test can hold
    a declared dependency at its floor instead of taking whatever the resolver
    would otherwise pick (always the newest release, so always the version least
    likely to expose a stale lower bound).
    """

    spec = f"exmergo-dex-core[{','.join(extras)}] @ {wheel}" if extras else wheel
    withs = [
        arg for requirement in [spec, *(pins or [])] for arg in ("--with", requirement)
    ]
    return subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            *withs,
            "python",
            "-c",
            code,
        ],
        capture_output=True,
        text=True,
        cwd=str(cwd or PACKAGE_ROOT.parent),
    )


def _project_metadata() -> dict:
    """The `[project]` table as declared, so a test asserts against the numbers and
    names the wheel actually ships rather than copies that can drift from them."""

    import tomllib

    parsed = tomllib.loads(
        (PACKAGE_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )
    return parsed["project"]


def _declared_sqlglot_floor() -> str:
    """The floor from the one place sqlglot is pinned, the `[sql]` extra.

    Also asserts the pin is bounded at both ends. The ceiling is not decoration:
    the firewall matches sqlglot expression classes by name at module scope, so an
    open upper bound means a future major can break every new install on something
    no test here could have seen. If this assertion ever fails, read the `[sql]`
    comment in pyproject.toml before deleting it.
    """

    extras = _project_metadata()["optional-dependencies"]
    pins = [d for d in extras["sql"] if d.startswith("sqlglot")]
    assert len(pins) == 1, f"expected exactly one sqlglot pin in [sql], got {pins}"
    floor, _, ceiling = pins[0].removeprefix("sqlglot>=").partition(",")
    assert floor and ceiling.startswith("<"), (
        f"expected a floor and a ceiling, got {pins[0]}"
    )
    return floor


def test_a_bare_install_imports_and_exposes_the_api(wheel: str):
    """No extras at all. The connector clients live behind extras, so an
    `__init__` that imported them eagerly would fail here while every other test
    in this suite passed."""

    done = _run_isolated(
        wheel,
        "import exmergo_dex_core as dex;"
        """print(
            dex.DexEngine.__name__, dex.DexConfig.__name__, dex.MemoryStore.__name__
        );"""
        "print(dex.__version__)",
    )
    assert done.returncode == 0, done.stderr
    assert "DexEngine DexConfig MemoryStore" in done.stdout


def test_importing_the_package_pulls_in_no_connector_client(wheel: str):
    """Import stays cheap and extra-free. The CLI runs as a fresh subprocess per
    command, so anything imported at package level is latency on every call."""

    done = _run_isolated(
        wheel,
        "import sys;"
        "before={m.split('.')[0] for m in sys.modules};"
        "import exmergo_dex_core;"
        "clients={'google','snowflake','databricks','psycopg','redshift_connector',"
        "'clickhouse_connect','trino','duckdb','sqlglot','sklearn','httpx',"
        "'metricflow'};"
        "print(sorted(({m.split('.')[0] for m in sys.modules} - before) & clients))",
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def test_an_install_that_cannot_parse_sql_refuses_and_names_the_fix(wheel: str):
    """A guarded command on an install with no connector extra must refuse with the
    install to run, not die on an import.

    Absent the dialect engine dex cannot promise a query is read-only, so refusing
    is the only safe answer and there is deliberately no weaker fallback. What is
    tested here is that the refusal is *usable*: the earlier failure surfaced as
    `No module named 'sqlglot'` inside an error envelope, which reads as a broken
    environment rather than a missing extra, and cost a consumer a day of
    diagnosis. The message has to name the extra instead.
    """

    import json

    done = _run_isolated(
        wheel, "from exmergo_dex_core.cli import main;main(['explore', 'inventory'])"
    )
    envelope = json.loads(done.stdout)
    assert envelope["status"] == "error", done.stdout
    message = envelope["errors"][0]
    assert "sqlglot" in message and "exmergo-dex-core[duckdb]" in message, message
    assert "No module named" not in message, (
        f"the refusal must name the extra, not the missing module: {message}"
    )
    # #170: classifying *why* the refusal happened must not itself import
    # something this bare install lacks (a prior bug: reason_for's own
    # lazy imports of connector-extra-dependent modules crashed the process
    # instead of degrading, so the envelope above never got printed at all).
    assert envelope["reason"] == "prerequisite", envelope

    # And the guard is reached before anything is opened or priced, so asking is
    # free: `ensure_available` must not need the thing whose absence it reports.
    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.guards.dialect import ensure_available,"
        " DialectDependencyError;"
        "\ntry: ensure_available(); print('unexpectedly available')"
        "\nexcept DialectDependencyError: print('refused cleanly')",
    )
    assert done.returncode == 0, done.stderr
    assert "refused cleanly" in done.stdout


def test_the_declared_sqlglot_floor_is_high_enough_for_the_guards(wheel: str):
    """Installed at exactly the declared floor, the guards must import.

    The firewall's unnest allowlist names sqlglot expression classes at module
    scope, so a floor below the release that introduced one of them turns into an
    `AttributeError` on import for any user whose resolver picks an older sqlglot.
    A `>=` bound that the code has outgrown is the same bug as an undeclared
    dependency, and neither shows up when tests run against the newest release.

    The companion risk, a *ceiling* the code has outgrown, cannot be tested here
    because the breaking release does not exist yet. The `sqlglot-canary` CI job
    covers that direction by running the guards against the newest sqlglot.

    `[sql]` and what `[duckdb]` installs of its own, not `[duckdb]` itself: that
    brings Dagster (#1897), whose dagster-dbt floors sqlglot at 29, so a
    connector install never resolves this floor. The guards still declare it.
    """

    done = _run_isolated(
        wheel,
        "import sqlglot;"
        "from exmergo_dex_core.guards import query_firewall, sql_guard;"
        "import exmergo_dex_core.explore.commands, exmergo_dex_core.maintain.drift;"
        "print(sqlglot.__version__)",
        extras=["sql"],
        pins=[
            f"sqlglot=={_declared_sqlglot_floor()}",
            *(
                r
                for r in _project_metadata()["optional-dependencies"]["duckdb"]
                if not r.startswith("exmergo-dex-core[")
            ),
        ],
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip().startswith(_declared_sqlglot_floor())


def test_the_hosted_semantic_backend_needs_only_its_own_extra(wheel: str):
    """`[semantic-api]` is the whole install for a pure-remote user: dbt Cloud owns
    the warehouse connection and executes server-side, so there is no local
    project, no warehouse client, no dbt-core, and no SQL for dex to parse.

    The first assertion is that sqlglot is genuinely absent. Without it the rest of
    this test passes for the wrong reason the moment anything puts a dialect engine
    back in this environment, which is exactly the regression that shipped once
    already.
    """

    import json

    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.explore.semantic.hosted import HostedDbtCloudBackend;"
        "\ntry: import sqlglot; raise SystemExit('sqlglot must not be installed here')"
        "\nexcept ImportError: pass"
        "\nprint(HostedDbtCloudBackend.__name__)",
        extras=["semantic-api"],
    )
    assert done.returncode == 0, done.stderr
    assert "HostedDbtCloudBackend" in done.stdout

    # Both entry points, because they route differently: the CLI through its own
    # dispatch, the library through DexEngine. Each must reach the backend and come
    # back with the real refusal (coordinates it cannot invent), never an
    # ImportError for something this extra does not name.
    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.cli import main;main(['explore', 'semantic', '--api'])",
        extras=["semantic-api"],
    )
    envelope = json.loads(done.stdout)
    assert envelope["status"] == "error", done.stdout
    assert "environment id" in envelope["errors"][0]

    done = _run_isolated(
        wheel,
        "from exmergo_dex_core import DexEngine, DexConfig;"
        "from exmergo_dex_core.explore.semantic import SemanticBackendError;"
        "eng = DexEngine(config=DexConfig(connector='duckdb'));"
        "\ntry: eng.semantic_list(api=True); print('unexpectedly succeeded')"
        "\nexcept SemanticBackendError as exc: print('refused:', exc)",
        extras=["semantic-api"],
    )
    assert done.returncode == 0, done.stderr
    assert "environment id" in done.stdout, done.stdout

    # `query`, not just `list`. The two share a command module but not a code
    # path: query normalizes the intent and routes through a second function, and
    # every assertion above stops at discovery, so a parser import added to the
    # query path would not have been caught here. Same refusal (coordinates this
    # install cannot invent), reached with the name lists in their comma form so
    # the normalization is proven reachable where no dialect engine exists.
    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.cli import main;"
        "from exmergo_dex_core.explore.semantic import SemanticQuery;"
        "\nassert SemanticQuery(metrics=['a,b'], group_by=['c,d']).group_by == "
        "['c', 'd']"
        "\nmain(['explore', 'semantic', 'query', '--metric', 'sessions,queries',"
        " '--group-by', 'user__pricing_tier,metric_time', '--api'])",
        extras=["semantic-api"],
    )
    envelope = json.loads(done.stdout)
    assert envelope["status"] == "error", done.stdout
    assert "environment id" in envelope["errors"][0], done.stdout


def test_the_all_extra_installs_every_optional_capability(wheel: str):
    """`[all]` has to mean all of them, and they have to co-resolve.

    Two failure modes, one test, because either one alone makes the promise false.
    The extra self-references the others rather than restating their requirement
    lists, which keeps each client list defined once but makes the reference list
    the part that silently rots: an extra added later is simply absent from `[all]`
    and nothing complains. It named only the six connectors for exactly that
    reason, leaving both semantic backends and clustering out of an install
    documented as everything. Then, because this is the only install that puts six
    dbt adapters and MetricFlow in one environment, it is also the only place a
    version conflict between them can surface at all.

    `dev` and the four `*-conformance` extras are excluded deliberately:
    contributor tooling, not capabilities. They carry a test runner for people
    implementing a storage backend, a project format, or a semantic backend, or
    checking values-free mode, and nobody installing "everything dex can do"
    wants pytest.
    """

    extras = _project_metadata()["optional-dependencies"]
    assert len(extras["all"]) == 1, f"[all] should be one self-reference: {extras}"
    referenced = set(
        extras["all"][0].removeprefix("exmergo-dex-core[").removesuffix("]").split(",")
    )
    tooling = {
        "all",
        "dev",
        "storage-conformance",
        "project-conformance",
        "semantic-conformance",
        "values-free-conformance",
    }
    assert referenced == set(extras) - tooling, (
        f"[all] does not cover {sorted(set(extras) - tooling - referenced)}"
    )

    # Every client the extras exist to deliver, plus each dbt adapter, since a
    # co-resolution that installs but cannot import an adapter is still broken.
    done = _run_isolated(
        wheel,
        "import duckdb, google.cloud.bigquery, snowflake.connector, psycopg;"
        "import redshift_connector, databricks.sql, sklearn, httpx, metricflow;"
        "import clickhouse_connect, trino;"
        "import sqlglot, slayer.core.models;"
        "import dbt.adapters.duckdb, dbt.adapters.bigquery, dbt.adapters.snowflake;"
        "import dbt.adapters.postgres, dbt.adapters.redshift, dbt.adapters.databricks;"
        "import dbt.adapters.clickhouse, dbt.adapters.trino;"
        "from exmergo_dex_core.explore.semantic.hosted import HostedDbtCloudBackend;"
        "from exmergo_dex_core.explore.semantic.local import LocalMetricFlowBackend;"
        # The MetricFlow modules dex actually calls, and the schema validators:
        # `import metricflow` alone succeeds where the engine cannot load, and
        # validators that fail to import degrade semantic authoring to a
        # structural check rather than raising.
        "from metricflow.engine.metricflow_engine import MetricFlowEngine;"
        "from metricflow_semantics.model.semantic_manifest_lookup import"
        " SemanticManifestLookup;"
        "from exmergo_dex_core.transform.semantic import _metricflow_validators;"
        "assert _metricflow_validators() is not None,"
        " 'MetricFlow schemas did not import';"
        # The Dagster runtime, the package that may import it, and the beta API
        # the floors are pinned for (#1718).
        "import dagster, dagster_dbt, dagster_dg_cli, dagster_graphql;"
        "import dagster_webserver;"
        "import exmergo_dex_core.dagster;"
        "assert callable(dagster.AutomationCondition.any_downstream_conditions);"
        "print('every capability imported')",
        extras=["all"],
    )
    assert done.returncode == 0, done.stderr
    assert "every capability imported" in done.stdout


def test_the_local_semantic_read_view_needs_no_connector_extra(wheel: str):
    """`explore semantic list --local` is a read of the compiled manifest, so it is
    documented as needing no extra, and it has to actually hold.

    It shares a command module with the hosted backend for that reason. Reaching it
    must produce the refusal that belongs to the missing *project* (there is no
    manifest in a temp directory), not a refusal about a missing dialect engine or
    connector client, which is what a shared module with the rest of explore would
    have produced.
    """

    import json

    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.cli import main;"
        "main(['explore', 'semantic', '--local'])",
    )
    envelope = json.loads(done.stdout)
    assert envelope["status"] == "error", done.stdout
    message = envelope["errors"][0]
    assert "sqlglot" not in message and "No module named" not in message, message


def test_the_quickstart_example_runs_against_the_installed_package(wheel: str):
    """The documented example, run as a consumer runs it.

    Testing the example rather than a copy of it means the example cannot rot:
    it is executable documentation, and a change that breaks the usage we
    publish fails here.
    """

    done = _run_isolated(
        wheel, QUICKSTART.read_text(encoding="utf-8"), extras=["duckdb"]
    )
    assert done.returncode == 0, done.stderr

    out = done.stdout
    # The flow really ran: the generator, a map, the findings, the PII flag, a
    # query. The counts are the ones the READMEs quote, so a drift in the seeded
    # data fails here too, against a real wheel rather than the source tree.
    assert "generated 29512 rows across 7 tables" in out
    assert "mapped 7 objects, 5 relationship(s)" in out
    assert "order_item_id is not unique" in out
    assert "PII: shop.main.customers.email is email (confidence 0.95)" in out
    # Exact cells, which is only stable because the example's query orders its
    # groups. A bare GROUP BY returns them in whatever order the hash aggregate
    # produced, so this assertion used to fail roughly one run in fifty.
    assert "[['cancelled', 996], ['delivered', 968], ['paid', 1044]" in out
    assert "refused, as designed" in out
    # PII stayed flagged and never surfaced, all the way out to stdout.
    assert "@example.com" not in out
    # And the default store wrote nothing beside the warehouse.
    assert "files in the workspace: ['shop.duckdb']" in out


def test_the_first_run_on_ramp_works_on_a_clean_install(wheel: str, tmp_path: Path):
    """The claim the README makes, made against a real wheel.

    A stranger installs one extra, runs one command, and the next one works with
    no flags, no credentials, and no network. Every part of that is a packaging
    claim as much as an engine one, which is why it is asserted here: the demo
    has to be inside the wheel, reachable from the console script, and satisfied
    by `[duckdb]` alone.

    Both commands run in one isolated interpreter rather than two. Building the
    environment is what this file pays for, and doing it twice buys nothing here:
    what is under test is that `[duckdb]` alone satisfies the on-ramp, not that
    the two commands are separate processes, which every other suite already
    covers by calling `main` repeatedly.
    """

    import json

    done = _run_isolated(
        wheel,
        "import json;from exmergo_dex_core.cli import main;"
        "main(['demo']);main(['explore', 'map'])",
        extras=["duckdb"],
        cwd=tmp_path,
    )
    assert done.returncode == 0, done.stderr

    created, mapped = (json.loads(line) for line in done.stdout.splitlines())
    assert created["status"] == "ok"
    # The warehouse, its config, and the small dbt project whose seeded builds
    # hold the incident (#1477), with the semantic layer that reads its column
    # (#1478), under demo_project/ so `analytics/` stays free for the user's
    # own `dex transform init analytics`.
    assert created["data"]["created"] == [
        "dex_demo.duckdb",
        ".dex/config.yml",
        "demo_project/dbt/dbt_project.yml",
        "demo_project/dbt/packages.yml",
        "demo_project/dbt/profiles.yml",
        "demo_project/dbt/models/staging/_sources.yml",
        "demo_project/dbt/models/staging/_staging.yml",
        "demo_project/dbt/models/staging/stg_shipments.yml",
        "demo_project/dbt/macros/dex_freshness.sql",
        "demo_project/dbt/models/staging/stg_orders.sql",
        "demo_project/dbt/models/staging/stg_order_items.sql",
        "demo_project/dbt/models/staging/stg_shipments.sql",
        "demo_project/dbt/models/semantic/metricflow_time_spine.sql",
        "demo_project/dbt/models/semantic/_semantic.yml",
        "demo_project/dbt/models/marts/fct_landed_shipments.sql",
        "demo_project/dbt/models/marts/fct_landed_shipments.yml",
        "demo_project/dbt/dbt_packages/elementary/dbt_project.yml",
        "demo_project/dbt/target/manifest.json",
        "demo_project/dbt/target/run_results.json",
        "demo_project/dbt/target/semantic_manifest.json",
        # The orchestration project (#1741), written on `[duckdb]` alone.
        "demo_project/orchestration/pyproject.toml",
        "demo_project/orchestration/src/dex_demo/__init__.py",
        "demo_project/orchestration/src/dex_demo/definitions.py",
        "demo_project/orchestration/src/dex_demo/defs/__init__.py",
        "demo_project/orchestration/src/dex_demo/defs/analytics/defs.yaml",
        "demo_project/orchestration/profiles.yml",
        "demo_project/orchestration/dex_schedule.yml",
        "demo_project/dagster_home/dagster.yaml",
    ]
    # `[duckdb]` brings Dagster (#1897), so the tour names no install, and the
    # line that starts it names the environment Dex runs in.
    # tests/orchestration/test_demo_installed.py runs that line.
    commands = [step["command"] for step in created["data"]["next_steps"]]
    assert not [c for c in commands if " install " in c], commands
    (dg_dev,) = [c for c in commands if " dev --target-path " in c]
    path, home, dg = shlex.split(dg_dev)[:3]
    assert path.startswith("PATH=") and path.endswith(":$PATH")
    assert home.startswith("DAGSTER_HOME=")
    assert path == f"PATH={Path(dg).parent}:$PATH"
    assert Path(dg).name == "dg"
    # The shop's 29,512 rows, the loader's 168 shipments, and the 48 the seeded
    # history puts in Elementary's 4 tables.
    assert created["data"]["row_count"] == 29512 + 168 + 48
    # The second command found the config the first one wrote, with no flags.
    # It counts Elementary's 4 tables and ranks none of them, so the shop's
    # 7 and the shipments are the tour and their personal data is all it flags.
    assert mapped["status"] == "ok"
    assert mapped["data"]["object_count"] == 12
    assert mapped["data"]["excluded"]["count"] == 4
    assert mapped["data"]["pii_column_count"] == 6


def test_control_flow_compilation_runs_from_the_installed_wheel(
    wheel: str, tmp_path: Path
):
    """The compiler child and its dbt/agate dependencies must ship in [duckdb]."""

    done = _run_isolated(
        wheel,
        r'''
import contextlib
import io
import json
from pathlib import Path
from exmergo_dex_core.cli import main

def run(*args):
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        rc = main(list(args))
    envelope = json.loads(output.getvalue())
    assert rc == 0, envelope
    return envelope["data"]

run("demo")
run("explore", "map")
run("transform", "init", "analytics")
sql = """{% if execute %}
{% set counts = run_query('select count(*) as n from orders') %}
{% else %}{% set counts = none %}{% endif %}
{% for i in [1, 2] %}
select {{ i }} as id, {% if execute %}{{ counts.rows[0][0] }}{% else %}0{% endif %} as n
{% if not loop.last %} union all {% endif %}
{% endfor %}
"""
Path("edits.json").write_text(json.dumps({"edits": [{
    "path": "models/control_flow.sql", "kind": "model_sql", "content": sql,
}]}))
planned = run("transform", "plan", "installed compiler", "--edits-file", "edits.json")
run("transform", "apply", planned["plan_id"])
assert Path("analytics/models/control_flow.sql").read_text() == sql
built = run("transform", "build", "--target", "dev")
assert built["outcome"] == "validated", built
''',
        extras=["duckdb"],
        cwd=tmp_path,
    )
    assert done.returncode == 0, done.stdout + done.stderr


def test_the_installed_console_script_speaks_the_command_contract(wheel: str):
    """`dex` is a console script the wheel declares, and every agent wrapper
    invokes it expecting exactly one JSON envelope on stdout and nothing else.

    `procedure` returns the packaged agent instructions without needing a
    warehouse, a config, or a credential.
    """

    import json

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            wheel,
            "dex",
            "procedure",
        ],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.count("\n") == 1, "exactly one line on stdout"
    envelope = json.loads(done.stdout)
    assert envelope["status"] == "ok"
    assert envelope["data"]["text"].startswith("## Procedure")
    assert envelope["data"]["digest"]


def test_the_wheel_ships_the_typed_marker(wheel: str):
    """`py.typed` is what makes the storage protocol checkable by anyone else.

    The seam is enforced entirely by structural typing: a backend "implements"
    `Store` by having the right methods with the right signatures, and nothing at
    runtime re-checks that. Without this marker a downstream type checker treats
    the whole package as untyped and silently verifies nothing, so an implementer
    gets no signal at all until something fails in production.
    """

    import zipfile

    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
    assert "exmergo_dex_core/py.typed" in names, (
        "py.typed is not in the wheel, so the storage seam is unverifiable "
        f"downstream: {sorted(n for n in names if n.count('/') <= 1)[:15]}"
    )


def test_the_wheel_ships_the_host_conformance_vectors(wheel: str):
    """The fixtures have to travel with the reader that validates them.

    A host installs the package and gets `verify_plan_document`; without the
    vectors beside it, it has the reader and nothing concrete to prove its own
    integration against, which is the whole point of shipping them.
    """

    import zipfile

    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
    vectors = [n for n in names if n.startswith("exmergo_dex_core/host/vectors/")]
    assert vectors, (
        "no host conformance vectors in the wheel, so a consumer that installs "
        "the package has the reader and none of the fixtures"
    )
    assert any(n.endswith("plan-valid.json") for n in vectors), sorted(vectors)[:10]
    assert sum("/subset-" in n for n in vectors) >= 27


def test_the_wheel_ships_the_agent_procedure(wheel: str):
    """`dex procedure` reads its text from package data (#502). A wheel without
    it would answer every agent with a FileNotFoundError, and the PyPI install
    is exactly the surface that has no SKILL.md to fall back on."""

    import zipfile

    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
    assert "exmergo_dex_core/procedure/procedure.md" in names


def test_the_host_boundary_is_reachable_on_a_bare_install(wheel: str):
    """The offline half of the lifecycle runs where there is no connector extra.

    A disposable checkout with no warehouse client still has to verify and apply
    a plan document, which is the one thing it exists to do.
    """

    code = """
from exmergo_dex_core.host import (
    conformance_vectors,
    verify_plan_document,
    PlanDigestMismatchError,
)

vectors = {v["name"]: v for v in conformance_vectors()}
plan = verify_plan_document(vectors["plan-valid"]["payload"])
assert plan.digest == vectors["plan-valid"]["expect"]["digest"]

try:
    verify_plan_document(vectors["plan-tampered-content"]["payload"])
except PlanDigestMismatchError:
    pass
else:
    raise AssertionError("a tampered document verified")
print("ok")
"""
    done = _run_isolated(wheel, code)
    assert done.returncode == 0, done.stderr
    assert "ok" in done.stdout


# A full-tier backend, and a durable one: two instances built from the same key
# share state, with nothing anywhere resetting it. Both properties are deliberate
# and both were once absent, which is how a released version shipped a suite that
# no full-tier or hosted implementer could get green.
OUTSIDE_FULL_BACKEND = '''
import json
import threading

from exmergo_dex_core.cache import DexCache
from exmergo_dex_core.storage import (
    Document,
    SpendLock,
    Store,
    StoreContext,
    spend_total,
)
from exmergo_dex_core.storage.conformance import (
    SpendLockContract,
    StoreContract,
    StoreFactoryContract,
)
from exmergo_dex_core.transform.plans import PlanNotFoundError, TransformPlan


class TinyStore:
    """A full `Store` backend written against the published protocol and nothing
    else, keyed by tenant and durable: state lives in a process-wide registry, so
    two instances built from one key see the same documents. That is what a hosted
    backend does between requests, and nothing here resets it."""

    # A plain string: a backend needs no import from dex to declare its reach.
    # The spend lock below is a threading lock, so it reaches this process.
    lock_scope = "process"

    _state: dict = {}

    _locks: dict = {}
    _locks_guard = threading.Lock()

    def __init__(self, key):
        self.key = key
        self._docs = self._state.setdefault(key, {})

    def spend_lock(self, *, timeout=30.0):
        # Per key, not per backend: two tenants must not wait on each other. A
        # single module-level lock passes the exclusion assertions and quietly
        # serializes every tenant in the deployment.
        with self._locks_guard:
            lock = self._locks.setdefault(self.key, threading.RLock())
        return lock

    def load_cache(self):
        raw = self._docs.get("cache")
        return None if raw is None else DexCache.model_validate_json(raw)

    def save_cache(self, cache, *, now=None):
        if now is not None:
            cache.provenance.updated_at = now.isoformat()
        self._docs["cache"] = cache.model_dump_json()
        return self.locator(Document.CACHE)

    def load_snapshot(self):
        from exmergo_dex_core.maintain.snapshot import Snapshot

        raw = self._docs.get("snapshot")
        return None if raw is None else Snapshot.model_validate_json(raw)

    def save_snapshot(self, snapshot):
        self._docs["snapshot"] = snapshot.model_dump_json()
        return self.locator(Document.SNAPSHOT)

    def load_drift(self):
        from exmergo_dex_core.maintain.drift import DriftReport

        raw = self._docs.get("drift")
        return None if raw is None else DriftReport.model_validate_json(raw)

    def save_drift(self, report):
        self._docs["drift"] = report.model_dump_json()
        return self.locator(Document.DRIFT)

    def append_query_log(self, entry):
        self._docs.setdefault("q", []).append(json.dumps(entry))

    def append_spend_log(self, entry):
        self._docs.setdefault("s", []).append(json.dumps(entry))

    def spend_since(self, cutoff_iso, *, field="billed_bytes", connector=None):
        entries = [json.loads(r) for r in self._docs.setdefault("s", [])]
        return spend_total(entries, cutoff_iso, field=field, connector=connector)

    def _plans(self):
        return self._docs.setdefault("plans", {})

    def save_plan(self, plan):
        self._plans()[plan.plan_id] = plan.model_dump_json()
        return self.plan_locator(plan.plan_id)

    def load_plan(self, plan_id):
        raw = self._plans().get(plan_id)
        if raw is None:
            raise PlanNotFoundError("no plan " + plan_id + " for " + self.key)
        return TransformPlan.model_validate_json(raw)

    def list_plans(self):
        plans = [TransformPlan.model_validate_json(r) for r in self._plans().values()]
        return sorted(plans, key=lambda p: p.created_at, reverse=True)

    def latest_plan(self, kind=None):
        candidates = [
            p
            for p in self.list_plans()
            if p.applied_at is None
            and (kind is None or all(e.kind is kind for e in p.edits))
        ]
        return max(candidates, key=lambda p: p.created_at, default=None)

    def locator(self, document):
        return "tiny://" + self.key + "/" + document.value

    def plan_locator(self, plan_id):
        return "tiny://" + self.key + "/plans/" + plan_id


def tiny_store_factory(context):
    """How this backend would be named in configuration: keyed by its own
    coordinate, with no repo root anywhere."""

    tenant = context.options.get("tenant")
    if not tenant:
        raise ValueError("this backend needs cache.options.tenant")
    return TinyStore(tenant)


def test_the_published_protocol_is_satisfied():
    assert isinstance(TinyStore("k"), Store)
    assert isinstance(TinyStore("k"), SpendLock)


class TestTinyStore(SpendLockContract, StoreContract):
    def make_store(self, key):
        return TinyStore(key)


class TestTinyStoreConstruction(StoreFactoryContract, StoreContract):
    """The whole contract, run through the construction seam from outside."""

    tier = Store

    def build(self, context):
        return tiny_store_factory(context)

    def context_for(self, key):
        return StoreContext(options={"tenant": key})
'''


# The narrow tier as its own file, because the point of the run below is an
# environment with no dialect engine in it: a module importing the plan model at
# top level, as the full-tier backend legitimately does, would not even collect
# there. This is what an explore-only implementer actually writes.
OUTSIDE_EXPLORE_BACKEND = '''
import json

from exmergo_dex_core.cache import DexCache
from exmergo_dex_core.storage import Document, ExploreStore, Store, spend_total
from exmergo_dex_core.storage.conformance import ExploreStoreContract


class TinyExploreStore:
    """The narrow tier, written from `ExploreStore` alone, and durable per key."""

    # No spend lock, so the cumulative ceiling is advisory here, and it says so.
    lock_scope = "none"

    _state: dict = {}

    def __init__(self, key):
        self.key = key
        self._docs = self._state.setdefault(key, {})

    def load_cache(self):
        raw = self._docs.get("cache")
        return None if raw is None else DexCache.model_validate_json(raw)

    def save_cache(self, cache, *, now=None):
        if now is not None:
            cache.provenance.updated_at = now.isoformat()
        self._docs["cache"] = cache.model_dump_json()
        return self.locator(Document.CACHE)

    def append_query_log(self, entry):
        self._docs.setdefault("q", []).append(json.dumps(entry))

    def append_spend_log(self, entry):
        self._docs.setdefault("s", []).append(json.dumps(entry))

    def spend_since(self, cutoff_iso, *, field="billed_bytes", connector=None):
        entries = [json.loads(r) for r in self._docs.setdefault("s", [])]
        return spend_total(entries, cutoff_iso, field=field, connector=connector)

    def locator(self, document):
        return "tiny-explore://" + self.key + "/" + document.value


def test_the_narrow_tier_is_complete_not_partial():
    assert isinstance(TinyExploreStore("k"), ExploreStore)
    assert not isinstance(TinyExploreStore("k"), Store)


class TestTinyExploreStore(ExploreStoreContract):
    def make_store(self, key):
        return TinyExploreStore(key)
'''


def test_a_backend_outside_the_distribution_passes_the_shipped_contract(
    wheel: str, tmp_path: Path
):
    """A storage backend implemented by someone who cannot see this source tree.

    Everything else about the storage contract is tested from inside this repo,
    against backends written by the same person as the protocol, importing from a
    source tree. None of that shows whether anyone else can do it. So: build the
    wheel, install it somewhere isolated from this repo, write a backend there
    against the published protocol alone, and run the conformance suite dex ships
    at that backend.

    That covers construction as well as behavior, and it has to: a construction
    contract that only works from inside this repo has not been tested. The
    backend defined there is built the way configuration would build it, through a
    factory and a `StoreContext` carrying no repo root at all.

    It is the **full** tier, and durable, because the two ways this has actually
    broken both needed exactly that to show up. The plan assertions reach the
    dialect engine, so an extra shipping only pytest failed all ten of them; and a
    backend that shares state per key inherits the previous assertion's writes
    unless the suite hands out a fresh key each time. An explore-tier backend that
    resets itself, which is what this test used to define, demonstrates neither.

    If this passes, an outside contributor can implement a storage backend from
    what is published, which is the entire point of publishing it. If it fails,
    they cannot, whatever the in-repo tests say.
    """

    suite = tmp_path / "test_outside_backend.py"
    suite.write_text(OUTSIDE_FULL_BACKEND.lstrip(), encoding="utf-8")

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            f"exmergo-dex-core[storage-conformance] @ {wheel}",
            "pytest",
            "-q",
            str(suite),
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "passed" in done.stdout


def test_the_explore_tier_contract_runs_with_no_dialect_engine(
    wheel: str, tmp_path: Path
):
    """The narrow tier, in an environment that cannot parse SQL.

    `[storage-conformance]` brings the dialect engine because the plan assertions
    need it, and that is what makes this test necessary rather than redundant: with
    the extra installed, nothing else would notice if `a_plan` stopped importing
    lazily and every explore-tier implementer suddenly needed sqlglot to run a suite
    that never touches a plan. So this installs the bare wheel plus a test runner,
    nothing more, and runs an explore-tier backend against it.

    The first assertion is that sqlglot is genuinely absent, for the same reason the
    hosted-semantic test makes it: without it the rest of this passes for the wrong
    reason the moment anything puts a dialect engine back in the environment.
    """

    suite = tmp_path / "test_outside_explore_backend.py"
    suite.write_text(OUTSIDE_EXPLORE_BACKEND.lstrip(), encoding="utf-8")
    spec = f"exmergo-dex-core @ {wheel}"

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            spec,
            "--with",
            "pytest>=8",
            "python",
            "-c",
            "\ntry: import sqlglot; raise SystemExit('sqlglot must not be here')"
            "\nexcept ImportError: print('absent')",
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "absent" in done.stdout

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            spec,
            "--with",
            "pytest>=8",
            "pytest",
            "-q",
            str(suite),
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "passed" in done.stdout


# A whole distribution, because an entry point only exists once something is
# installed: a source tree cannot register one, so this is the only way to test
# the registration path honestly.
PLUGIN_PYPROJECT = """
[project]
name = "dex-acme-store"
version = "0.1.0"
requires-python = ">=3.11"

[project.entry-points."exmergo_dex_core.stores"]
acme = "dex_acme_store:acme_store"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
only-include = ["src/dex_acme_store.py"]
sources = ["src"]
"""

PLUGIN_MODULE = '''
"""A storage backend published as its own package, selectable by short name."""

import json

from exmergo_dex_core.cache import DexCache
from exmergo_dex_core.storage import Document, spend_total


class AcmeStore:
    _state: dict = {}

    def __init__(self, tenant):
        self.tenant = tenant
        self._docs = self._state.setdefault(tenant, {})

    def load_cache(self):
        raw = self._docs.get("cache")
        return None if raw is None else DexCache.model_validate_json(raw)

    def save_cache(self, cache, *, now=None):
        if now is not None:
            cache.provenance.updated_at = now.isoformat()
        self._docs["cache"] = cache.model_dump_json()
        return self.locator(Document.CACHE)

    def append_query_log(self, entry):
        self._docs.setdefault("q", []).append(json.dumps(entry))

    def append_spend_log(self, entry):
        self._docs.setdefault("s", []).append(json.dumps(entry))

    def spend_since(self, cutoff_iso, *, field="billed_bytes", connector=None):
        entries = [json.loads(r) for r in self._docs.setdefault("s", [])]
        return spend_total(entries, cutoff_iso, field=field, connector=connector)

    def locator(self, document):
        return "acme://" + self.tenant + "/" + document.value


def acme_store(context):
    tenant = context.options.get("tenant")
    if not tenant:
        raise ValueError("this backend needs cache.options.tenant")
    return AcmeStore(str(tenant))
'''


def test_an_entry_point_registration_selects_a_backend_dex_does_not_ship(
    wheel: str, tmp_path: Path
):
    """The registration path, proved against two installed distributions.

    A dotted path needs no packaging and is tested from the source tree. An entry
    point cannot be: the group is metadata a *built and installed* distribution
    carries, so a test that fakes it proves only that the code reads what the test
    handed it. This builds a second wheel that registers `acme` under
    `exmergo_dex_core.stores`, installs it beside dex with no access to this repo,
    and selects the backend by that short name.
    """

    plugin = tmp_path / "plugin"
    (plugin / "src").mkdir(parents=True)
    (plugin / "pyproject.toml").write_text(PLUGIN_PYPROJECT.lstrip(), encoding="utf-8")
    (plugin / "src" / "dex_acme_store.py").write_text(
        PLUGIN_MODULE.lstrip(), encoding="utf-8"
    )

    out = tmp_path / "dist"
    subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [_uv(), "build", "--wheel", "--out-dir", str(out), str(plugin)],
        check=True,
        capture_output=True,
        text=True,
    )
    built = list(out.glob("*.whl"))
    assert len(built) == 1, built

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            wheel,
            "--with",
            str(built[0]),
            "python",
            "-c",
            "from exmergo_dex_core.storage import build_store, StoreContext, Document;"
            'store = build_store("acme", StoreContext(options={"tenant": "acme-inc"}));'
            'print("resolved", type(store).__name__, store.locator(Document.CACHE))',
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "resolved AcmeStore acme://acme-inc/cache" in done.stdout


# --- the project seam, from outside the distribution --------------------------

OUTSIDE_PROJECT_FORMAT = '''
"""A project format written against the published wheel alone.

Deliberately pathless: no repository, no directory, no file per declaration, so
nothing here can accidentally depend on the shipped dbt format's shape. It reaches
tier 2 and declines tier 3, which is the answer a reduction of a running graph is
supposed to be able to give.
"""

from exmergo_dex_core.adapters.conformance import (
    MaintainProjectContract,
    ProjectFactoryContract,
)
from exmergo_dex_core.adapters.project import (
    EditableProject,
    MaintainProject,
    ProjectContext,
)
from exmergo_dex_core.dbt_project import ProjectDefinitions
from exmergo_dex_core.maintain.snapshot import (
    SemanticLayer,
    SourceTable,
    TransformLayer,
)

NOTE = "definitions live in a graph, so no file backs one"


class TinyGraphProject:
    name = "tiny_graph"

    def __init__(self, models):
        self._models = list(models)

    def definitions(self):
        return ProjectDefinitions(
            present=True, built_relation_names=sorted(self._models), notes=[NOTE]
        )

    def transform_layer(self):
        return TransformLayer(
            models=sorted(self._models),
            sources=[SourceTable(source_name="raw", table="events")],
            notes=[NOTE],
        )

    def semantic_layer(self):
        return SemanticLayer(notes=[NOTE])


def tiny_graph(context):
    unknown = set(context.options) - {"models"}
    if unknown:
        raise ValueError("unknown options: " + ", ".join(sorted(unknown)))
    return TinyGraphProject(context.options.get("models", []))


def test_declining_the_write_tier_is_a_complete_answer():
    project = tiny_graph(ProjectContext())
    assert isinstance(project, MaintainProject)
    assert not isinstance(project, EditableProject)


class TestTinyGraphProject(ProjectFactoryContract, MaintainProjectContract):
    tier = MaintainProject

    def build(self, context):
        return tiny_graph(context)

    def empty_context(self):
        return ProjectContext(options={"models": []})
'''


def test_a_project_format_outside_the_distribution_passes_the_shipped_contract(
    wheel: str, tmp_path: Path
):
    """A project format implemented by someone who cannot see this source tree.

    The same argument the storage version makes, and it lands harder here: the
    only format in this repository is dbt, so every in-repo assertion about the
    seam is written by the author of the protocol against the format the protocol
    was shaped around. This builds the wheel, installs it with no access to the
    repo, writes a format against the published names alone, and runs the shipped
    contract, construction half included.
    """

    suite = tmp_path / "test_outside_project_format.py"
    suite.write_text(OUTSIDE_PROJECT_FORMAT.lstrip(), encoding="utf-8")
    spec = f"exmergo-dex-core[project-conformance] @ {wheel}"

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            spec,
            "pytest",
            "-q",
            str(suite),
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "passed" in done.stdout


def test_the_project_contract_needs_only_a_test_runner(wheel: str, tmp_path: Path):
    """`[project-conformance]` is pytest and nothing else, held by installing it.

    Both `pyproject.toml` and `references/project.md` promise this extra needs no
    dialect engine and no connector, and nothing checked it. The cheapest way for
    the floor to grow is for one assertion to start building something that parses
    SQL, which would not fail anywhere: this repo's dev environment has sqlglot,
    so the extra would quietly become heavier for every implementer while staying
    green here. The assertion is on sqlglot's absence first, for the same reason
    the storage version makes it: without that, the rest passes for the wrong
    reason the moment anything puts a dialect engine back in the environment.
    """

    suite = tmp_path / "test_light_floor.py"
    suite.write_text(
        "import sys\n\n"
        "from exmergo_dex_core.adapters import conformance\n\n\n"
        "def test_the_contract_imports_no_dialect_engine():\n"
        "    assert 'sqlglot' not in sys.modules\n"
        "    assert conformance.MaintainProjectContract\n",
        encoding="utf-8",
    )
    spec = f"exmergo-dex-core[project-conformance] @ {wheel}"

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            spec,
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            str(suite),
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "passed" in done.stdout


def test_the_semantic_contract_needs_only_a_test_runner(wheel: str, tmp_path: Path):
    """`[semantic-conformance]` is pytest and nothing else, held by installing it.

    The same floor the project contract has, checked the same way and for the same
    reason: this repo's dev environment carries sqlglot, MetricFlow and httpx, so
    an assertion that started reaching one of them would quietly make the extra
    heavier for every implementer while staying green here. The reference layer
    being data in the module is what keeps the floor this low, and it is also what
    lets an implementer run the suite before their backend can reach anything.
    """

    suite = tmp_path / "test_light_floor.py"
    suite.write_text(
        "import sys\n\n"
        "from exmergo_dex_core.explore.semantic import conformance\n\n\n"
        "def test_the_contract_imports_nothing_heavy():\n"
        "    assert 'sqlglot' not in sys.modules\n"
        "    assert 'metricflow' not in sys.modules\n"
        "    assert 'httpx' not in sys.modules\n"
        "    assert conformance.SemanticBackendContract\n"
        "    assert conformance.reference_dbt_manifest()['metrics']\n",
        encoding="utf-8",
    )
    spec = f"exmergo-dex-core[semantic-conformance] @ {wheel}"

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            spec,
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            str(suite),
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "passed" in done.stdout


PROJECT_PLUGIN_PYPROJECT = """
[project]
name = "dex-acme-format"
version = "0.1.0"
requires-python = ">=3.11"

[project.entry-points."exmergo_dex_core.projects"]
acme = "dex_acme_format:acme_format"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
only-include = ["src/dex_acme_format.py"]
sources = ["src"]
"""

PROJECT_PLUGIN_MODULE = '''
"""A project format published as its own package, selectable by short name."""

from exmergo_dex_core.dbt_project import ProjectDefinitions
from exmergo_dex_core.maintain.snapshot import SemanticLayer, TransformLayer


class AcmeProject:
    name = "acme"

    def __init__(self, graph):
        self.graph = graph

    def definitions(self):
        return ProjectDefinitions(present=True, built_relation_names=[self.graph])

    def transform_layer(self):
        return TransformLayer(models=[self.graph])

    def semantic_layer(self):
        return SemanticLayer()


def acme_format(context):
    graph = context.options.get("graph")
    if not graph:
        raise ValueError("this format needs project.options.graph")
    return AcmeProject(str(graph))
'''


def test_an_entry_point_registration_selects_a_format_dex_does_not_ship(
    wheel: str, tmp_path: Path
):
    """The registration path for the project seam, across two installed wheels.

    A dotted path needs no packaging and is tested from the source tree. An entry
    point cannot be: the group is metadata a *built and installed* distribution
    carries, so a test that fakes it proves only that the code reads what the test
    handed it. This is also the shape the offer on the table takes, a format
    maintained in its own repository against the published wheel, so the path
    being real is the difference between the seam being usable and being described.
    """

    plugin = tmp_path / "format-plugin"
    (plugin / "src").mkdir(parents=True)
    (plugin / "pyproject.toml").write_text(
        PROJECT_PLUGIN_PYPROJECT.lstrip(), encoding="utf-8"
    )
    (plugin / "src" / "dex_acme_format.py").write_text(
        PROJECT_PLUGIN_MODULE.lstrip(), encoding="utf-8"
    )

    out = tmp_path / "format-dist"
    subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [_uv(), "build", "--wheel", "--out-dir", str(out), str(plugin)],
        check=True,
        capture_output=True,
        text=True,
    )
    built = list(out.glob("*.whl"))
    assert len(built) == 1, built

    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            _uv(),
            "run",
            "--isolated",
            "--no-project",
            "--with",
            wheel,
            "--with",
            str(built[0]),
            "python",
            "-c",
            "from exmergo_dex_core.adapters.project import ProjectContext, tier_of;"
            "from exmergo_dex_core.adapters.project_resolver import build_project;"
            'p = build_project("acme", ProjectContext(options={"graph": "orders"}));'
            'print("resolved", p.name, tier_of(p), p.transform_layer().models)',
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "resolved acme 2 ['orders']" in done.stdout


def test_the_wheel_ships_every_non_python_asset_the_engine_reads(wheel: str):
    """A vendored asset absent from the wheel fails only on an installed copy.

    Two of them now, and they fail differently. A missing macro breaks
    `transform macro`; a missing Ossie schema breaks every read of a native
    document, and it breaks it *after* the format resolved and the command
    started, which reads as a bug in the document rather than in the install.

    Asserted against the source tree rather than a hard-coded list, so an asset
    added later is covered without anyone remembering to add it here.
    """

    import zipfile

    source = Path(__file__).resolve().parents[1] / "src" / "exmergo_dex_core"
    expected = {
        f"exmergo_dex_core/{path.relative_to(source).as_posix()}"
        for path in source.rglob("*")
        if path.is_file()
        and path.suffix in {".sql", ".json", ".md"}
        and "__pycache__" not in path.parts
    }
    assert expected, "the probe found no assets, so it is asserting nothing"

    with zipfile.ZipFile(wheel) as archive:
        names = set(archive.namelist())

    assert expected <= names, sorted(expected - names)


def test_the_ossie_extra_carries_the_schema_validator_and_not_the_dialect_engine(
    wheel: str,
):
    """The three validation layers sit on three install tiers deliberately.

    Structure and integrity decide whether a document is readable at all and are
    pure plus one validator. Expression syntax is the third layer and rides on
    `[sql]`, which every connector extra already brings. Bundling them would make
    the lightest Ossie install pull the dialect engine to check something the
    other two layers never need.
    """

    done = _run_isolated(
        wheel,
        "import jsonschema, sys\n"
        "from exmergo_dex_core.ossie.loader import schema_sha256, SCHEMA_SHA256\n"
        "assert schema_sha256() == SCHEMA_SHA256, 'bundled schema hash moved'\n"
        "print('sqlglot' in sys.modules)\n",
        extras=["ossie"],
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "False"


def test_selecting_ossie_without_its_extra_refuses_by_name(wheel: str):
    """Never a fallback to a weaker check: structure validation is what stands
    between an authored file and dex treating it as a semantic layer, and there
    is no second validator to fall back to.
    """

    done = _run_isolated(
        wheel,
        "from exmergo_dex_core.ossie import OssieSemanticLayer, OssieDependencyError\n"
        "from exmergo_dex_core.semantic_source import SemanticSourceContext\n"
        "p = OssieSemanticLayer.from_context(SemanticSourceContext(\n"
        "    repo_root='.', connector='duckdb',\n"
        "    options={'files': ['a.ossie.yaml']}))\n"
        "try:\n"
        "    p.semantic_catalog()\n"
        "except OssieDependencyError as exc:\n"
        "    assert 'exmergo-dex-core[ossie]' in str(exc), exc\n"
        "    print('refused')\n"
        "else:\n"
        "    raise AssertionError('read a document with no validator installed')\n"
        "# The declaration channel degrades instead, because explore runs on\n"
        "# raw warehouses where a semantic layer is absent.\n"
        "assert p.declared_definitions().notes\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


# --- the Ossie install boundary, from an actual wheel --------------------------
#
# `[ossie]` exists so a repository whose semantic layer is native documents can
# install a validator and nothing else. Every assertion below is about what that
# install can and cannot do, run against a real wheel in a real isolated
# environment, because the boundary is a packaging property and an in-process
# import probe cannot see it.

OSSIE_DOCUMENT = """version: "0.2.0.dev0"
name: shop
datasets:
  - name: orders
    source: demo.main.orders
    primary_key: [order_id]
    fields:
      - name: order_id
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: order_id
      - name: net_total
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: order_total - discount
"""

OSSIE_CONFIG = """connector: duckdb
semantic:
  vendor: ossie
  ossie:
    files:
      - layer.ossie.yaml
"""


def _ossie_repo(tmp_path: Path) -> Path:
    """A repository whose only project is a native semantic layer."""

    root = tmp_path / "ossie_repo"
    (root / ".dex").mkdir(parents=True)
    (root / "layer.ossie.yaml").write_text(OSSIE_DOCUMENT, encoding="utf-8")
    (root / ".dex" / "config.yml").write_text(OSSIE_CONFIG, encoding="utf-8")
    return root


def test_a_base_install_imports_no_reader_and_no_optional_dependency(wheel: str):
    """The floor the extras are measured against.

    A base install is pydantic and pyyaml. A module that eagerly imported the
    schema validator, the dialect engine, dbt, or MetricFlow would break
    `import exmergo_dex_core` on an install that has none of them, and the
    failure would land at import rather than at the command that needed it.
    """

    done = _run_isolated(
        wheel,
        "import exmergo_dex_core, sys\n"
        "watched = ('jsonschema', 'sqlglot', 'dbt', 'metricflow', 'slayer')\n"
        "print(sorted({m.split('.')[0] for m in sys.modules "
        "if m.startswith(watched)}))\n"
        "assert 'exmergo_dex_core.ossie' not in sys.modules\n"
        "assert 'exmergo_dex_core.cube' not in sys.modules\n"
        "assert 'exmergo_dex_core.metric_views' not in sys.modules\n"
        "assert 'exmergo_dex_core.semantic_views' not in sys.modules\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def test_the_ossie_extra_catalogs_a_document_without_the_dialect_engine(
    wheel: str, tmp_path: Path
):
    """Reading a layer is the thing `[ossie]` exists for, so the assertion is
    that it reads one rather than that it imports.

    An optional dependency can be loaded after import time, so an import probe
    alone would pass an implementation that reached for sqlglot on the first
    document it was handed.
    """

    root = _ossie_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import sys, json\n"
        "from exmergo_dex_core.engine import DexEngine\n"
        f"engine = DexEngine.from_repo({str(root)!r})\n"
        "view = engine.semantic_catalog_source().semantic_catalog()\n"
        "assert [m.name for m in view.semantic_models] == ['shop.orders'], view\n"
        "assert view.physical_columns == "
        "{'orders__order_id': ('demo.main.orders', 'order_id')}, "
        "view.physical_columns\n"
        "assert any('sqlglot' in note or 'sql' in note.lower() "
        "for note in view.notes), view.notes\n"
        "print(sorted({m.split('.')[0] for m in sys.modules "
        "if m.startswith(('sqlglot', 'dbt', 'metricflow'))}))\n",
        extras=["ossie"],
    )

    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "[]"


def test_the_ossie_extra_plans_and_applies_a_document(wheel: str, tmp_path: Path):
    """The command that install exists to run has to run on that install.

    Native authoring reaches `transform apply`, which is a dbt-shaped verb, and
    routing it through the dbt authoring surface would make a minimal Ossie
    install unable to apply the plan it just made. This is the assertion that
    holds the two apart, and it goes through the CLI because the router is where
    the coupling lives.
    """

    root = _ossie_repo(tmp_path)
    edits = root / "edits.json"
    edits.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "layer.ossie.yaml",
                        "content": OSSIE_DOCUMENT + "\n# reviewed\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    done = _run_isolated(
        wheel,
        "import sys, io, json, contextlib\n"
        "from exmergo_dex_core.cli import main\n"
        "def run(argv):\n"
        "    out = io.StringIO()\n"
        "    with contextlib.redirect_stdout(out):\n"
        "        code = main(argv)\n"
        "    payload = json.loads(out.getvalue())\n"
        "    assert payload['status'] == 'ok', payload\n"
        "    return payload\n"
        f"root = {str(root)!r}\n"
        "run(['--repo-root', root, 'semantic', 'ossie', 'plan', 'revise',\n"
        f"     '--edits-file', {str(edits)!r}])\n"
        "run(['--repo-root', root, 'transform', 'apply'])\n"
        "import pathlib\n"
        "written = pathlib.Path(root, 'layer.ossie.yaml').read_text()\n"
        "assert written.endswith('# reviewed\\n'), written[-40:]\n"
        "print(sorted({m.split('.')[0] for m in sys.modules "
        "if m.startswith(('sqlglot', 'dbt', 'metricflow'))}))\n",
        extras=["ossie"],
    )

    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "[]", (
        "applying a native semantic plan pulled a dbt-shaped dependency, so the "
        "minimal Ossie install cannot apply the plan it can make"
    )


def test_the_ossie_and_sql_extras_together_check_expression_syntax(
    wheel: str, tmp_path: Path
):
    """The third validation layer, which rides on `[sql]`.

    With it, a malformed SQL expression is a diagnostic. Without it, the layer
    does not run and says so. The difference between the two is what stops a
    skipped check from reading as a passed one.
    """

    root = tmp_path / "bad_sql"
    (root / ".dex").mkdir(parents=True)
    (root / ".dex" / "config.yml").write_text(OSSIE_CONFIG, encoding="utf-8")
    (root / "layer.ossie.yaml").write_text(
        OSSIE_DOCUMENT.replace("order_total - discount", "SELECT FROM WHERE ,"),
        encoding="utf-8",
    )

    probe = (
        "from exmergo_dex_core.ossie.loader import load_documents\n"
        f"loaded = load_documents({str(root)!r}, ['layer.ossie.yaml'], "
        "connector='duckdb')\n"
        "print(sorted({d.rule for d in loaded.diagnostics}))\n"
    )

    with_sql = _run_isolated(wheel, probe, extras=["ossie", "sql"])
    without_sql = _run_isolated(wheel, probe, extras=["ossie"])

    assert with_sql.returncode == 0, with_sql.stderr
    assert "sql_syntax" in with_sql.stdout, with_sql.stdout
    assert without_sql.returncode == 0, without_sql.stderr
    assert "sql_unavailable" in without_sql.stdout, without_sql.stdout
    assert "sql_syntax" not in without_sql.stdout, (
        "a skipped check reported a verdict it did not reach"
    )


def test_a_dbt_read_pulls_in_neither_ossie_nor_its_validator(wheel: str):
    """The other direction, which is the one that would make an existing dbt
    deployment depend on a draft interchange schema."""

    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core.adapters.project import DbtProject\n"
        "DbtProject('.', None).definitions()\n"
        "assert 'exmergo_dex_core.ossie' not in sys.modules\n"
        "print(sorted({m.split('.')[0] for m in sys.modules "
        "if m.startswith('jsonschema')}))\n",
        extras=["sql"],
    )

    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "[]"


def test_the_semantic_source_contract_needs_only_a_test_runner(wheel: str):
    """Same floor as the other three shipped contracts, and the floor is the
    point: an implementer runs the suite against their own source without
    installing a warehouse client, a dialect engine, or either semantic extra.

    The cheapest way for this to acquire a heavier floor is for one assertion to
    start building something that parses SQL, which is why it is asserted rather
    than reviewed.
    """

    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core import semantic_source_conformance as c\n"
        "assert c.SemanticCatalogSourceContract\n"
        "assert c.SemanticDeclarationContract\n"
        "assert c.SemanticFingerprintContract\n"
        "assert c.SemanticSourceFactoryContract\n"
        "print(sorted({m.split('.')[0] for m in sys.modules "
        "if m.startswith(('sqlglot', 'metricflow', 'httpx', 'jsonschema'))}))\n",
        extras=["semantic-conformance"],
    )

    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "[]"


def test_the_values_free_contract_runs_from_its_own_extra(wheel: str):
    """A host checks values-free mode against the release it pins, so the
    contract has to import and run from the wheel with nothing but its own extra:
    pytest and the DuckDB client its fixture warehouse needs."""

    done = _run_isolated(
        wheel,
        "import tempfile, pathlib\n"
        "from exmergo_dex_core import values_free_conformance as c\n"
        "assert c.ValuesFreeContract\n"
        "path = pathlib.Path(tempfile.mkdtemp()) / 'sentinel.duckdb'\n"
        "c.build_sentinel_warehouse(path)\n"
        "print(path.exists())\n",
        extras=["values-free-conformance"],
    )

    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "True"


# --- the SLayer install boundary, from an actual wheel -------------------------
#
# `[slayer]` is heavy (FastAPI, uvicorn, mcp, duckdb, jafgen, tantivy), so the
# promise is two-sided: a base install never imports it and refuses by name when
# the configuration asks for it, and the extra installs exactly the pinned
# release beside a sqlglot dex's guards accept.

SLAYER_CONFIG = """connector: duckdb
semantic:
  vendor: slayer
  slayer:
    base_dir: semantics/slayer
    models:
      - models/warehouse/orders.yaml
"""


def _slayer_repo(tmp_path: Path) -> Path:
    root = tmp_path / "slayer_repo"
    (root / ".dex").mkdir(parents=True)
    (root / ".dex" / "config.yml").write_text(SLAYER_CONFIG, encoding="utf-8")
    return root


def test_a_base_install_refuses_slayer_by_name_and_imports_none_of_it(
    wheel: str, tmp_path: Path
):
    """`vendor: slayer` with no extra is a prerequisite naming the install, not
    an ImportError, and getting there imports nothing of SLayer's."""

    root = _slayer_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core import DexEngine, SlayerDependencyError\n"
        "from exmergo_dex_core.envelope import Reason, reason_for\n"
        f"engine = DexEngine.from_repo({str(root)!r})\n"
        "assert engine.config.semantic.slayer.models\n"
        "try:\n"
        "    engine.semantic_catalog_source()\n"
        "except SlayerDependencyError as exc:\n"
        "    assert 'exmergo-dex-core[slayer]' in str(exc), exc\n"
        "    assert reason_for(exc) is Reason.PREREQUISITE\n"
        "    print('refused')\n"
        "assert not [m for m in sys.modules if m.split('.')[0] == 'slayer']\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


def test_config_validate_reads_a_slayer_block_on_a_base_install(
    wheel: str, tmp_path: Path
):
    root = _slayer_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'config', 'validate'], "
        "capture_output=True, text=True).stdout\n"
        "print(json.loads(out)['status'])\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_the_slayer_extra_installs_the_pinned_release_inside_the_dialect_bounds(
    wheel: str, tmp_path: Path
):
    root = _slayer_repo(tmp_path)
    floor = _declared_sqlglot_floor()
    done = _run_isolated(
        wheel,
        "import sqlglot, slayer.core.models\n"
        "from importlib.metadata import version\n"
        "from exmergo_dex_core import DexEngine\n"
        "from exmergo_dex_core.slayer import SLAYER_VERSION, ensure_available\n"
        "ensure_available()\n"
        "assert version('motley-slayer') == SLAYER_VERSION\n"
        "v = tuple(int(p) for p in sqlglot.__version__.split('.')[:2])\n"
        f"assert {tuple(int(p) for p in floor.split('.')[:2])!r} <= v < (31, 0), v\n"
        f"source = DexEngine.from_repo({str(root)!r}).semantic_catalog_source()\n"
        "print(type(source).__name__)\n",
        extras=["slayer"],
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "SlayerSemanticLayer"


# --- the Dagster install boundary, from an actual wheel ------------------------
#
# `[dagster]` is the heaviest runtime an extra brings (#1718), and the one package
# that may import it is `exmergo_dex_core.dagster`. Three things hold that true:
# every other module imports on an install that has every extra but this one; the
# package itself refuses by name there, as a prerequisite and not an ImportError;
# and no other module in the wheel names Dagster in an import at all, which a
# `sys.modules` probe could not see when the import sits inside a function.

DAGSTER_PACKAGE = "exmergo_dex_core/dagster/"


def _is_dagster_module(name: str) -> bool:
    top = name.split(".", 1)[0]
    return top == "dagster" or top.startswith("dagster_")


def _literal_import_call(node) -> str | None:
    """The literal module name a call imports, where the call is `__import__` or
    `import_module`, however it is reached: `importlib.import_module`, an alias of
    `importlib`, or the bare name `from importlib import import_module` binds,
    which is how dex's own package root spells it. The name is the first
    positional argument or the `name=` keyword."""

    import ast

    if not isinstance(node, ast.Call):
        return None
    func = node.func
    if isinstance(func, ast.Attribute):
        called = func.attr
    elif isinstance(func, ast.Name):
        called = func.id
    else:
        return None
    if called not in {"__import__", "import_module"}:
        return None
    if node.args:
        argument = node.args[0]
    else:
        argument = next((k.value for k in node.keywords if k.arg == "name"), None)
    if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
        return argument.value
    return None


def _dagster_imports(source: str) -> list[tuple[int, str]]:
    """Every import of a Dagster distribution's module in `source`: the import
    statements, wherever they sit, and `__import__` or `import_module` called with
    a literal name (see `_literal_import_call`). Relative imports name dex's own
    modules."""

    import ast

    found: list[tuple[int, str]] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        elif (called := _literal_import_call(node)) is not None:
            names = [called]
        else:
            continue
        found.extend((node.lineno, n) for n in names if _is_dagster_module(n))
    return found


def test_no_module_outside_the_dagster_package_imports_dagster(wheel: str):
    """Read from the wheel itself, so a module the source tree holds and the
    wheel does not, or the other way round, cannot slip past. A source scan,
    because an import inside a function is invisible until the function runs."""

    import zipfile

    offenders = []
    with zipfile.ZipFile(wheel) as archive:
        modules = [
            n
            for n in archive.namelist()
            if n.startswith("exmergo_dex_core/") and n.endswith(".py")
        ]
        assert any(n.startswith(DAGSTER_PACKAGE) for n in modules), modules
        for name in modules:
            if name.startswith(DAGSTER_PACKAGE):
                continue
            source = archive.read(name).decode("utf-8")
            offenders.extend(
                f"{name}:{line}: {module}" for line, module in _dagster_imports(source)
            )
    assert offenders == [], offenders


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import dagster\n", ["dagster"]),
        ("import os, dagster_dbt.cli as cli\n", ["dagster_dbt.cli"]),
        ("from dagster_graphql import DagsterGraphQLClient\n", ["dagster_graphql"]),
        ("def f():\n    from dagster_dg_cli.cli import cli\n", ["dagster_dg_cli.cli"]),
        ("import importlib\nimportlib.import_module('dagster')\n", ["dagster"]),
        (
            "from importlib import import_module\nimport_module('dagster_dbt')\n",
            ["dagster_dbt"],
        ),
        ("import importlib\nimportlib.import_module(name='dagster')\n", ["dagster"]),
        ("__import__('dagster_dg_core')\n", ["dagster_dg_core"]),
        # dex's own modules, a relative import and an unrelated name are not Dagster.
        ("from . import dagster\nfrom .dagster_dependency import x\n", []),
        ("import exmergo_dex_core.dagster\nimport dagsterish\n", []),
    ],
)
def test_the_scan_sees_every_way_to_import_dagster(source: str, expected: list[str]):
    """The scan above is only as good as what it recognises, so it is held to the
    forms an import of Dagster can take."""

    assert [name for _, name in _dagster_imports(source)] == expected


CONNECTOR_EXTRAS = (
    "bigquery",
    "clickhouse",
    "databricks",
    "duckdb",
    "motherduck",
    "postgres",
    "redshift",
    "snowflake",
    "trino",
)


def _every_extra_but_dagster() -> list[str]:
    """Every extra the wheel declares that brings no Dagster. The connector extras
    carry it (#1897), and so does what carries one of them; what else they
    install goes in through `_connector_requirements`."""

    extras = _project_metadata()["optional-dependencies"]
    left_out = {"all", "dev", "dagster", "values-free-conformance", *CONNECTOR_EXTRAS}
    return sorted(set(extras) - left_out)


def _connector_requirements() -> list[str]:
    """What the connector extras install apart from dex's own extras, so an
    install can hold every warehouse client and no Dagster."""

    extras = _project_metadata()["optional-dependencies"]
    return sorted(
        {
            requirement
            for name in CONNECTOR_EXTRAS
            for requirement in extras[name]
            if not requirement.startswith("exmergo-dex-core[")
        }
    )


def test_every_connector_extra_brings_dagster():
    """One install line runs the whole tour, whichever warehouse it names
    (#1897), and the floors stay in `[dagster]` alone. A connector added later
    is caught too: an extra that brings a dbt adapter is a connector's."""

    extras = _project_metadata()["optional-dependencies"]
    with_adapter = {
        name
        for name, requirements in extras.items()
        if name not in ("dev", "dagster")
        and any(r.startswith("dbt-") for r in requirements)
    }
    assert with_adapter == set(CONNECTOR_EXTRAS)
    for name in CONNECTOR_EXTRAS:
        assert "exmergo-dex-core[dagster]" in extras[name], name


DAGSTER_DISTRIBUTIONS = (
    "dagster",
    "dagster-dbt",
    "dagster-dg-cli",
    "dagster-graphql",
    "dagster-webserver",
)


def test_every_module_but_dagster_imports_on_an_install_without_dagster(wheel: str):
    """Every other module of the installed package imports where everything but
    Dagster is installed, and the Dagster package refuses by name there.

    Everything the other extras install goes in, so a module behind some other
    extra is not mistaken for one that needs Dagster: the only thing this
    environment lacks is Dagster, and the first assertion checks that.
    """

    done = _run_isolated(
        wheel,
        "import importlib, sys\n"
        "from importlib import metadata\n"
        "from pathlib import Path\n"
        "import exmergo_dex_core\n"
        f"for name in {DAGSTER_DISTRIBUTIONS!r}:\n"
        "    try:\n"
        "        metadata.version(name)\n"
        "    except metadata.PackageNotFoundError:\n"
        "        continue\n"
        "    raise SystemExit(f'{name} is installed')\n"
        "base = Path(exmergo_dex_core.__file__).parent\n"
        "modules = []\n"
        "for path in sorted(base.rglob('*.py')):\n"
        "    parts = list(path.relative_to(base.parent).with_suffix('').parts)\n"
        "    if parts[-1] == '__init__':\n"
        "        parts = parts[:-1]\n"
        "    modules.append('.'.join(parts))\n"
        "failed = {}\n"
        "for name in modules:\n"
        "    if name == 'exmergo_dex_core.dagster' or name.startswith("
        "'exmergo_dex_core.dagster.'):\n"
        "        continue\n"
        "    try:\n"
        "        importlib.import_module(name)\n"
        "    except BaseException as exc:\n"
        "        failed[name] = f'{type(exc).__name__}: {exc}'\n"
        "assert not failed, failed\n"
        "assert not [m for m in sys.modules if m.split('.')[0] == 'dagster'"
        " or m.split('.')[0].startswith('dagster_')]\n"
        "from exmergo_dex_core import DagsterDependencyError\n"
        "from exmergo_dex_core.envelope import Reason, reason_for\n"
        "try:\n"
        "    import exmergo_dex_core.dagster\n"
        "except DagsterDependencyError as exc:\n"
        "    assert not isinstance(exc, ImportError), type(exc).__mro__\n"
        "    assert 'exmergo-dex-core[dagster]' in str(exc), exc\n"
        "    assert reason_for(exc) is Reason.PREREQUISITE\n"
        "    print(len(modules), 'refused')\n",
        extras=_every_extra_but_dagster(),
        pins=_connector_requirements(),
    )

    assert done.returncode == 0, done.stderr
    count, verdict = done.stdout.split()
    assert verdict == "refused"
    assert int(count) > 100, count


def test_a_bare_install_refuses_the_dagster_package_by_name(wheel: str):
    """The cheapest install there is: no extra at all. Importing the Dagster
    package is still a prerequisite naming the extra, and asking whether Dagster
    is here imports nothing of it."""

    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core.dagster_dependency import (\n"
        "    DAGSTER_DISTRIBUTIONS, DagsterDependencyError, missing_distributions,\n"
        ")\n"
        "assert missing_distributions() == list(DAGSTER_DISTRIBUTIONS)\n"
        "try:\n"
        "    import exmergo_dex_core.dagster\n"
        "except ImportError as exc:\n"
        "    raise SystemExit(f'an ImportError, not the prerequisite: {exc!r}')\n"
        "except DagsterDependencyError as exc:\n"
        "    assert 'pip install \"exmergo-dex-core[dagster]\"' in str(exc), exc\n"
        "    print('refused')\n"
        "assert 'exmergo_dex_core.dagster' not in sys.modules\n"
        "assert not [m for m in sys.modules if m.split('.')[0] == 'dagster']\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


# --- the Cube install boundary, from an actual wheel ---------------------------
#
# `[cube]` is the dialect engine and nothing Cube ships: the reader is dex's own.
# A base install refuses `vendor: cube` by name without importing sqlglot, and
# still validates the configuration; the extra catalogs a layer with no server.

CUBE_CONFIG = """connector: duckdb
semantic:
  vendor: cube
  cube:
    files:
      - model/orders.yml
"""

CUBE_MODEL = """cubes:
  - name: orders
    sql_table: demo.main.orders
    dimensions:
      - name: order_id
        sql: "{CUBE}.order_id"
        type: number
        primary_key: true
    measures:
      - name: order_count
        type: count
"""


def _cube_repo(tmp_path: Path) -> Path:
    root = tmp_path / "cube_repo"
    (root / ".dex").mkdir(parents=True)
    (root / "model").mkdir()
    (root / ".dex" / "config.yml").write_text(CUBE_CONFIG, encoding="utf-8")
    (root / "model" / "orders.yml").write_text(CUBE_MODEL, encoding="utf-8")
    return root


def test_a_base_install_refuses_cube_by_name_and_imports_no_dialect_engine(
    wheel: str, tmp_path: Path
):
    root = _cube_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core import CubeDependencyError, DexEngine\n"
        "from exmergo_dex_core.envelope import Reason, reason_for\n"
        f"engine = DexEngine.from_repo({str(root)!r})\n"
        "assert engine.config.semantic.cube.files\n"
        "try:\n"
        "    engine.semantic_catalog_source()\n"
        "except CubeDependencyError as exc:\n"
        "    assert 'exmergo-dex-core[cube]' in str(exc), exc\n"
        "    assert reason_for(exc) is Reason.PREREQUISITE\n"
        "    print('refused')\n"
        "assert 'sqlglot' not in sys.modules\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


def test_config_validate_reads_a_cube_block_on_a_base_install(
    wheel: str, tmp_path: Path
):
    root = _cube_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'config', 'validate'], "
        "capture_output=True, text=True).stdout\n"
        "print(json.loads(out)['status'])\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_the_cube_extra_catalogs_a_layer_with_no_server(wheel: str, tmp_path: Path):
    root = _cube_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'explore', 'semantic', 'list'], "
        "capture_output=True, text=True).stdout\n"
        "data = json.loads(out)['data']\n"
        "print(data['vendor'], [m['name'] for m in data['metrics']])\n",
        extras=["cube"],
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "cube ['orders.order_count']"


METRIC_VIEW_CONFIG = """connector: duckdb
semantic:
  vendor: databricks
  databricks:
    files:
      - views/orders.yaml
"""

METRIC_VIEW = """version: 1.1
source: demo.main.orders
fields:
  - name: status
    expr: status
measures:
  - name: order_count
    expr: COUNT(1)
"""


def _metric_view_repo(tmp_path: Path) -> Path:
    root = tmp_path / "metric_view_repo"
    (root / ".dex").mkdir(parents=True)
    (root / "views").mkdir()
    (root / ".dex" / "config.yml").write_text(METRIC_VIEW_CONFIG, encoding="utf-8")
    (root / "views" / "orders.yaml").write_text(METRIC_VIEW, encoding="utf-8")
    return root


def test_a_base_install_refuses_metric_views_by_name_and_imports_no_dialect_engine(
    wheel: str, tmp_path: Path
):
    root = _metric_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core import DexEngine, MetricViewDependencyError\n"
        "from exmergo_dex_core.envelope import Reason, reason_for\n"
        f"engine = DexEngine.from_repo({str(root)!r})\n"
        "assert engine.config.semantic.databricks.files\n"
        "try:\n"
        "    engine.semantic_catalog_source()\n"
        "except MetricViewDependencyError as exc:\n"
        "    assert 'exmergo-dex-core[metric-views]' in str(exc), exc\n"
        "    assert reason_for(exc) is Reason.PREREQUISITE\n"
        "    print('refused')\n"
        "assert 'sqlglot' not in sys.modules\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


def test_config_validate_reads_a_metric_view_block_on_a_base_install(
    wheel: str, tmp_path: Path
):
    root = _metric_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'config', 'validate'], "
        "capture_output=True, text=True).stdout\n"
        "print(json.loads(out)['status'])\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_the_metric_views_extra_catalogs_a_layer_with_no_workspace(
    wheel: str, tmp_path: Path
):
    root = _metric_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'explore', 'semantic', 'list'], "
        "capture_output=True, text=True).stdout\n"
        "data = json.loads(out)['data']\n"
        "print(data['vendor'], [m['name'] for m in data['metrics']])\n",
        extras=["metric-views"],
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "databricks ['orders.order_count']"


SEMANTIC_VIEW_CONFIG = """connector: duckdb
semantic:
  vendor: snowflake
  snowflake:
    files:
      - views/sales.yaml
"""

SEMANTIC_VIEW = """name: sales
tables:
  - name: orders
    base_table: {database: demo, schema: main, table: orders}
    primary_key: {columns: [order_id]}
    dimensions:
      - name: status
        expr: status
    metrics:
      - name: order_count
        expr: COUNT(order_id)
"""


def _semantic_view_repo(tmp_path: Path) -> Path:
    root = tmp_path / "semantic_view_repo"
    (root / ".dex").mkdir(parents=True)
    (root / "views").mkdir()
    (root / ".dex" / "config.yml").write_text(SEMANTIC_VIEW_CONFIG, encoding="utf-8")
    (root / "views" / "sales.yaml").write_text(SEMANTIC_VIEW, encoding="utf-8")
    return root


def test_a_base_install_refuses_semantic_views_by_name_and_imports_no_dialect_engine(
    wheel: str, tmp_path: Path
):
    root = _semantic_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import sys\n"
        "from exmergo_dex_core import DexEngine, SemanticViewDependencyError\n"
        "from exmergo_dex_core.envelope import Reason, reason_for\n"
        f"engine = DexEngine.from_repo({str(root)!r})\n"
        "assert engine.config.semantic.snowflake.files\n"
        "try:\n"
        "    engine.semantic_catalog_source()\n"
        "except SemanticViewDependencyError as exc:\n"
        "    assert 'exmergo-dex-core[semantic-views]' in str(exc), exc\n"
        "    assert reason_for(exc) is Reason.PREREQUISITE\n"
        "    print('refused')\n"
        "assert 'sqlglot' not in sys.modules\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "refused"


def test_config_validate_reads_a_semantic_view_block_on_a_base_install(
    wheel: str, tmp_path: Path
):
    root = _semantic_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'config', 'validate'], "
        "capture_output=True, text=True).stdout\n"
        "print(json.loads(out)['status'])\n",
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_the_semantic_views_extra_catalogs_a_layer_with_no_account(
    wheel: str, tmp_path: Path
):
    root = _semantic_view_repo(tmp_path)
    done = _run_isolated(
        wheel,
        "import json, subprocess, sys\n"
        "out = subprocess.run([sys.executable, '-m', 'exmergo_dex_core', "
        f"'--repo-root', {str(root)!r}, 'explore', 'semantic', 'list'], "
        "capture_output=True, text=True).stdout\n"
        "data = json.loads(out)['data']\n"
        "print(data['vendor'], [m['name'] for m in data['metrics']])\n",
        extras=["semantic-views"],
    )

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "snowflake ['sales.orders.order_count']"


def test_the_bundled_source_builds_at_the_pinned_release(tmp_path: Path):
    """The installed plugin's engine reports the release it ships, not `0.0.0`.

    A plugin cache is the repository without its `.git`, and the skill launcher
    builds `packages/dex-core` from there, so hatch-vcs cannot read the tag and
    reports `fallback_version`. Before #731 that was `0.0.0`, and every cache
    and baseline the plugin wrote said so. This builds in exactly that layout:
    the package two levels under a root that has no `.git`.
    """

    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_dex_skill_wrapper",
        PACKAGE_ROOT.parents[1] / "skills" / "explore" / "scripts" / "run.py",
    )
    launcher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(launcher)

    bundled = tmp_path / "plugin" / "packages" / "dex-core"
    shutil.copytree(
        PACKAGE_ROOT,
        bundled,
        ignore=shutil.ignore_patterns(
            ".venv", "__pycache__", ".pytest_cache", "dist", "tests", "*.egg-info"
        ),
    )
    out = tmp_path / "dist"
    subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [_uv(), "build", "--wheel", "--out-dir", str(out), str(bundled)],
        check=True,
        capture_output=True,
        text=True,
    )
    built = [p.name for p in out.glob("*.whl")]
    assert built and built[0].startswith(
        f"exmergo_dex_core-{launcher.DEX_CORE_VERSION}-"
    ), built
