"""The skill wrapper's extra resolution, and what it hands the engine.

`skills/<skill>/scripts/run.py` runs before the engine is installed, so it decides
which packaging extras `uv` resolves. That decision is invisible from inside the
engine: every other test imports `exmergo_dex_core` from the source tree, where
every extra is already present, so a wrapper that installs the wrong set fails only
for a real user and only at the moment they run the command.

It failed exactly that way. `explore semantic` shipped in 1.8.0 and the wrapper
never installed either semantic extra, so through the skill anything but
`list --local` refused for want of a dependency, and nothing here noticed.

The wrapper is stdlib-only and lives outside the package, so it is loaded from its
path rather than imported.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SKILLS = Path(__file__).resolve().parents[3] / "skills"
WRAPPERS = sorted(SKILLS.glob("*/scripts/run.py"))


def _wrapper():
    spec = importlib.util.spec_from_file_location(
        "_dex_skill_wrapper", SKILLS / "explore" / "scripts" / "run.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def wrapper():
    return _wrapper()


def test_the_three_wrappers_stay_byte_identical():
    """One file, copied. A fix applied to one skill and not the others is the
    failure mode this catches, and it is what makes testing one of them enough."""

    assert len(WRAPPERS) == 3
    contents = {path.read_bytes() for path in WRAPPERS}
    assert len(contents) == 1, [path.as_posix() for path in WRAPPERS]


def test_the_bundled_engine_builds_at_the_pinned_version(wrapper):
    """The installed plugin builds `packages/dex-core` from a directory with no
    .git, so hatch-vcs reports its fallback_version, and that is the version every
    `.dex/` stamp the plugin writes carries. A fallback that drifted from the pin
    is #731's `tool_version: 0.0.0`, or a wrong release, in every cache."""

    import tomllib

    pyproject = Path(__file__).resolve().parents[1] / "pyproject.toml"
    options = tomllib.loads(pyproject.read_text(encoding="utf-8"))["tool"]["hatch"][
        "version"
    ]["raw-options"]
    assert options["fallback_version"] == wrapper.DEX_CORE_VERSION


def test_the_wrapper_knows_every_engine_connector(wrapper):
    """An engine connector the wrapper does not name falls back to the DuckDB
    extra, so the installed engine lacks the client and refuses every command for
    a user who configured nothing wrong. Checked against the engine's own table,
    so the next connector cannot land without the wrapper learning it."""

    from exmergo_dex_core.adapters import _DIALECTS

    assert set(wrapper._KNOWN_CONNECTORS) == set(_DIALECTS)


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        # Nothing but the connector for the commands that need nothing more.
        (["explore", "inventory"], []),
        (["explore", "query", "select 1"], []),
        (["transform", "plan", "add a model"], []),
        (["maintain", "schema"], []),
        (["maintain", "reconcile"], []),
        # dbt semantic authoring reads no Ossie document, but it validates
        # against MetricFlow's schemas, so it takes the `semantic` extra
        # -- see issue 639: without it the validation degrades to a
        # structural check.
        (["semantic", "define", "--edits-file", "edits.json"], ["semantic"]),
        (["semantic", "update", "--edits-file", "edits.json"], ["semantic"]),
        (["semantic", "plan", "--edits-file", "edits.json"], ["semantic"]),
        # scikit-learn, and only where clustering actually runs.
        (["explore", "cluster", "orders"], ["cluster"]),
        # jsonschema for every command that can read a native Ossie layer (#536):
        # whether the layer is Ossie is `semantic.vendor`, in the nested config
        # the wrapper does not parse, so the extra follows the command.
        (["semantic", "ossie", "define", "--edits-file", "edits.json"], ["ossie"]),
        (["semantic", "ossie", "update", "--edits-file", "edits.json"], ["ossie"]),
        (["semantic", "ossie", "plan", "--edits-file", "edits.json"], ["ossie"]),
        (["semantic", "ossie", "plan", "--from-metric-view", "v.yaml"], ["ossie"]),
        (["maintain", "semantic"], ["ossie"]),
        (["maintain", "check"], ["ossie"]),
        (["maintain", "snapshot"], ["ossie"]),
        (["--connector", "bigquery", "maintain", "check"], ["ossie"]),
        # `list` renders no statement on either backend, so it never needs
        # MetricFlow. Bare `explore semantic` is `list`. It can read an Ossie
        # layer, so it takes `ossie` as well.
        (["explore", "semantic"], ["ossie", "semantic-api"]),
        (["explore", "semantic", "list"], ["ossie", "semantic-api"]),
        (["explore", "semantic", "list", "--local"], ["ossie", "semantic-api"]),
        (["explore", "semantic", "list", "--api"], ["ossie", "semantic-api"]),
        # dbt Cloud renders and executes, so --api never needs MetricFlow either.
        (
            ["explore", "semantic", "values", "user__tier", "--api"],
            ["ossie", "semantic-api"],
        ),
        (
            ["explore", "semantic", "query", "orders", "--api"],
            ["ossie", "semantic-api"],
        ),
        # A statement rendered here needs the renderer.
        (
            ["explore", "semantic", "values", "user__tier", "--local"],
            ["ossie", "semantic-api", "semantic"],
        ),
        (
            ["explore", "semantic", "query", "orders", "--local"],
            ["ossie", "semantic-api", "semantic"],
        ),
        # No flag means the backend is ambient, and the wrapper does not read the
        # nested config that decides it: both go in, so the command cannot refuse
        # for want of a dependency.
        (
            ["explore", "semantic", "values", "user__tier"],
            ["ossie", "semantic-api", "semantic"],
        ),
        (
            ["explore", "semantic", "query", "orders"],
            ["ossie", "semantic-api", "semantic"],
        ),
    ],
)
def test_the_extras_follow_the_command(wrapper, argv, expected):
    assert wrapper._feature_extras(argv) == expected


def test_every_ossie_reading_command_takes_the_ossie_extra(wrapper):
    """Structural: the table in the wrapper is the claim, and each row of it
    resolves to the extra whatever flags surround the command (#536)."""

    for group, subcommand in wrapper._OSSIE_READING_COMMANDS:
        argv = ["--connector", "snowflake", group, subcommand, "--repo-root", "."]
        assert "ossie" in wrapper._feature_extras(argv), (group, subcommand)


def test_every_semantic_authoring_command_takes_the_semantic_extra(wrapper):
    """Structural: the table in the wrapper is the claim, and each row of it
    resolves to the extra whatever flags surround the command (#639)."""

    for group, subcommand in wrapper._SEMANTIC_AUTHORING_COMMANDS:
        argv = ["--connector", "snowflake", group, subcommand, "--edits-file", "e.json"]
        assert "semantic" in wrapper._feature_extras(argv), (group, subcommand)


def test_the_extras_are_the_connector_plus_whatever_the_command_needs(
    wrapper, tmp_path, monkeypatch
):
    """`_extras` is the one seam a real run and `--warm` share.

    Warming an environment that disagrees with the one the next command resolves
    would leave the cold install exactly where it was, so the two must not have
    separate answers to compare."""

    # An empty directory, so nothing but the argv decides: `_extras` reads the
    # cwd for a `.dex/config.yml` the way the engine does.
    monkeypatch.chdir(tmp_path)

    assert wrapper._extras(["explore", "inventory"]) == ["duckdb"]
    assert wrapper._extras(["explore", "cluster", "orders"]) == ["duckdb", "cluster"]
    assert wrapper._extras(["--connector", "bigquery", "maintain", "schema"]) == [
        "bigquery"
    ]
    # `maintain check` can read an Ossie layer, so it takes `ossie` on every
    # connector, including the one whose own tree happens to carry jsonschema.
    assert wrapper._extras(["--connector", "bigquery", "maintain", "check"]) == [
        "bigquery",
        "ossie",
    ]
    assert wrapper._extras(["--connector", "snowflake", "explore", "cluster", "o"]) == [
        "snowflake",
        "cluster",
    ]
    assert wrapper._extras(["semantic", "define", "--edits-file", "edits.json"]) == [
        "duckdb",
        "semantic",
    ]


# SLayer is too heavy to install on a guess, so it is the one extra that follows
# the config: `semantic slayer` always, and a command that reads the semantic layer
# only where `semantic.vendor` is `slayer` (#596, #598).
@pytest.mark.parametrize(
    ("argv", "vendor", "expected"),
    [
        (["semantic", "slayer", "define", "--edits-file", "e.json"], None, ["slayer"]),
        (["semantic", "slayer", "plan"], "dbt", ["slayer"]),
        (["maintain", "check"], "slayer", ["ossie", "slayer"]),
        (["maintain", "snapshot"], "slayer", ["ossie", "slayer"]),
        (["maintain", "semantic"], "slayer", ["ossie", "slayer"]),
        (["maintain", "grain"], "slayer", ["slayer"]),
        (["maintain", "reconcile"], "slayer", ["slayer"]),
        (["--connector", "bigquery", "maintain", "schema"], "slayer", ["slayer"]),
        # `explore semantic` reads the layer on every mode, and an `explore`
        # command folds it in where `--use-project` asks.
        (["explore", "semantic"], "slayer", ["ossie", "slayer", "semantic-api"]),
        (
            ["explore", "semantic", "list", "--metric", "orders.revenue"],
            "slayer",
            ["ossie", "slayer", "semantic-api"],
        ),
        # SLayer renders `query` and `values` itself, so both take it and
        # neither takes MetricFlow (#685).
        (
            ["explore", "semantic", "query", "orders.revenue"],
            "slayer",
            ["ossie", "slayer", "semantic-api"],
        ),
        (
            ["explore", "semantic", "values", "orders.status"],
            "slayer",
            ["ossie", "slayer", "semantic-api"],
        ),
        # A SLayer plan is validated again as `transform apply` writes it.
        (["transform", "apply"], "slayer", ["slayer"]),
        (["explore", "map", "--use-project"], "slayer", ["slayer"]),
        (["explore", "relationships", "--use-project"], "slayer", ["slayer"]),
        (["explore", "profile", "o", "--use-project"], "slayer", ["slayer"]),
        # Never on a guess: no vendor, or another one, installs no SLayer.
        (["maintain", "check"], None, ["ossie"]),
        (["maintain", "check"], "ossie", ["ossie"]),
        (["maintain", "check"], "dbt", ["ossie"]),
        (["explore", "semantic"], "ossie", ["ossie", "semantic-api"]),
        (["explore", "map", "--use-project"], None, []),
        (["transform", "apply"], "dbt", []),
        # A command that does not read the layer installs nothing for it.
        (["explore", "inventory"], "slayer", []),
        (["explore", "map"], "slayer", []),
        (["transform", "plan", "x"], "slayer", []),
    ],
)
def test_the_slayer_extra_follows_the_configured_vendor(
    wrapper, argv, vendor, expected
):
    assert wrapper._feature_extras(argv, vendor) == expected


# Cube follows the same config read for the same commands (#910): its extra is
# light, but it is named so a Cube layer's commands resolve what the layer needs,
# and a Cube `query` or `values` never takes MetricFlow.
@pytest.mark.parametrize(
    ("argv", "vendor", "expected"),
    [
        (["maintain", "check"], "cube", ["ossie", "cube"]),
        (["maintain", "grain"], "cube", ["cube"]),
        (["explore", "semantic"], "cube", ["ossie", "cube", "semantic-api"]),
        (
            ["explore", "semantic", "query", "orders.revenue"],
            "cube",
            ["ossie", "cube", "semantic-api"],
        ),
        (
            ["explore", "semantic", "values", "orders.status"],
            "cube",
            ["ossie", "cube", "semantic-api"],
        ),
        # `--api` (#914): Cube executes, and the same extras carry the request.
        (
            ["explore", "semantic", "query", "orders.revenue", "--api"],
            "cube",
            ["ossie", "cube", "semantic-api"],
        ),
        (
            ["explore", "semantic", "list", "--api"],
            "cube",
            ["ossie", "cube", "semantic-api"],
        ),
        (["maintain", "reconcile"], "cube", ["cube"]),
        (["maintain", "semantic"], "cube", ["ossie", "cube"]),
        (["explore", "map", "--use-project"], "cube", ["cube"]),
        (["explore", "relationships", "--use-project"], "cube", ["cube"]),
        (["transform", "apply"], "cube", ["cube"]),
        # Authoring always takes it, as `semantic slayer` takes its own (#911).
        (["semantic", "cube", "plan"], "cube", ["cube"]),
        (["semantic", "cube", "define"], None, ["cube"]),
        # Not on another vendor, and not for a command that reads no layer.
        (["explore", "map", "--use-project"], "slayer", ["slayer"]),
        (["explore", "inventory"], "cube", []),
        (["explore", "map"], "cube", []),
    ],
)
def test_the_cube_extra_follows_the_configured_vendor(wrapper, argv, vendor, expected):
    assert wrapper._feature_extras(argv, vendor) == expected


@pytest.mark.parametrize(
    ("argv", "vendor", "expected"),
    [
        (
            ["explore", "semantic", "list"],
            "databricks",
            ["ossie", "metric-views", "semantic-api"],
        ),
        # A Metric View query is SQL over the view: MetricFlow is never installed.
        (
            ["explore", "semantic", "query", "orders.revenue"],
            "databricks",
            ["ossie", "metric-views", "semantic-api"],
        ),
        (["maintain", "grain"], "databricks", ["metric-views"]),
        (
            ["explore", "profile", "a.b.c", "--use-project"],
            "databricks",
            ["metric-views"],
        ),
        (["transform", "apply"], "databricks", ["metric-views"]),
        # Authoring validates with the reader's port of the rules (#1258), so it
        # takes the extra whatever the configured vendor says.
        (["semantic", "databricks", "define"], "databricks", ["metric-views"]),
        (["semantic", "databricks", "plan"], None, ["metric-views"]),
        # The Ossie bridge (#1260) reads its source with a pure-Python port, so
        # its flags add nothing to the target's own extra.
        (
            ["semantic", "databricks", "plan", "--from-ossie", "m.yaml", "--fact", "o"],
            "databricks",
            ["metric-views"],
        ),
        # Not for a command that reads no layer, and never from the connector name.
        (["explore", "inventory"], "databricks", []),
        (["explore", "map"], "databricks", []),
        (["maintain", "grain"], "dbt", []),
    ],
)
def test_the_metric_views_extra_follows_the_configured_vendor(
    wrapper, argv, vendor, expected
):
    assert wrapper._feature_extras(argv, vendor) == expected


@pytest.mark.parametrize(
    ("argv", "vendor", "expected"),
    [
        (
            ["explore", "semantic", "list"],
            "snowflake",
            ["ossie", "semantic-views", "semantic-api"],
        ),
        # A Semantic View query is a `SEMANTIC_VIEW()` clause Snowflake runs:
        # MetricFlow is never installed.
        (
            ["explore", "semantic", "query", "sales.orders.revenue"],
            "snowflake",
            ["ossie", "semantic-views", "semantic-api"],
        ),
        (["maintain", "grain"], "snowflake", ["semantic-views"]),
        (
            ["explore", "relationships", "--use-project"],
            "snowflake",
            ["semantic-views"],
        ),
        (["transform", "apply"], "snowflake", ["semantic-views"]),
        # Authoring validates with the reader's port of the rules (#1292), so it
        # takes the extra whatever the configured vendor says.
        (["semantic", "snowflake", "define"], "snowflake", ["semantic-views"]),
        (["semantic", "snowflake", "plan"], None, ["semantic-views"]),
        # Not for a command that reads no layer, and never from the connector
        # name: `connector: snowflake` with `vendor: dbt` takes nothing here.
        (["explore", "inventory"], "snowflake", []),
        (["explore", "map"], "snowflake", []),
        (["maintain", "grain"], "dbt", []),
    ],
)
def test_the_semantic_views_extra_follows_the_configured_vendor(
    wrapper, argv, vendor, expected
):
    assert wrapper._feature_extras(argv, vendor) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("semantic:\n  vendor: slayer\n", "slayer"),
        ("connector: duckdb\nsemantic:\n    vendor: 'SLayer'  # pinned\n", "slayer"),
        (
            "semantic:\n  slayer:\n    base_dir: s\n    vendor: nope\n"
            "  vendor: slayer\n",
            "slayer",
        ),
        ('semantic:  # the layer\n  vendor: "ossie"\n', "ossie"),
        # A `vendor:` that is not semantic's own child is not semantic.vendor.
        ("semantic:\n  slayer:\n    vendor: slayer\n", None),
        ("duckdb:\n  vendor: slayer\nsemantic:\n  deployment: local\n", None),
        ("vendor: slayer\n", None),
        # Flow style is not read; the engine refuses by name instead.
        ("semantic: {vendor: slayer}\n", None),
        ("", None),
    ],
)
def test_the_vendor_is_read_from_the_nested_block(wrapper, tmp_path, text, expected):
    config = tmp_path / "config.yml"
    config.write_text(text, encoding="utf-8")
    assert wrapper._semantic_vendor_from_config(config) == expected


def test_extras_read_the_vendor_from_the_walked_up_config(
    wrapper, tmp_path, monkeypatch
):
    """The vendor comes from the same file the connector does, found the same
    way, so a run from a subdirectory installs what the project needs."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: snowflake\nsemantic:\n  vendor: slayer\n"
        "  slayer:\n    base_dir: s\n    models: [models/w/o.yaml]\n",
        encoding="utf-8",
    )
    nested = tmp_path / "models" / "staging"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)

    assert wrapper._extras(["maintain", "check"]) == ["snowflake", "ossie", "slayer"]
    assert wrapper._extras(["explore", "inventory"]) == ["snowflake"]


def test_extras_read_the_config_root_when_one_is_named(wrapper, tmp_path, monkeypatch):
    """`--config-root` names the configuration, as the engine reads it (#2143):
    its connector and vendor pick the extras, not the project's own file, and
    a directory without one falls back to nothing rather than to the project."""

    project = tmp_path / "head"
    (project / ".dex").mkdir(parents=True)
    (project / ".dex" / "config.yml").write_text(
        "connector: duckdb\n", encoding="utf-8"
    )
    base = tmp_path / "base"
    (base / ".dex").mkdir(parents=True)
    (base / ".dex" / "config.yml").write_text(
        "connector: snowflake\nsemantic:\n  vendor: slayer\n"
        "  slayer:\n    base_dir: s\n    models: [models/w/o.yaml]\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    argv = ["--repo-root", "head", "--config-root", "base", "maintain", "check"]
    assert wrapper._extras(argv) == ["snowflake", "ossie", "slayer"]
    assert wrapper._extras(["--repo-root", "head", "maintain", "check"])[0] == "duckdb"
    assert wrapper._config_for(["--config-root", "missing"], tmp_path) is None


def test_the_semantic_views_vendor_and_the_connector_are_kept_apart(
    wrapper, tmp_path, monkeypatch
):
    """`connector: snowflake` names the warehouse extra and `vendor: snowflake`
    the Semantic View dialect engine (#1296): read from one walked-up config,
    a governed query takes both, and a command that reads no layer takes only
    the connector's."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: snowflake\nsemantic:\n  vendor: snowflake\n"
        "  snowflake:\n    files: [views/sales.yaml]\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    query = ["explore", "semantic", "query", "sales.orders.revenue"]
    assert wrapper._extras(query) == [
        "snowflake",
        "ossie",
        "semantic-views",
        "semantic-api",
    ]
    assert wrapper._extras(["maintain", "check"]) == [
        "snowflake",
        "ossie",
        "semantic-views",
    ]
    assert wrapper._extras(["explore", "inventory"]) == ["snowflake"]


def test_the_workspace_deployment_takes_the_metric_views_and_connector_extras(
    wrapper, tmp_path, monkeypatch
):
    """`semantic.deployment: databricks_workspace` (#1364) configures no file:
    every `explore semantic` command still takes the Metric View reader and the
    Databricks connector, and so does `--use-hosted-semantic-layer`, which reads
    the deployed views' joins and keys through that reader."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: databricks\nsemantic:\n  vendor: databricks\n"
        "  deployment: databricks_workspace\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    for mode in ("list", "values", "query"):
        assert wrapper._extras(["explore", "semantic", mode, "orders.x"]) == [
            "databricks",
            "ossie",
            "metric-views",
            "semantic-api",
        ], mode
    for command in ("relationships", "map"):
        assert wrapper._extras(["explore", command, "--use-hosted-semantic-layer"]) == [
            "databricks",
            "metric-views",
        ], command
    assert wrapper._extras(["explore", "relationships"]) == ["databricks"]


# Configured projects take Dagster on every command.
@pytest.mark.parametrize(
    ("argv", "vendor", "expected"),
    [
        (["explore", "inventory"], None, ["dagster"]),
        (["--connector", "snowflake", "maintain", "check"], None, ["ossie", "dagster"]),
        (["explore", "cluster", "orders"], None, ["cluster", "dagster"]),
        (["transform", "build", "--target", "dev"], None, ["dagster"]),
        (["maintain", "check"], "slayer", ["ossie", "slayer", "dagster"]),
        (
            ["explore", "semantic", "query", "orders"],
            None,
            ["ossie", "semantic-api", "semantic", "dagster"],
        ),
        (["semantic", "cube", "plan"], "cube", ["cube", "dagster"]),
    ],
)
def test_the_dagster_extra_follows_the_configured_orchestration_vendor(
    wrapper, argv, vendor, expected
):
    assert wrapper._feature_extras(argv, vendor, "dagster") == expected


_ARGVS = [
    ["explore", "inventory"],
    ["explore", "cluster", "orders"],
    ["explore", "map", "--use-project"],
    ["explore", "semantic", "query", "orders"],
    ["explore", "semantic", "list", "--api"],
    ["maintain", "check"],
    ["maintain", "grain"],
    ["transform", "apply"],
    ["transform", "build", "--target", "dev"],
    ["semantic", "define", "--edits-file", "e.json"],
    ["semantic", "slayer", "plan"],
    ["semantic", "cube", "plan"],
]


@pytest.mark.parametrize("orchestration", [None, "airflow", "prefect", "dagsterx"])
@pytest.mark.parametrize("vendor", [None, "dbt", "slayer", "cube", "snowflake"])
def test_without_dagster_configured_the_extras_are_exactly_today_s(
    wrapper, vendor, orchestration
):
    """With no `orchestration.vendor`, or another one, nothing moves: the answer
    is the command's own, which the tables above pin for every command."""

    for argv in _ARGVS:
        resolved = wrapper._feature_extras(argv, vendor, orchestration)
        assert resolved == wrapper._feature_extras(argv, vendor), argv
        assert "dagster" not in resolved, argv


@pytest.mark.parametrize(
    ("text", "semantic", "orchestration"),
    [
        ("orchestration:\n  vendor: dagster\n", None, "dagster"),
        ("orchestration:  # runs\n    vendor: 'Dagster'  # pinned\n", None, "dagster"),
        (
            "connector: duckdb\nsemantic:\n  vendor: cube\n"
            "orchestration:\n  dagster:\n    vendor: nope\n  vendor: dagster\n",
            "cube",
            "dagster",
        ),
        # Each block's `vendor:` is its own: neither is read as the other.
        ("semantic:\n  vendor: dagster\n", "dagster", None),
        ("orchestration:\n  vendor: slayer\n", None, "slayer"),
        # Not a first-level child, not under the block, or not block style.
        ("orchestration:\n  dagster:\n    vendor: dagster\n", None, None),
        ("vendor: dagster\n", None, None),
        ("orchestration: {vendor: dagster}\n", None, None),
        ("", None, None),
    ],
)
def test_the_orchestration_vendor_is_read_from_its_own_block(
    wrapper, tmp_path, text, semantic, orchestration
):
    config = tmp_path / "config.yml"
    config.write_text(text, encoding="utf-8")
    assert wrapper._orchestration_vendor_from_config(config) == orchestration
    assert wrapper._semantic_vendor_from_config(config) == semantic


def test_extras_read_the_orchestration_vendor_from_the_walked_up_config(
    wrapper, tmp_path, monkeypatch
):
    """The orchestration vendor comes from the same file the connector and the
    semantic vendor do, found the same way, so a run from a subdirectory installs
    what the project needs."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: snowflake\nsemantic:\n  vendor: slayer\n"
        "orchestration:\n  vendor: dagster\n",
        encoding="utf-8",
    )
    nested = tmp_path / "models" / "staging"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)

    assert wrapper._extras(["explore", "inventory"]) == ["snowflake", "dagster"]
    assert wrapper._extras(["maintain", "check"]) == [
        "snowflake",
        "ossie",
        "slayer",
        "dagster",
    ]

    # --repo-root names where the config is, as it does for the connector.
    elsewhere = tmp_path.parent / f"{tmp_path.name}-elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    assert wrapper._extras(["explore", "inventory"]) == ["duckdb"]
    assert wrapper._extras(["--repo-root", str(tmp_path), "explore", "inventory"]) == [
        "snowflake",
        "dagster",
    ]


def test_warm_resolves_the_dagster_extra(monkeypatch, capsys, tmp_path):
    """`--warm` resolves through `_extras`, so it warms the environment an
    orchestrated project's next command asks for."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\norchestration:\n  vendor: dagster\n", encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path)
    module = _wrapper()
    monkeypatch.setattr(module.shutil, "which", lambda _name: "/usr/local/bin/uv")
    monkeypatch.setattr(module, "_uv_ca_warning", lambda: None)
    commands = []

    def _run(cmd, **_kw):
        commands.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(module.subprocess, "run", _run)
    monkeypatch.setattr(module.sys, "argv", ["run.py", "--warm"])

    assert module.main() == 0
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["data"]["extras"] == ["duckdb", "dagster"]
    assert any("exmergo-dex-core[duckdb,dagster]" in arg for arg in commands[0])


@pytest.mark.parametrize(
    ("vendor", "expected"),
    [("dbt", []), ("slayer", []), ("snowflake", ["semantic-views"])],
)
def test_the_hosted_flag_takes_a_reader_only_where_the_warehouse_holds_the_layer(
    wrapper, vendor, expected
):
    """Under dbt the flag reads dbt Cloud, which needs no reader here; SLayer's
    extra is too heavy to take for a flag that cannot read it."""

    argv = ["explore", "map", "--use-hosted-semantic-layer"]
    assert wrapper._feature_extras(argv, vendor) == expected


def test_a_flag_value_is_never_read_as_the_mode(wrapper):
    """The peek has to consume value-taking flags, or `--metric query` reads as
    `explore semantic query` and installs MetricFlow for a catalog read. Worse in
    the other direction: a value that lands where the mode goes can hide a mode
    that needed the renderer."""

    assert wrapper._feature_extras(["explore", "semantic", "--metric", "query"]) == [
        "ossie",
        "semantic-api",
    ]
    assert wrapper._feature_extras(
        ["explore", "semantic", "list", "--for-dimension", "values"]
    ) == ["ossie", "semantic-api"]
    # And the connection flags still do not shift the group and subcommand.
    assert wrapper._feature_extras(
        ["--connector", "bigquery", "explore", "cluster", "orders"]
    ) == ["cluster"]


def test_every_value_flag_the_semantic_parser_defines_is_consumed(wrapper):
    """Structural, against the real parser rather than a list kept by hand.

    A value-taking flag added to `explore semantic` and forgotten here does not
    break anything visibly: it shifts the bare tokens by one, and the wrapper picks
    its extras from the wrong word. Reading the parser is what makes that a failing
    test rather than a silent wrong install.
    """

    from exmergo_dex_core.cli import _build_parser

    parser = _build_parser()
    subparser = _semantic_subparser(parser)
    missing = [
        option
        for action in subparser._actions
        if action.nargs != 0 and action.option_strings
        for option in action.option_strings
        if option.startswith("--") and option not in wrapper._VALUE_FLAGS
    ]
    assert missing == [], (
        f"these `explore semantic` flags take a value and the wrapper does not "
        f"consume them, so their values can be read as the mode: {missing}"
    )


def _semantic_subparser(parser):
    """The `explore semantic` subparser, dug out of the built parser.

    Two levels of subparsers (group, then subcommand), and argparse exposes them
    only through the action's `choices`, which is why this is a walk rather than a
    lookup.
    """

    import argparse

    def subactions(target):
        return [a for a in target._actions if isinstance(a, argparse._SubParsersAction)]

    for action in subactions(parser):
        group = action.choices.get("explore")
        if group is None:
            continue
        for inner in subactions(group):
            if "semantic" in inner.choices:
                return inner.choices["semantic"]
    raise AssertionError("no `explore semantic` subparser found")


# --- what the wrapper hands the engine -----------------------------------------
#
# The wrapper is the one process that sits between the agent's environment and
# the engine, so it is where the engine's inputs get narrowed: the package it
# installs comes from where the wrapper lives, and the environment it passes on
# leaves out credentials the engine never reads.


def test_a_skill_dir_from_the_environment_cannot_redirect_the_engine(
    wrapper, tmp_path, monkeypatch
):
    """`CLAUDE_SKILL_DIR` pointing at another tree with a `packages/dex-core` two
    levels up changes nothing: the harness already used it to find this file, and
    reading it again would let the environment choose which code uv installs."""

    decoy_skill = tmp_path / "decoy" / "skills" / "explore"
    decoy_skill.mkdir(parents=True)
    (tmp_path / "decoy" / "packages" / "dex-core").mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_SKILL_DIR", str(decoy_skill))

    spec = wrapper._engine_spec("duckdb")

    real = (SKILLS.parent / "packages" / "dex-core").resolve()
    assert spec == ["--with", f"exmergo-dex-core[duckdb] @ {real.as_uri()}"]


def test_the_child_env_withholds_unread_credentials_and_keeps_discovery(
    wrapper, monkeypatch
):
    for name, value in {
        "CLICKHOUSE_CLOUD_API_KEY": "control-plane-key",
        "GITHUB_TOKEN": "ghp_not_real",
        "VIRTUAL_ENV": "/somewhere/.venv",
        "DATABASE_URL": "postgresql://dex_ro@localhost/app",
        "SNOWFLAKE_PRIVATE_KEY_FILE": "/keys/k.p8",
    }.items():
        monkeypatch.setenv(name, value)

    env = wrapper._child_env()

    for withheld in ("CLICKHOUSE_CLOUD_API_KEY", "GITHUB_TOKEN", "VIRTUAL_ENV"):
        assert withheld not in env
    assert env["DATABASE_URL"] == "postgresql://dex_ro@localhost/app"
    assert env["SNOWFLAKE_PRIVATE_KEY_FILE"] == "/keys/k.p8"
    assert env["PATH"] == os.environ["PATH"]
    # `dex procedure --against-latest` names the plugin as the upgrade (#1631).
    assert env["DEX_INSTALL_ROUTE"] == "skill"
    # A copy: the wrapper's own environment is left as it was found.
    assert os.environ["GITHUB_TOKEN"] == "ghp_not_real"  # noqa: S105 (a dummy)
    assert os.environ["VIRTUAL_ENV"] == "/somewhere/.venv"


def test_the_child_env_names_the_skill_directory_of_this_wrapper(wrapper, monkeypatch):
    """`dex init` reads this to report the skills as installed when a shell shim
    called the wrapper and the host set none of its own variables. It comes from
    the wrapper's path, not the environment, so it cannot be redirected."""

    monkeypatch.setenv(wrapper.SKILL_DIR_ENV, "/elsewhere/skills")
    env = wrapper._child_env()

    assert env[wrapper.SKILL_DIR_ENV] == str((SKILLS / "explore").resolve())


@pytest.mark.parametrize("argv", [["explore", "inventory"], ["--warm"]])
def test_both_ways_into_uv_carry_the_child_env(argv, monkeypatch):
    """The exec that runs a command and the warm-up's subprocess both get the
    narrowed environment. A path that fell back to inheriting would hand the
    engine, or the uv resolving it, everything the agent's shell holds."""

    module = _wrapper()
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_not_real")
    monkeypatch.setenv("DATABASE_URL", "postgresql://dex_ro@localhost/app")
    monkeypatch.setattr(module.shutil, "which", lambda _name: "/usr/local/bin/uv")
    envs: list[dict[str, str]] = []
    # The wrapper execs on POSIX and spawns through `subprocess.call` elsewhere,
    # and warms through `subprocess.run` everywhere. All three are intercepted,
    # so the environment is asserted on whichever branch this platform takes,
    # rather than forcing one by setting `os.name`, which `module.os` shares
    # with the whole process and pathlib reads to choose its path class.
    monkeypatch.setattr(
        module.os, "execvp", lambda *_a: pytest.fail("exec bypassed the child env")
    )
    monkeypatch.setattr(
        module.os, "execvpe", lambda _file, _cmd, env: envs.append(env) or None
    )
    monkeypatch.setattr(
        module.subprocess,
        "call",
        lambda _cmd, **kwargs: envs.append(kwargs.get("env")) or 0,
    )
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda cmd, **kwargs: (
            envs.append(kwargs.get("env"))
            or subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        ),
    )
    monkeypatch.setattr(module.sys, "argv", ["run.py", *argv])
    # The uv version probe is its own subprocess, asserted separately below.
    monkeypatch.setattr(module, "_uv_ca_warning", lambda: None)

    assert module.main() == 0
    assert len(envs) == 1 and envs[0] is not None
    assert "GITHUB_TOKEN" not in envs[0]
    assert envs[0]["DATABASE_URL"] == "postgresql://dex_ro@localhost/app"


@pytest.mark.parametrize(
    ("reported", "warns"),
    [
        ("uv 0.13.1 (62faed335 2026-10-13 aarch64-apple-darwin)", True),
        ("uv 0.9.30", True),
        ("uv 0.13.4 (7456b60bc 2026-10-20 aarch64-apple-darwin)", False),
        ("uv 0.14.0", False),
        ("uv 1.0.0", False),
        ("", False),
        ("uv something-unparseable", False),
    ],
)
def test_a_uv_that_trusts_the_withdrawn_ca_roots_is_named(monkeypatch, reported, warns):
    """A uv older than 0.13.4 still vendors the emSign roots withdrawn after the
    eMudhra key incident. The wrapper says so and names the update, and it stays
    silent on a version it cannot read rather than guessing about it."""

    module = _wrapper()
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout=reported),
    )
    warning = module._uv_ca_warning()
    if warns:
        assert warning is not None and "uv self update" in warning
        assert reported.split()[1] in warning
    else:
        assert warning is None


def test_a_stale_uv_is_reported_on_stderr_and_never_on_stdout(monkeypatch, capsys):
    """stdout carries exactly one envelope, the engine's, so the warning for a
    command run goes to stderr; only `--warm`, whose envelope is the wrapper's
    own, carries it in `warnings`."""

    module = _wrapper()
    monkeypatch.setattr(module.shutil, "which", lambda _name: "/usr/local/bin/uv")
    monkeypatch.setattr(module, "_uv_ca_warning", lambda: "uv 0.13.1 trusts ...")
    monkeypatch.setattr(module.os, "execvpe", lambda *_a: None)
    monkeypatch.setattr(module.subprocess, "call", lambda *_a, **_kw: 0)
    monkeypatch.setattr(module.sys, "argv", ["run.py", "explore", "inventory"])

    assert module.main() == 0
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "uv 0.13.1 trusts" in captured.err

    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
    )
    monkeypatch.setattr(module.sys, "argv", ["run.py", "--warm"])
    assert module.main() == 0
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["warnings"] == ["uv 0.13.1 trusts ..."]


def test_a_failed_warm_up_puts_none_of_uv_s_stderr_in_the_envelope(monkeypatch, capsys):
    """uv's stderr can quote an index URL, a proxy, or a token, and the wrapper
    is stdlib-only with no redaction of its own, so a failed warm-up reports a
    fixed message and nothing uv said, nor the engine spec."""

    module = _wrapper()
    monkeypatch.setattr(module.shutil, "which", lambda _name: "/usr/local/bin/uv")
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(
            cmd, 1, stdout="", stderr="error: token=abc https://u:pw@index/simple"
        ),
    )
    monkeypatch.setattr(module.sys, "argv", ["run.py", "--warm"])

    assert module.main() == 1
    out = capsys.readouterr().out
    assert "abc" not in out and "pw@" not in out
    envelope = json.loads(out)
    assert envelope["reason"] == "prerequisite"
    assert envelope["errors"] == [
        "warm-up could not install the connector extra; re-run with uv directly "
        "to see why"
    ]


@pytest.mark.parametrize("status", ["ok", "error"])
def test_wrapper_envelope_matches_engine(wrapper, status):
    """Bootstrap responses obey the same contract as installed-engine responses."""
    from exmergo_dex_core.envelope import Envelope

    fields = {
        "data": {"connector": "duckdb"} if status == "ok" else {},
        "errors": ["uv is required"] if status == "error" else [],
        "reason": "prerequisite" if status == "error" else None,
    }
    actual = json.loads(wrapper._envelope(status, **fields))
    expected = Envelope(status=status, **fields).model_dump(mode="json")
    assert actual == expected


def test_the_engine_runs_on_a_supported_python(monkeypatch):
    """The PEP 723 header picks the interpreter for the wrapper alone; the engine
    runs in a second uv environment, which picks its own. Without the range there,
    a machine whose newest Python is 3.15 builds the engine on 3.15 and fails on
    dependencies that ship no wheels for it (#1134)."""

    module = _wrapper()
    header = WRAPPERS[0].read_text(encoding="utf-8").splitlines()[1]
    assert header == f'# requires-python = "{module.SUPPORTED_PYTHON}"'

    monkeypatch.delenv("UV_PYTHON", raising=False)
    cmd = module._uv_run(["--with", "engine"], ["python", "-V"])
    assert cmd == [
        "uv",
        "run",
        "--no-project",
        "--project",
        str((SKILLS / "explore" / "scripts").resolve()),
        "--python",
        module.SUPPORTED_PYTHON,
        "--with",
        "engine",
        "python",
        "-V",
    ]


@pytest.mark.parametrize("argv", [["explore", "inventory"], ["--warm"]])
def test_the_engine_starts_without_the_working_directory_on_its_path(argv, monkeypatch):
    """`-m` and `-c` both put the working directory first on the import path, and
    for the engine that is the repository it was asked to read."""

    module = _wrapper()
    commands: list[list[str]] = []
    monkeypatch.setattr(module.shutil, "which", lambda _name: "/usr/local/bin/uv")
    monkeypatch.setattr(module, "_uv_ca_warning", lambda: None)
    monkeypatch.setattr(
        module.os, "execvpe", lambda _file, cmd, _env: commands.append(cmd)
    )
    monkeypatch.setattr(
        module.subprocess, "call", lambda cmd, **_kwargs: commands.append(cmd) or 0
    )
    monkeypatch.setattr(
        module.subprocess,
        "run",
        lambda cmd, **_kwargs: (
            commands.append(cmd)
            or subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        ),
    )
    monkeypatch.setattr(module.sys, "argv", ["run.py", *argv])

    assert module.main() == 0
    (command,) = commands
    assert command[command.index("python") + 1] == "-P"


@pytest.mark.skipif(shutil.which("uv") is None, reason="needs uv on PATH")
@pytest.mark.parametrize("name", ["uv.toml", "pyproject.toml"])
def test_uv_takes_no_settings_from_the_working_directory(wrapper, tmp_path, name):
    """uv is asked which settings it resolved, and runs nothing."""

    index = "http://127.0.0.1:9/simple"
    table = "" if name == "uv.toml" else "[tool.uv]\n"
    (tmp_path / name).write_text(f'{table}index-url = "{index}"\n', encoding="utf-8")
    command = wrapper._uv_run(["--with", "engine"], ["python", "-V"])
    command.insert(2, "--show-settings")

    def settings(cmd: list[str]) -> str:
        return subprocess.run(  # noqa: S603  (a fixed argv, no shell)
            cmd, cwd=tmp_path, capture_output=True, text=True, check=True
        ).stdout

    assert "127.0.0.1" not in settings(command)
    # The control: without `--project`, uv does read the file.
    at = command.index("--project")
    assert "127.0.0.1" in settings(command[:at] + command[at + 2 :])


def test_an_explicit_uv_python_is_left_to_stand(monkeypatch):
    module = _wrapper()
    monkeypatch.setenv("UV_PYTHON", "3.12")
    cmd = module._uv_run(["--with", "engine"], ["python", "-V"])
    assert "--python" not in cmd
    assert module._child_env()["UV_PYTHON"] == "3.12"


@pytest.mark.parametrize(
    "argv",
    [
        ["demo"],
        ["demo", "shop.duckdb"],
        ["transform", "init", "--orchestrator", "dagster"],
        ["transform", "init", "analytics", "--orchestrator=dagster"],
    ],
)
def test_dagster_before_config_exists(wrapper, argv):
    for vendor in (None, "dagster"):
        assert wrapper._feature_extras(argv, None, vendor).count("dagster") == 1
    assert "dagster" not in wrapper._feature_extras(["init", "shop", "--mode", "demo"])
