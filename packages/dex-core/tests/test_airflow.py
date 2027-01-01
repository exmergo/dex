"""The schedule-to-model mapping needs no optional Airflow imports."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from exmergo_dex_core.airflow import _groups, build_dags
from exmergo_dex_core.errors import ConfigurationError
from exmergo_dex_core.node_ids import manifest_node_label
from exmergo_dex_core.orchestration_schedule import load_schedule


def _model(name, *parents, **fields):
    return {
        "name": name,
        "resource_type": "model",
        "depends_on": {"nodes": list(parents)},
        **fields,
    }


def _labels(groups, nodes):
    return {
        clock: sorted(manifest_node_label(key, nodes.get(key)) for key in selected)
        for clock, selected in groups.items()
    }


def _cron(model, cron="0 5 * * *"):
    return (
        f'  - model: {model}\n    trigger: on_cron\n    cron: "{cron}"\n    tz: UTC\n'
    )


def _downstream(model):
    return f"  - model: {model}\n    trigger: downstream\n"


def _schedule(entries):
    return load_schedule("version: 1\nentries:\n" + entries)


def test_shared_parent_runs_once_per_clock_and_only_scheduled_models_are_selected():
    nodes = {
        "p": _model("parent"),
        "a": _model("a", "p"),
        "b": _model("b", "p"),
        "c": _model("c", "p"),
        "other": _model("other"),
    }
    schedule = _schedule("""  - model: parent
    trigger: downstream
  - model: a
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: b
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: c
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
  - model: other
    trigger: none
""")
    assert _labels(_groups(schedule, nodes), nodes) == {
        ("0 5 * * *", "UTC"): ["a", "b", "parent"],
        ("0 5 * * *", "Europe/Rome"): ["c", "parent"],
    }


@pytest.mark.parametrize(
    "parent",
    [
        "",
        "  - model: parent\n    trigger: none\n",
        "  - model: parent\n    trigger: on_cron\n"
        '    cron: "30 6 * * *"\n    tz: UTC\n',
    ],
)
def test_a_dependency_outside_the_dag_is_refused(parent):
    schedule = _schedule(
        parent
        + """  - model: child
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    )
    with pytest.raises(ConfigurationError, match=r"child depends on .*parent"):
        _groups(schedule, {"p": _model("parent"), "c": _model("child", "p")})


CLOCK = ("0 5 * * *", "UTC")


def _versions(latest):
    return {
        f"model.shop.customers.v{v}": _model(
            "customers", version=v, latest_version=latest
        )
        for v in (1, 2)
    }


def test_each_version_is_its_own_model():
    nodes = _versions(latest=2)
    schedule = _schedule(_cron("customers.v1") + _cron("customers.v2", "30 6 * * *"))
    assert _labels(_groups(schedule, nodes), nodes) == {
        CLOCK: ["customers.v1"],
        ("30 6 * * *", "UTC"): ["customers.v2"],
    }


def test_a_bare_name_is_the_version_dbt_resolves_it_to():
    # Not the greatest version: the one the project declares as its latest.
    nodes = _versions(latest=1)
    groups = _groups(_schedule(_cron("customers")), nodes)
    assert _labels(groups, nodes) == {CLOCK: ["customers.v1"]}


def test_a_version_with_a_dot_is_one_label():
    nodes = {
        "model.shop.customers.v1.5": _model(
            "customers", version=1.5, latest_version=1.5
        )
    }
    groups = _groups(_schedule(_cron("customers.v1.5")), nodes)
    assert _labels(groups, nodes) == {CLOCK: ["customers.v1.5"]}


def test_a_version_the_model_does_not_have_is_refused():
    with pytest.raises(ConfigurationError, match=r"customers\.v3.*missing"):
        _groups(_schedule(_cron("customers.v3")), _versions(latest=2))


def test_two_entries_for_one_version_are_refused():
    schedule = _schedule(_cron("customers") + _cron("customers.v2", "30 6 * * *"))
    with pytest.raises(ConfigurationError, match=r"customers.*customers\.v2"):
        _groups(schedule, _versions(latest=2))


def test_a_name_two_packages_share_is_refused_only_where_the_schedule_uses_it():
    nodes = {
        "model.shop.orders": _model("orders"),
        "model.vendor.orders": _model("orders"),
        "model.shop.mart": _model("mart"),
    }
    groups = _groups(_schedule(_cron("mart")), nodes)
    assert _labels(groups, nodes) == {CLOCK: ["mart"]}
    with pytest.raises(ConfigurationError, match="Ambiguous model orders"):
        _groups(_schedule(_cron("orders")), nodes)


def _chain(*between):
    """``base``, then each node of ``between``, then ``mart``."""

    nodes = {"model.shop.base": _model("base", "source.shop.raw.orders")}
    above = "model.shop.base"
    for key, node in between:
        nodes[key] = {**node, "depends_on": {"nodes": [above]}}
        above = key
    nodes["model.shop.mart"] = _model("mart", above)
    return nodes


SNAPSHOT = ("snapshot.shop.history", {"name": "history", "resource_type": "snapshot"})
EPHEMERAL = ("model.shop.shape", _model("shape", config={"materialized": "ephemeral"}))
THROUGH = pytest.mark.parametrize(
    "between",
    [[SNAPSHOT], [EPHEMERAL], [EPHEMERAL, SNAPSHOT]],
    ids=["snapshot", "ephemeral", "both"],
)


@THROUGH
def test_a_model_is_reached_through_a_node_the_schedule_cannot_name(between):
    nodes = _chain(*between)
    groups = _groups(_schedule(_cron("mart") + _downstream("base")), nodes)
    assert _labels(groups, nodes) == {CLOCK: ["base", "mart"]}
    # The edge Cosmos cannot draw, since the node between has no task.
    assert groups[CLOCK]["model.shop.mart"] == {"model.shop.base"}
    assert groups[CLOCK]["model.shop.base"] == set()


@THROUGH
@pytest.mark.parametrize(
    "base", ["", _cron("base", "30 6 * * *")], ids=["unscheduled", "other-clock"]
)
def test_a_refusal_reaches_through_a_node_the_schedule_cannot_name(between, base):
    with pytest.raises(ConfigurationError, match=r"mart depends on .*base"):
        _groups(_schedule(_cron("mart") + base), _chain(*between))


def test_a_seed_ends_the_walk():
    # dbt writes no ``nodes`` under a seed's ``depends_on``.
    nodes = {
        "seed.shop.rates": {
            "name": "rates",
            "resource_type": "seed",
            "depends_on": {"macros": []},
        },
        "model.shop.mart": _model("mart", "seed.shop.rates"),
    }
    groups = _groups(_schedule(_cron("mart")), nodes)
    assert _labels(groups, nodes) == {CLOCK: ["mart"]}


def test_the_named_manifest_is_read_and_never_a_newer_one(tmp_path):
    for path, text in {
        ".dex/config.yml": "dbt_project_dir: dbt\norchestration: {vendor: airflow}\n",
        "orchestration/dex_schedule.yml": "version: 1\nentries:\n" + _cron("mart"),
        "dbt/dbt_project.yml": "name: shop\nversion: '1.0'\nprofile: shop\n",
        "deploy/manifest.json": '{"nodes": {}}',
        "dbt/target/manifest.json": "not json",
    }.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text, encoding="utf-8")
    with pytest.raises(ConfigurationError, match="mart is missing from the dbt"):
        build_dags(
            tmp_path,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            profile_name="shop",
            target_name="prod",
            manifest_path="deploy/manifest.json",
        )


def test_unknown_model_is_refused():
    with pytest.raises(ConfigurationError, match=r"missing.*manifest"):
        _groups(_schedule("  - model: missing\n    trigger: none\n"), {})


def test_a_dagster_project_cannot_be_loaded_as_airflow(tmp_path):
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(
        "orchestration: {vendor: dagster}\n", encoding="utf-8"
    )
    with pytest.raises(ConfigurationError, match="vendor: airflow"):
        build_dags(
            tmp_path,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            profile_name="analytics",
            target_name="prod",
        )


# --- what build_dags refuses before any DAG -----------------------------------------


def _deployment(root, entries, nodes=None, project="dbt"):
    """A repository whose manifest holds ``nodes``, the project named ``shop``."""

    document = {"metadata": {"project_name": "shop"}, "nodes": nodes or {}}
    for path, text in {
        ".dex/config.yml": "dbt_project_dir: dbt\norchestration: {vendor: airflow}\n",
        "orchestration/dex_schedule.yml": "version: 1\nentries:\n" + entries,
        f"{project}/dbt_project.yml": "name: shop\nversion: '1.0'\nprofile: shop\n",
        f"{project}/target/manifest.json": json.dumps(document),
    }.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text, encoding="utf-8")
    return root


def _build(root, start_date=datetime(2026, 1, 1, tzinfo=UTC)):
    return build_dags(
        root, start_date=start_date, profile_name="shop", target_name="prod"
    )


def test_a_refusal_across_crons_names_both_models_and_their_crons(tmp_path):
    nodes = {
        "model.shop.stg": _model("stg"),
        "model.shop.mart": _model("mart", "model.shop.stg"),
    }
    entries = _cron("stg", "0 */4 * * *") + _cron("mart")
    with pytest.raises(ConfigurationError) as refused:
        _build(_deployment(tmp_path, entries, nodes))
    for said in ("mart runs on 0 5 * * * (UTC)", "stg on 0 */4 * * * (UTC)"):
        assert said in str(refused.value)


def test_a_package_model_with_no_entry_says_how_to_add_one(tmp_path):
    nodes = {
        "model.inbox.messages": _model("messages", package_name="inbox"),
        "model.shop.stg": _model("stg", package_name="shop"),
        "model.shop.mart": _model("mart", "model.inbox.messages", package_name="shop"),
        "model.shop.other": _model("other", "model.shop.stg", package_name="shop"),
    }
    with pytest.raises(ConfigurationError) as refused:
        _build(_deployment(tmp_path / "package", _cron("mart"), nodes))
    assert "mart depends on unscheduled model messages" in str(refused.value)
    assert "installed package inbox" in str(refused.value)
    assert "trigger: downstream" in str(refused.value)

    # The project's own model is no package's.
    with pytest.raises(ConfigurationError) as refused:
        _build(_deployment(tmp_path / "own", _cron("other"), nodes))
    assert "trigger: downstream" in str(refused.value)
    assert "package" not in str(refused.value)

    # The entry the refusal asks for is enough.
    groups = _groups(_schedule(_cron("mart") + _downstream("messages")), nodes, "shop")
    assert _labels(groups, nodes) == {CLOCK: ["mart", "messages"]}


def test_a_partitioned_model_is_refused(tmp_path):
    entries = _cron("mart") + "    partitions: {grain: day, start: '2026-01-01'}\n"
    nodes = {"model.shop.mart": _model("mart")}
    with pytest.raises(ConfigurationError, match="cannot render partitions for mart"):
        _build(_deployment(tmp_path, entries, nodes))


def test_a_start_date_without_a_time_zone_is_refused(tmp_path):
    root = _deployment(tmp_path, _cron("mart"), {"model.shop.mart": _model("mart")})
    with pytest.raises(ConfigurationError, match="start_date must be timezone-aware"):
        _build(root, start_date=datetime(2026, 1, 1))


def test_a_dbt_project_outside_the_repository_is_refused(tmp_path):
    nodes = {"model.shop.mart": _model("mart")}
    root = _deployment(tmp_path / "repo", _cron("mart"), nodes, "../elsewhere")
    (root / "dbt").symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    with pytest.raises(ConfigurationError, match="must be inside the repository"):
        _build(root)
