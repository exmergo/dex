"""Semantic authoring: define/update as plans, MetricFlow validation, apply."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.transform.semantic import validate_semantic_yaml
from exmergo_dex_core.transform.validate import EditValidationError

_VALID_SEMANTIC_YAML = """\
semantic_models:
  - name: customers
    description: Customer grain over stg_customers.
    model: ref('stg_customers')
    defaults:
      agg_time_dimension: signup_date
    entities:
      - name: customer
        type: primary
        expr: id
    dimensions:
      - name: email_domain
        type: categorical
      - name: signup_date
        type: time
        expr: cast('2020-01-01' as date)
        type_params:
          time_granularity: day
    measures:
      - name: customer_count
        agg: count
        expr: id

metrics:
  - name: customer_count
    label: Customer count
    type: simple
    type_params:
      measure: customer_count
"""


_RATIO_METRICS_YAML = """\
semantic_models:
  - name: pit_stops
    description: Pit stop grain.
    model: ref('stg_customers')
    entities:
      - name: stop
        type: primary
        expr: id
    measures:
      - name: clean_stop_seconds
        agg: sum
        expr: id
      - name: total_stops
        agg: count
        expr: id

metrics:
  - name: avg_clean_pit_stop_seconds
    label: Avg clean stop seconds
    type: ratio
    type_params:
      numerator: clean_stop_seconds
      denominator: total_stops
"""


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    return rc, json.loads(out)


def _payload_file(tmp_path: Path, content: str, name: str = "semantic.json") -> Path:
    payload = tmp_path / name
    payload.write_text(
        json.dumps(
            {"edits": [{"path": "models/semantic/customers.yml", "content": content}]}
        ),
        encoding="utf-8",
    )
    return payload


def test_semantic_define_creates_a_plan_not_a_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "customer count metric",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["diffs"] and envelope["diffs"][0]["op"] == "create"
    assert "transform apply" in envelope["data"]["next"]
    assert not any("structural check only" in w for w in envelope.get("warnings", []))
    assert not (dbt_project_dir / "models/semantic/customers.yml").exists()


def test_semantic_define_rejects_invalid_metricflow_yaml(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    bad = "metrics:\n  - name: revenue\n    type: nope\n    type_params: {}\n"
    payload = _payload_file(tmp_path, bad)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "bad",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert any("'nope' is not one of" in err for err in envelope["errors"])


def _plan_file(
    tmp_path: Path, capsys, content: str, verb: str = "semantic", command: str = "plan"
) -> tuple[int, dict]:
    """One whole semantic file through ``<verb> plan``, without dbt's parse."""

    payload = tmp_path / "sections.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/semantic/customers.yml",
                        "kind": "semantic_yml",
                        "content": content,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    return _run(
        [
            "--repo-root",
            str(tmp_path),
            verb,
            command,
            "x",
            "--no-parse",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )


@pytest.mark.parametrize(
    ("verb", "key", "written", "got"),
    [
        ("semantic", "metrics", "3", "int"),
        ("semantic", "semantic_models", "3", "int"),
        ("semantic", "models", "3", "int"),
        # Iterable, or false: read as entries, or as an absent section.
        ("semantic", "metrics", "{name: revenue, type: simple}", "dict"),
        ("semantic", "metrics", "{}", "dict"),
        # The same file through the verb that takes any kind.
        ("transform", "metrics", "3", "int"),
        ("transform", "models", "3", "int"),
    ],
)
def test_a_section_that_is_not_a_list_is_refused_by_file_and_key(
    verb: str,
    key: str,
    written: str,
    got: str,
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
):
    rc, envelope = _plan_file(tmp_path, capsys, f"{key}: {written}\n", verb)
    assert rc == 1
    assert envelope["reason"] == "request"
    assert envelope["errors"] == [
        f"models/semantic/customers.yml: '{key}' must be a list, got {got}"
    ]


@pytest.mark.parametrize(
    ("content", "said"),
    [
        ("metrics: [{name: [a]}]", "'metrics' needs a name that is text"),
        (
            "semantic_models: [{name: orders, model: ref('x'), measures: 3}]",
            "measures",
        ),
        (
            "semantic_models: [{name: orders, model: ref('x'), "
            "measures: [{name: [a], agg: sum}]}]",
            "measures",
        ),
        (
            "metrics: [{name: rate, type: derived, type_params: {metrics: 3}}]",
            "type_params",
        ),
    ],
)
def test_an_entry_of_the_wrong_shape_is_refused_by_file(
    content: str, said: str, dbt_project_dir: Path, tmp_path: Path, capsys
):
    pytest.importorskip("metricflow_semantic_interfaces")
    rc, envelope = _plan_file(tmp_path, capsys, content)
    assert rc == 1
    assert envelope["reason"] == "request"
    assert envelope["errors"][0].startswith("models/semantic/customers.yml: ")
    assert said in envelope["errors"][0]


@pytest.mark.parametrize(
    ("content", "wrong", "said"),
    [
        (
            "semantic_models: [{name: orders, model: ref('x'), measures: 3}]",
            ", measures: 3",
            "semantic model 'orders': measures must be a list, got int",
        ),
        (
            "metrics: [{name: rate, type: derived, type_params: {metrics: 3}}]",
            "metrics: 3",
            "metric 'rate': type_params.metrics must be a list, got int",
        ),
    ],
)
def test_a_list_inside_an_entry_is_checked_without_metricflow(
    content: str,
    wrong: str,
    said: str,
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
    monkeypatch,
):
    _without_metricflow(monkeypatch)
    rc, envelope = _plan_file(tmp_path, capsys, content)
    assert rc == 1
    assert envelope["reason"] == "request"
    assert envelope["errors"] == [f"models/semantic/customers.yml: {said}"]

    # Left out, the key is not one the structural check asks for.
    rc, envelope = _plan_file(tmp_path, capsys, content.replace(wrong, ""))
    assert rc == 0, envelope


def test_an_empty_section_is_an_absent_one(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    content = _VALID_SEMANTIC_YAML.partition("\nmetrics:")[0] + "metrics:\n"
    rc, envelope = _plan_file(tmp_path, capsys, content)
    assert rc == 0, envelope
    assert envelope["data"]["defined"] == ["customers"]


@pytest.mark.parametrize("command", ["define", "update", "plan"])
def test_invalid_yaml_by_file_and_line(
    command: str, dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _plan_file(tmp_path, capsys, "metrics: [\n", command=command)
    assert rc == 1
    assert envelope["reason"] == "request"
    assert "models/semantic/customers.yml: invalid YAML" in envelope["errors"][0]
    assert "line 2" in envelope["errors"][0]


def test_non_text_name_in_project_warns_without_blocking_another_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    (dbt_project_dir / "models" / "old.yml").write_text(
        "metrics: [{name: [a]}]\n", encoding="utf-8"
    )
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    assert any("models/old.yml" in w and "name" in w for w in envelope["warnings"])


@pytest.mark.parametrize("name", ["[]", "[bad]"])
def test_update_repairs_bad_name_beside_valid_definitions(
    name: str, dbt_project_dir: Path, tmp_path: Path, capsys
):
    path = dbt_project_dir / "models/semantic/customers.yml"
    path.parent.mkdir(exist_ok=True)
    path.write_text(_VALID_SEMANTIC_YAML + f"  - name: {name}\n", encoding="utf-8")
    edited = _VALID_SEMANTIC_YAML.replace("Customer count", "Count of customers")
    rc, envelope = _plan_file(tmp_path, capsys, edited, command="update")
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["customer_count"]
    assert envelope["data"]["unchanged"] == ["customers"]


@pytest.mark.parametrize("key", ["metrics", "semantic_models", "models"])
def test_a_bad_section_already_in_the_project_is_named_not_raised(
    key: str, dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Another file's `metrics: 3` is not this payload's to fix, so the plan is
    stored and says which file it could not check against. A payload that
    rewrites the file is the fix, so it says nothing of it. Nor is a root config
    file one: `dbt_project.yml` configures resources under the same keys, and a
    profile can have any name."""

    with (dbt_project_dir / "dbt_project.yml").open("a", encoding="utf-8") as config:
        config.write(f"{key}:\n  dex_test:\n    +enabled: true\n")
    with (dbt_project_dir / "profiles.yml").open("a", encoding="utf-8") as profiles:
        profiles.write(f"{key}:\n  target: dev\n  outputs: {{}}\n")
    semantic = dbt_project_dir / "models" / "semantic"
    semantic.mkdir(exist_ok=True)
    (semantic / "old.yml").write_text(f"{key}: 3\n", encoding="utf-8")
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    named = [w for w in envelope["warnings"] if "not a list" in w]
    assert len(named) == 1
    assert named[0].startswith(
        f"models/semantic/old.yml could not be read (not a list: {key})"
    )

    # A name the payload reads may be in that file, so the refusal names it too.
    unknown = _VALID_SEMANTIC_YAML.replace("measure: customer_count", "measure: gone")
    rc, envelope = _plan_file(tmp_path, capsys, unknown)
    assert rc == 1
    assert "unknown measure 'gone'" in envelope["errors"][0]
    assert f"old.yml could not be read (not a list: {key})" in envelope["errors"][0]

    (semantic / "old.yml").rename(semantic / "customers.yml")
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    assert not any("not a list" in w for w in envelope["warnings"])


@pytest.mark.parametrize("model", [None, "undocumented"])
def test_a_definition_is_not_written_into_a_bad_section(
    model: str | None, dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The splice would add the key a second time, and YAML keeps only the last."""

    path = "models/semantic/customers.yml"
    (dbt_project_dir / path).parent.mkdir(exist_ok=True)
    (dbt_project_dir / path).write_text("metrics: 3\n", encoding="utf-8")
    (dbt_project_dir / "models" / "undocumented.sql").write_text("select 1 as id\n")
    entry = {
        "kind": "metric",
        "path": path,
        "content": "name: customer_count\ntype: simple\n"
        "type_params:\n  measure: customer_count\n",
    }
    if model is not None:
        entry |= {"model": model, "content": "name: customer_count\nagg: count\n"}
    rc, envelope = _plan_definitions(tmp_path, capsys, [entry], "bad.json")
    assert rc == 1
    assert envelope["reason"] == "request"
    assert envelope["errors"] == [f"{path}: 'metrics' must be a list, got int"]


def test_semantic_define_requires_semantic_content(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    payload = _payload_file(tmp_path, "version: 2\nmodels:\n  - name: stg_customers\n")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"


def test_define_refuses_existing_name_update_requires_it(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    # Land the semantic model first: define + transform apply.
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "v1",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert envelope["status"] == "ok"
    rc, envelope = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["data"]["written"] == ["models/semantic/customers.yml"]
    assert (dbt_project_dir / "models/semantic/customers.yml").is_file()

    # Defining the same names again must point at update instead.
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "again",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "semantic update" in envelope["errors"][0]

    # Update of the now-existing names is accepted.
    updated = _VALID_SEMANTIC_YAML.replace("Customer count", "Count of customers")
    update_payload = _payload_file(tmp_path, updated, name="semantic-v2.json")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "update",
            "v2",
            "--edits-file",
            str(update_payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"


def test_update_refuses_unknown_name(dbt_project_dir: Path, tmp_path: Path, capsys):
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "update",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "semantic define" in envelope["errors"][0]


def test_ratio_metric_referencing_a_measure_names_the_fix(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    payload = _payload_file(tmp_path, _RATIO_METRICS_YAML)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "pit stop kpi",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "create_metric: true" in envelope["errors"][0]
    # Both unresolved inputs are reported in one round-trip.
    assert "numerator 'clean_stop_seconds'" in envelope["errors"][0]
    assert "denominator 'total_stops'" in envelope["errors"][0]


def test_ratio_metric_over_create_metric_measures_passes(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    fixed = _RATIO_METRICS_YAML.replace(
        "        agg: sum\n", "        agg: sum\n        create_metric: true\n"
    ).replace(
        "        agg: count\n",
        "        agg: count\n        create_metric: true\n",
    )
    payload = _payload_file(tmp_path, fixed)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "pit stop kpi",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"


def test_simple_metric_with_unknown_measure_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    bad = _VALID_SEMANTIC_YAML.replace(
        "      measure: customer_count", "      measure: nonexistent_measure"
    )
    payload = _payload_file(tmp_path, bad)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert "unknown measure 'nonexistent_measure'" in envelope["errors"][0]


def test_derived_metric_with_unknown_input_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    derived = (
        _VALID_SEMANTIC_YAML + "  - name: customer_count_doubled\n"
        "    label: Doubled\n"
        "    type: derived\n"
        "    type_params:\n"
        "      expr: missing_metric * 2\n"
        "      metrics:\n"
        "        - name: missing_metric\n"
    )
    payload = _payload_file(tmp_path, derived)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert "unknown metric 'missing_metric'" in envelope["errors"][0]


def test_references_resolve_across_edits_in_one_payload(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    measures_only = (
        _RATIO_METRICS_YAML.split("metrics:")[0]
        .replace(
            "        agg: sum\n", "        agg: sum\n        create_metric: true\n"
        )
        .replace(
            "        agg: count\n",
            "        agg: count\n        create_metric: true\n",
        )
    )
    ratio_only = "metrics:" + _RATIO_METRICS_YAML.split("metrics:")[1]
    payload = tmp_path / "two-edits.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {"path": "models/semantic/pit_stops.yml", "content": measures_only},
                    {"path": "models/semantic/pit_kpis.yml", "content": ratio_only},
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"


def test_define_clashes_with_an_implicit_create_metric_name(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    # A hand-written measure with create_metric: true implicitly declares a
    # metric; a define proposing that name must be refused as a collision.
    (dbt_project_dir / "models" / "semantic").mkdir(parents=True, exist_ok=True)
    (dbt_project_dir / "models" / "semantic" / "existing.yml").write_text(
        "semantic_models:\n"
        "  - name: laps\n"
        "    model: ref('stg_customers')\n"
        "    entities:\n"
        "      - name: lap\n"
        "        type: primary\n"
        "        expr: id\n"
        "    measures:\n"
        "      - name: lap_count\n"
        "        agg: count\n"
        "        expr: id\n"
        "        create_metric: true\n",
        encoding="utf-8",
    )
    clash = (
        "metrics:\n"
        "  - name: lap_count\n"
        "    label: Laps\n"
        "    type: simple\n"
        "    type_params:\n"
        "      measure: lap_count\n"
    )
    payload = _payload_file(tmp_path, clash)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert "already defined" in envelope["errors"][0]


def test_semantic_plan_accepts_mixed_new_and_existing_names(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    # Land the baseline, then evolve it and add a dependent helper in ONE call:
    # the mixed intent define/update each refuse.
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "v1",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    rc, envelope = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, envelope

    mixed = (
        _VALID_SEMANTIC_YAML.replace("Customer count", "Count of customers")
        + "  - name: customer_count_doubled\n"
        "    label: Doubled\n"
        "    type: derived\n"
        "    type_params:\n"
        "      expr: customer_count * 2\n"
        "      metrics:\n"
        "        - name: customer_count\n"
    )
    mixed_payload = _payload_file(tmp_path, mixed, name="mixed.json")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "plan",
            "evolve and extend",
            "--edits-file",
            str(mixed_payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["data"]["defined"] == ["customer_count_doubled"]
    # The label edit is a real change and stays `updated`. The semantic model
    # rides along in the same whole-file payload untouched, which is the noise
    # `unchanged` exists to separate out.
    assert envelope["data"]["updated"] == ["customer_count"]
    assert envelope["data"]["unchanged"] == ["customers"]


def test_define_reports_classification(dbt_project_dir: Path, tmp_path: Path, capsys):
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "v1",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["defined"] == ["customer_count", "customers"]
    assert envelope["data"]["updated"] == []


def test_semantic_rejects_model_sql_edits(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    payload = tmp_path / "mixed.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/staging/stg_x.sql",
                        "kind": "model_sql",
                        "content": "select 1\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"


def test_define_warns_when_project_lacks_a_time_spine(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert envelope["status"] == "ok"
    assert any("time spine" in w for w in envelope["warnings"])


def test_no_time_spine_warning_when_the_project_has_one(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    (dbt_project_dir / "models" / "metricflow_time_spine.sql").write_text(
        "select cast(range as date) as date_day\n"
        "from range(date '2020-01-01', date '2030-01-01', interval 1 day)\n",
        encoding="utf-8",
    )
    (dbt_project_dir / "models" / "metricflow_time_spine.yml").write_text(
        "version: 2\n"
        "models:\n"
        "  - name: metricflow_time_spine\n"
        "    time_spine:\n"
        "      standard_granularity_column: date_day\n"
        "    columns:\n"
        "      - name: date_day\n"
        "        granularity: day\n",
        encoding="utf-8",
    )
    payload = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "x",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert envelope["status"] == "ok"
    assert not any("time spine" in w for w in envelope["warnings"])


# --- cumulative period_agg (#730) --------------------------------------------

_PERIOD_AGG_WARNING = (
    "metric 'stars_from_history' is cumulative with no period_agg; MetricFlow "
    "defaults to 'first', so at week or month grain it reports each period's "
    "first day, not its last. Set period_agg: last for a running total."
)

_CUMULATIVE_YAML = """\
semantic_models:
  - name: repo_history
    description: Daily star counts.
    model: ref('stg_customers')
    defaults:
      agg_time_dimension: signup_date
    entities:
      - name: repo
        type: primary
        expr: id
    dimensions:
      - name: signup_date
        type: time
        expr: cast('2020-01-01' as date)
        type_params:
          time_granularity: day
    measures:
      - name: stars
        agg: sum
        expr: id

metrics:
  - name: stars_from_history
    label: Stars from history
    type: cumulative
    type_params:
      measure: stars
      cumulative_type_params:
        grain_to_date: month
{period_agg}  - name: star_events
    label: Star events
    type: simple
    type_params:
      measure: stars
"""


def _cumulative_yaml(*, period_agg: str | None) -> str:
    line = f"        period_agg: {period_agg}\n" if period_agg is not None else ""
    return _CUMULATIVE_YAML.format(period_agg=line)


def _author_semantic(tmp_path: Path, capsys, content: str, mode: str) -> dict:
    payload = _payload_file(tmp_path, content, name=f"{mode}-stars.json")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            mode,
            "stars",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    return envelope


def test_cumulative_metric_without_period_agg_warns(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """plan and define share `_semantic_plan`, so both name the default."""

    content = _cumulative_yaml(period_agg=None)
    for mode in ("plan", "define"):
        envelope = _author_semantic(tmp_path, capsys, content, mode)
        assert envelope["status"] == "ok"
        assert _PERIOD_AGG_WARNING in envelope["warnings"]
        assert not any(
            "star_events" in warning and "period_agg" in warning
            for warning in envelope["warnings"]
        )


def test_period_agg_set_and_a_simple_metric_do_not_warn(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    content = _cumulative_yaml(period_agg="last")
    for mode in ("plan", "define"):
        envelope = _author_semantic(tmp_path, capsys, content, mode)
        assert envelope["status"] == "ok"
        assert not any("period_agg" in warning for warning in envelope["warnings"])


# --- the unchanged class (#109) ----------------------------------------------


def _land_baseline(tmp_path: Path, capsys, content: str = _VALID_SEMANTIC_YAML) -> None:
    payload = _payload_file(tmp_path, content)
    _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "v1",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    rc, envelope = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, envelope


def _plan_with(tmp_path: Path, capsys, content: str, name: str) -> dict:
    payload = _payload_file(tmp_path, content, name=name)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "plan",
            "restate",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert rc == 0, envelope
    return envelope


def test_byte_identical_restate_is_unchanged_not_updated(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The issue as filed: a whole-file payload that changes nothing.

    Restating a file verbatim is what the whole-file edit unit forces on anyone
    extending a shared semantic YAML, and reporting every definition in it as
    `updated` sends a reviewer diff-hunting for a change that is not there.
    """

    _land_baseline(tmp_path, capsys)
    envelope = _plan_with(tmp_path, capsys, _VALID_SEMANTIC_YAML, "restate.json")

    assert envelope["data"]["defined"] == []
    assert envelope["data"]["updated"] == []
    assert envelope["data"]["unchanged"] == ["customer_count", "customers"]
    assert any("changes nothing" in w for w in envelope["warnings"])
    assert all(d["additions"] == 0 and d["deletions"] == 0 for d in envelope["diffs"])


def test_only_the_definition_that_moved_reads_as_updated(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys)
    edited = _VALID_SEMANTIC_YAML.replace("Customer count", "Count of customers")
    envelope = _plan_with(tmp_path, capsys, edited, "one-change.json")

    assert envelope["data"]["updated"] == ["customer_count"]
    assert envelope["data"]["unchanged"] == ["customers"]
    assert not any("changes nothing" in w for w in envelope["warnings"])


def test_reordering_a_list_is_a_change(dbt_project_dir: Path, tmp_path: Path, capsys):
    """Key order is formatting; list order is content.

    A parsed mapping compares equal whatever order its keys were written in, so
    reformatting is not reported as a change. A reordered sequence is a
    different document and produces a real diff, so it has to read as one.
    """

    _land_baseline(tmp_path, capsys)
    swapped = _VALID_SEMANTIC_YAML.replace(
        "      - name: email_domain\n"
        "        type: categorical\n"
        "      - name: signup_date\n"
        "        type: time\n"
        "        expr: cast('2020-01-01' as date)\n"
        "        type_params:\n"
        "          time_granularity: day\n",
        "      - name: signup_date\n"
        "        type: time\n"
        "        expr: cast('2020-01-01' as date)\n"
        "        type_params:\n"
        "          time_granularity: day\n"
        "      - name: email_domain\n"
        "        type: categorical\n",
    )
    envelope = _plan_with(tmp_path, capsys, swapped, "swapped.json")
    assert envelope["data"]["updated"] == ["customers"]
    assert envelope["data"]["unchanged"] == ["customer_count"]


def test_identical_content_in_another_file_is_a_move_not_a_no_op(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Same bytes, different file. The project changes, so `updated` is honest."""

    _land_baseline(tmp_path, capsys)
    elsewhere = tmp_path / "moved.json"
    elsewhere.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/semantic/other.yml",
                        "content": _VALID_SEMANTIC_YAML,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "plan",
            "relocate",
            "--edits-file",
            str(elsewhere),
            "--no-parse",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["unchanged"] == []
    assert envelope["data"]["updated"] == ["customer_count", "customers"]


# --- the definition edit unit (#109) -----------------------------------------


# The valid baseline, plus the two things a round-trip through safe_dump would
# destroy: a banner between sections, and a note indented inside one
# definition's body.
_COMMENTED_YAML = _VALID_SEMANTIC_YAML.replace(
    "metrics:\n  - name: customer_count\n    label: Customer count\n"
    "    type: simple\n    type_params:\n      measure: customer_count\n",
    "metrics:\n"
    "  # ---- volume -----------------------------------------------------\n"
    "  - name: customer_count\n"
    "    label: Customer count\n"
    "    type: simple\n"
    "    type_params:\n"
    "      measure: customer_count\n"
    "      # counts rows, not distinct ids\n"
    "\n"
    "  # ---- ratios -----------------------------------------------------\n"
    "  - name: doubled\n"
    "    label: Doubled\n"
    "    type: derived\n"
    "    type_params:\n"
    "      expr: customer_count * 2\n"
    "      metrics:\n"
    "        - name: customer_count\n",
)
assert "# ---- ratios" in _COMMENTED_YAML, "fixture must patch the metrics block"


def _definitions_file(tmp_path: Path, definitions: list[dict], name: str) -> Path:
    payload = tmp_path / name
    payload.write_text(json.dumps({"definitions": definitions}), encoding="utf-8")
    return payload


def _plan_definitions(
    tmp_path: Path, capsys, definitions: list[dict], name: str, mode: str = "plan"
) -> tuple[int, dict]:
    payload = _definitions_file(tmp_path, definitions, name)
    return _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            mode,
            "one definition",
            "--definitions-file",
            str(payload),
            "--no-parse",
        ],
        capsys,
    )


def test_definition_edit_touches_only_its_own_definition(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The point of the unit: name one metric, diff one metric.

    The same change through the whole-file unit restates every definition in the
    file, so the diff is the same size but the classification is not, and every
    untouched definition is retyped by hand on the way in.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Count of customers\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "one.json",
    )
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["customer_count"]
    assert envelope["data"]["unchanged"] == []
    # `doubled` was never mentioned, so it is in no class at all.
    assert envelope["data"]["defined"] == []

    diff = envelope["diffs"][0]["unified"]
    changed = [
        line
        for line in diff.splitlines()
        if line[:1] in {"+", "-"} and not line.startswith(("+++", "---"))
    ]
    assert "-    label: Customer count" in changed
    assert "+    label: Count of customers" in changed
    # The note nested in this definition's body goes with it; the section banner
    # and the neighbouring metric do not move at all.
    assert changed == [
        "-    label: Customer count",
        "+    label: Count of customers",
        "-      # counts rows, not distinct ids",
    ]


def test_definition_edit_keeps_the_rest_of_the_file_byte_for_byte(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: tripled\n"
                    "label: Tripled\n"
                    "type: derived\n"
                    "type_params:\n"
                    "  expr: customer_count * 3\n"
                    "  metrics:\n"
                    "    - name: customer_count\n"
                ),
                "path": "models/semantic/customers.yml",
            }
        ],
        "add.json",
    )
    assert rc == 0, envelope
    assert envelope["data"]["defined"] == ["tripled"]

    diff = envelope["diffs"][0]
    assert diff["deletions"] == 0
    assert "+  - name: tripled" in diff["unified"]


def test_definition_edit_finds_the_file_that_already_declares_the_name(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Omitting the path is the ergonomic half: the caller should not have to
    know, or restate, where a definition currently lives."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: doubled\n"
                    "label: Twice over\n"
                    "type: derived\n"
                    "type_params:\n"
                    "  expr: customer_count * 2\n"
                    "  metrics:\n"
                    "    - name: customer_count\n"
                ),
            }
        ],
        "nopath.json",
    )
    assert rc == 0, envelope
    assert envelope["data"]["paths"] == ["models/semantic/customers.yml"]
    assert envelope["data"]["updated"] == ["doubled"]


_TRIPLED = {
    "kind": "metric",
    "content": (
        "name: tripled\n"
        "label: Tripled\n"
        "type: derived\n"
        "type_params:\n"
        "  expr: customer_count * 3\n"
        "  metrics:\n"
        "    - name: customer_count\n"
    ),
}
_NO_PATH_REFUSAL = (
    "metric 'tripled' is not in the project, so there is no file to rewrite: "
    "give it a path"
)


def test_a_new_definition_defaults_to_the_only_file_of_its_kind(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """#738: one file declares every metric and semantic model, so a new one
    with no path has exactly one place to go, and the plan says it went there."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    orders = {
        "kind": "semantic_model",
        "content": (
            "name: orders\n"
            "model: ref('stg_customers')\n"
            "entities:\n"
            "  - name: customer_order\n"
            "    type: primary\n"
            "    expr: id\n"
        ),
    }
    rc, envelope = _plan_definitions(tmp_path, capsys, [_TRIPLED, orders], "new.json")
    assert rc == 0, envelope
    assert envelope["data"]["paths"] == ["models/semantic/customers.yml"]
    assert sorted(envelope["data"]["defined"]) == ["orders", "tripled"]
    assert (
        "metric 'tripled' placed in models/semantic/customers.yml, the project's "
        "only file that declares metrics"
    ) in envelope["warnings"]
    assert (
        "semantic_model 'orders' placed in models/semantic/customers.yml, the "
        "project's only file that declares semantic models"
    ) in envelope["warnings"]
    assert "+  - name: tripled" in envelope["diffs"][0]["unified"]


def test_a_new_definition_follows_its_own_kind_not_any_semantic_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Semantic models in one file and metrics in another: two semantic files,
    but only one declares metrics, so a new metric still has one home."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    (dbt_project_dir / "models" / "semantic" / "more_models.yml").write_text(
        "semantic_models:\n"
        "  - name: accounts\n"
        "    model: ref('stg_customers')\n"
        "    entities:\n"
        "      - name: account\n"
        "        type: primary\n"
        "        expr: id\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(tmp_path, capsys, [_TRIPLED], "split.json")
    assert rc == 0, envelope
    assert envelope["data"]["paths"] == ["models/semantic/customers.yml"]
    assert envelope["data"]["defined"] == ["tripled"]
    assert any(
        w.startswith("metric 'tripled' placed in models/semantic/customers.yml")
        for w in envelope["warnings"]
    )


def test_a_first_metric_defaults_to_the_only_semantic_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """No metric exists yet, but one file declares every semantic model, so the
    project's first metric has one place to go."""

    models_only = _VALID_SEMANTIC_YAML.split("\nmetrics:\n")[0] + "\n"
    _land_baseline(tmp_path, capsys, models_only)
    first = {
        "kind": "metric",
        "content": (
            "name: customers_total\n"
            "label: Customers total\n"
            "type: simple\n"
            "type_params:\n"
            "  measure: customer_count\n"
        ),
    }
    rc, envelope = _plan_definitions(tmp_path, capsys, [first], "first.json")
    assert rc == 0, envelope
    assert envelope["data"]["paths"] == ["models/semantic/customers.yml"]
    assert envelope["data"]["defined"] == ["customers_total"]
    assert (
        "metric 'customers_total' placed in models/semantic/customers.yml, the "
        "project's only semantic file"
    ) in envelope["warnings"]


def test_a_first_metric_with_two_semantic_files_is_still_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """No metric exists yet and two files declare semantic models, so the first
    metric has no single file to default to."""

    models_only = _VALID_SEMANTIC_YAML.split("\nmetrics:\n")[0] + "\n"
    _land_baseline(tmp_path, capsys, models_only)
    (dbt_project_dir / "models" / "semantic" / "more_models.yml").write_text(
        "semantic_models:\n"
        "  - name: accounts\n"
        "    model: ref('stg_customers')\n"
        "    entities:\n"
        "      - name: account\n"
        "        type: primary\n"
        "        expr: id\n",
        encoding="utf-8",
    )
    first = {
        "kind": "metric",
        "content": (
            "name: customers_total\n"
            "label: Customers total\n"
            "type: simple\n"
            "type_params:\n"
            "  measure: customer_count\n"
        ),
    }
    rc, envelope = _plan_definitions(tmp_path, capsys, [first], "first.json")
    assert rc == 1
    assert envelope["errors"] == [
        "metric 'customers_total' is not in the project, so there is no file to "
        "rewrite: give it a path"
    ]


def test_a_new_definition_with_two_files_of_its_kind_is_still_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    (dbt_project_dir / "models" / "semantic" / "more_metrics.yml").write_text(
        "metrics:\n"
        "  - name: quadrupled\n"
        "    type: derived\n"
        "    type_params:\n"
        "      expr: customer_count * 4\n"
        "      metrics:\n"
        "        - name: customer_count\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(tmp_path, capsys, [_TRIPLED], "two.json")
    assert rc == 1
    assert envelope["errors"] == [_NO_PATH_REFUSAL]


def test_a_new_definition_with_no_file_of_its_kind_is_still_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _plan_definitions(tmp_path, capsys, [_TRIPLED], "none.json")
    assert rc == 1
    assert envelope["errors"] == [_NO_PATH_REFUSAL]


def test_an_unparseable_file_is_named_when_its_definitions_read_as_absent(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """#1268: the file declaring `customer_count` does not parse, so the read
    cannot see it. The refusal has to say the file could not be read, not send
    the caller looking for a metric that is not in the project."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    broken = dbt_project_dir / "models" / "semantic" / "customers.yml"
    broken.write_text(broken.read_text(encoding="utf-8") + "broken: [\n")
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Renamed\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "broken.json",
    )
    assert rc == 1
    assert envelope["errors"] == [
        "metric 'customer_count' is not in the project, so there is no file to "
        "rewrite: give it a path; models/semantic/customers.yml could not be "
        "read (does not parse as YAML at line 42), so definitions in it are "
        "not visible"
    ]


def test_definition_edit_drops_a_note_about_a_line_it_removed(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A comment indented inside the body is part of that definition.

    Leaving it behind would strand a note about a field that no longer exists,
    at an indentation that no longer means anything.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Customer count\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "note.json",
    )
    assert rc == 0, envelope
    assert "-      # counts rows, not distinct ids" in envelope["diffs"][0]["unified"]


def test_definition_edit_refuses_to_duplicate_a_name_into_a_second_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "path": "models/semantic/other.yml",
                "content": "name: doubled\ntype: simple\ntype_params:\n  measure: x\n",
            }
        ],
        "move.json",
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "--edits-file" in envelope["errors"][0]


def test_definition_edit_refuses_a_file_it_cannot_span(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Fail closed and name the way out. A wrong splice is worse than a refusal
    that costs the caller a whole-file edit."""

    _land_baseline(tmp_path, capsys)
    (dbt_project_dir / "models" / "semantic" / "flow.yml").write_text(
        "version: 2\n\nmetrics: [{name: flow_metric, type: simple, "
        "type_params: {measure: customer_count}}]\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: flow_metric\n"
                    "label: Renamed\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "flow.json",
    )
    assert rc == 1
    assert "flow" in envelope["errors"][0]
    assert "--edits-file" in envelope["errors"][0]


_EMPHASIS_YAML = """\
# see the *column* descriptions before editing
semantic_models:
  - name: customers
    description: Customer grain, *active* and churned alike.
    model: ref('stg_customers')
    defaults:
      agg_time_dimension: signup_date
    entities:
      - name: customer
        type: primary
        expr: id
    dimensions:
      - name: signup_date
        type: time
        expr: cast('2020-01-01' as date)
        type_params:
          time_granularity: day
    measures:
      - name: customer_count
        agg: count
        expr: id

metrics:
  - name: customer_count
    label: Customer count
    description: counts *active* users & churned ones
    type: simple
    type_params:
      measure: customer_count
"""


def test_definition_edit_reads_emphasis_as_text_not_as_an_alias(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """#1255: `*word*` in a comment or a description is Markdown, not YAML.

    Read as text it looked like an alias, so every hand-written file that
    emphasised a word was refused and the caller rewrote the whole file to
    change one definition. The parse knows the difference.
    """

    _land_baseline(tmp_path, capsys, _EMPHASIS_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Count of customers\n"
                    "description: counts *active* users & churned ones\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "emphasis.json",
    )
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["customer_count"]
    changed = [
        line
        for line in envelope["diffs"][0]["unified"].splitlines()
        if line[:1] in {"+", "-"} and not line.startswith(("+++", "---"))
    ]
    assert changed == ["-    label: Customer count", "+    label: Count of customers"]


@pytest.mark.parametrize(
    "layout",
    [
        "version: 2\n\n_measure: &measure customer_count\nmetrics:\n"
        "  - name: aliased_metric\n    type: simple\n    type_params:\n"
        "      measure: *measure\n",
        "version: 2\n\n_base: &base {type: simple}\nmetrics:\n"
        "  - name: aliased_metric\n    <<: *base\n    type_params:\n"
        "      measure: customer_count\n",
    ],
    ids=["alias", "merge_key"],
)
def test_definition_edit_still_refuses_a_real_anchor(
    dbt_project_dir: Path, tmp_path: Path, capsys, layout: str
):
    """The fix narrows what counts as an alias; it does not stop refusing one."""

    _land_baseline(tmp_path, capsys)
    (dbt_project_dir / "models" / "semantic" / "aliased.yml").write_text(
        layout, encoding="utf-8"
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: aliased_metric\n"
                    "label: Renamed\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
                "path": "models/semantic/aliased.yml",
            }
        ],
        "aliased.json",
    )
    assert rc == 1
    assert "anchors or aliases" in envelope["errors"][0]
    assert "--edits-file" in envelope["errors"][0]


@pytest.mark.parametrize(
    "text",
    [
        "# see the *column* descriptions\nsemantic_models: []\n",
        "metrics:\n  - name: m\n    description: counts *active* users\n",
        "metrics:\n  - name: m\n    description: '*quoted* & kept'\n",
        "# * a bullet, & an ampersand\nmetrics: []\n",
    ],
)
def test_unspannable_check_ignores_emphasis(text: str):
    """The issue's repros, and their quoted and bulleted cousins, pass the check."""

    from exmergo_dex_core.transform.semantic import _reject_unspannable

    _reject_unspannable("m.yml", text)


def test_unspannable_check_names_a_file_that_does_not_parse():
    """A broken file is refused for what it is, with the line, not blamed on anchors."""

    from exmergo_dex_core.transform.semantic import _reject_unspannable

    with pytest.raises(EditValidationError, match="does not parse as YAML at line"):
        _reject_unspannable("m.yml", "metrics: [\n  - name: m\n")


def test_definition_payload_reads_the_name_from_the_content(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "path": "models/semantic/x.yml",
                "content": "type: simple\n",
            }
        ],
        "nameless.json",
    )
    assert rc == 1
    assert "name" in envelope["errors"][0]


def test_the_definition_unit_reaches_the_engine_surface_too(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The per-definition payload is not a CLI feature.

    `DexEngine` is the surface a host drives dex through, and a flag the CLI
    parses into a keyword the engine cannot pass is a capability only one of the
    two has. Same payload, same classification, same one-definition diff as
    `test_definition_edit_touches_only_its_own_definition` reaches through
    argparse.
    """

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.semantic import parse_definition_payload

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)

    definitions = parse_definition_payload(
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Count of customers\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ]
    )
    with DexEngine.from_repo(tmp_path, connector="duckdb") as engine:
        result = engine.semantic_plan(
            "one definition", [], definitions=definitions, no_parse=True
        )

    assert result.updated == ["customer_count"]
    assert result.unchanged == []
    assert result.defined == []
    assert len(result.diffs) == 1


def test_the_two_payload_units_are_mutually_exclusive(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    edits = _payload_file(tmp_path, _VALID_SEMANTIC_YAML)
    definitions = _definitions_file(
        tmp_path,
        [
            {
                "kind": "metric",
                "path": "models/semantic/x.yml",
                "content": "name: n\ntype: simple\ntype_params:\n  measure: m\n",
            }
        ],
        "both.json",
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "plan",
            "both",
            "--edits-file",
            str(edits),
            "--definitions-file",
            str(definitions),
        ],
        capsys,
    )
    assert rc == 1
    assert "not both" in envelope["errors"][0]


def test_definition_mode_guards_still_apply(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The unit changes how a change is expressed, not what the modes mean."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Clash\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "clash.json",
        mode="define",
    )
    assert rc == 1
    assert "already defined" in envelope["errors"][0]


# --- removing a definition (#254) ---------------------------------------------


def _apply_definitions(
    tmp_path: Path, capsys, definitions: list[dict], name: str, mode: str = "plan"
) -> tuple[dict, str]:
    """Plan a definitions payload, apply it, and read the file back.

    The file is the assertion worth making about a removal: a diff can look right
    while the surrounding bytes have moved, and the comments a hand-written
    semantic layer carries are exactly what a removal must not disturb.
    """

    rc, envelope = _plan_definitions(tmp_path, capsys, definitions, name, mode)
    assert rc == 0, envelope
    rc, applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, applied
    landed = tmp_path / "analytics" / "models" / "semantic" / "customers.yml"
    return envelope, landed.read_text(encoding="utf-8")


def test_a_definitions_payload_removes_the_definition_it_names(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The other half of the unit: name one metric, remove one metric.

    Deleting used to mean sending the whole file back without it, which is the
    ergonomic cost the per-definition unit exists to remove: the diff describes
    the whole file, and every restated line is a chance to corrupt a definition
    nobody meant to touch.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    envelope, landed = _apply_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "doubled", "op": "delete"}],
        "remove.json",
    )

    assert envelope["data"]["removed"] == ["doubled"]
    assert envelope["data"]["defined"] == []
    assert envelope["data"]["updated"] == []
    assert envelope["data"]["unchanged"] == []

    diff = envelope["diffs"][0]
    assert diff["additions"] == 0
    assert "-  - name: doubled" in diff["unified"]

    # The neighbouring metric and the semantic model are untouched, and so is
    # every comment: the note inside the metric that stayed, and both section
    # banners, including the one that headed the metric now gone. A banner can
    # head several definitions, so removing one definition is no licence to take
    # it away; a reviewer reads it in the diff's context and decides.
    assert "name: doubled" not in landed
    assert "- name: customer_count" in landed
    assert "- name: customers" in landed
    assert "# ---- volume" in landed
    assert "# ---- ratios" in landed
    assert "# counts rows, not distinct ids" in landed


def test_an_unmentioned_definition_is_never_removed(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The property the whole unit rests on, stated as a test.

    Removal is declared or it does not happen. A payload that rewrites one
    metric and says nothing about the other leaves the other alone, and reports
    an empty ``removed`` rather than leaving the caller to infer it.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    envelope, landed = _apply_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Count of customers\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "unmentioned.json",
    )

    assert envelope["data"]["removed"] == []
    assert envelope["data"]["updated"] == ["customer_count"]
    assert "- name: doubled" in landed


def test_removing_a_metric_the_project_still_reads_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The guard the whole-plan delete guard cannot supply.

    That one reasons about deleted *files* and `ref()`; a definition removal
    deletes no file, and the name it takes away is a name in YAML inside a file
    that survives. dbt refuses to parse the result either way, so this refuses
    too, and names the reader so the fix is one entry away.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "customer_count", "op": "delete"}],
        "orphan.json",
    )

    assert rc == 1
    assert envelope["status"] == "error"
    assert "doubled" in envelope["errors"][0]
    assert "still reads metric 'customer_count'" in envelope["errors"][0]


def test_removing_a_metric_with_its_readers_is_accepted(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The guard is over the payload's end state, not its entries in order.

    Which is what makes the refusal above actionable: the caller adds the
    reader's own removal to the same payload and the plan goes through, the way
    a `ref()` delete is satisfied by putting the referrer's edit in one plan.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    envelope, landed = _apply_definitions(
        tmp_path,
        capsys,
        [
            {"kind": "metric", "name": "customer_count", "op": "delete"},
            {"kind": "metric", "name": "doubled", "op": "delete"},
        ],
        "both-gone.json",
    )

    assert envelope["data"]["removed"] == ["customer_count", "doubled"]
    assert "metrics:" not in landed  # the emptied block goes with its last item
    assert "- name: customers" in landed  # the semantic model is untouched


def test_removing_a_semantic_model_takes_its_measures_with_it(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A measure is addressed inside its model, so removing the model removes
    every measure in it, and a metric grounded in one of those is orphaned."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "name": "customers", "op": "delete"}],
        "model-gone.json",
    )

    assert rc == 1
    assert "still reads measure 'customer_count'" in envelope["errors"][0]


def test_removing_the_last_definition_in_a_file_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Emptying a file is a file-level act and stays a whole-file edit.

    Whether what is left should remain as plain model documentation or go away
    entirely is the caller's call, and the semantic verbs do not delete files at
    all, so guessing either way here would be this unit deciding something it
    was never given.
    """

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    extra = [
        {
            "kind": "metric",
            "path": "models/semantic/extra.yml",
            "content": (
                "name: tripled\n"
                "type: derived\n"
                "type_params:\n"
                "  expr: customer_count * 3\n"
                "  metrics:\n"
                "    - name: customer_count\n"
            ),
        }
    ]
    rc, envelope = _plan_definitions(tmp_path, capsys, extra, "extra.json")
    assert rc == 0, envelope
    rc, applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, applied

    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "tripled", "op": "delete"}],
        "empty.json",
    )
    assert rc == 1
    assert "models/semantic/extra.yml" in envelope["errors"][0]
    assert "transform plan" in envelope["errors"][0]


def test_semantic_define_will_not_remove(dbt_project_dir: Path, tmp_path: Path, capsys):
    """A verb whose job is to add a name cannot take one away in the same call."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "doubled", "op": "delete"}],
        "define-delete.json",
        mode="define",
    )
    assert rc == 1
    assert "semantic define adds definitions" in envelope["errors"][0]
    assert "semantic update" in envelope["errors"][0]


def test_removing_a_definition_the_project_does_not_declare_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "never_existed", "op": "delete"}],
        "absent.json",
    )
    assert rc == 1
    assert "nothing to remove" in envelope["errors"][0]


def test_an_older_body_does_not_replace_a_nested_metric(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """dbt's latest spec nests a metric under its model (#1790) and has no
    ``type_params`` there. A replacement in the older spelling is refused, with or
    without the path, rather than appended as a top-level copy beside it."""

    (dbt_project_dir / "models" / "staging" / "semantic.yml").write_text(
        "models:\n"
        "  - name: stg_orders\n"
        "    semantic_model:\n"
        "      enabled: true\n"
        "    columns:\n"
        "      - name: order_id\n"
        "        entity: primary\n"
        "    metrics:\n"
        "      - {name: revenue, type: simple, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    for extra in ({}, {"path": "models/staging/semantic.yml"}):
        rc, envelope = _plan_definitions(
            tmp_path,
            capsys,
            [
                {
                    "kind": "metric",
                    "content": "name: revenue\ntype: simple\n"
                    "type_params:\n  measure: order_total\n",
                    **extra,
                }
            ],
            "latest-update.json",
            mode="update",
        )
        assert rc == 1, envelope
        assert "is written under model 'stg_orders'" in envelope["errors"][0]
        assert "which has no type_params" in envelope["errors"][0]


def test_a_name_in_both_spellings_is_refused_naming_each_place(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """dbt refuses the project, and the read keeps only one of the two, so an
    edit of the name has to say where both are rather than pick one."""

    staging = dbt_project_dir / "models" / "staging"
    (staging / "z_top.yml").write_text(
        "metrics:\n  - name: revenue\n    type: simple\n"
        "    type_params: {measure: order_total}\n",
        encoding="utf-8",
    )
    (staging / "a_nested.yml").write_text(
        "models:\n"
        "  - name: stg_orders\n"
        "    semantic_model:\n"
        "      enabled: true\n"
        "    metrics:\n"
        "      - {name: revenue, type: simple, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "revenue", "op": "delete"}],
        "both.json",
    )
    assert rc == 1
    (error,) = envelope["errors"]
    assert "is declared more than once" in error
    assert "under model 'stg_orders' in 'models/staging/a_nested.yml'" in error
    assert "in a top-level block" in error


def test_a_nested_simple_metric_does_not_read_a_removed_measure(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A latest-spec simple metric reads its own model's lineage measure (#1790),
    so removing a top-level measure of the same name orphans nothing."""

    two_models = _VALID_SEMANTIC_YAML.replace(
        "\nmetrics:\n",
        "  - name: orders\n"
        "    model: ref('stg_orders')\n"
        "    entities:\n"
        "      - {name: order, type: primary, expr: id}\n"
        "    measures:\n"
        "      - {name: revenue, agg: sum, expr: amount}\n"
        "\nmetrics:\n",
    )
    _land_baseline(tmp_path, capsys, two_models)
    (dbt_project_dir / "models" / "staging" / "nested.yml").write_text(
        "models:\n"
        "  - name: stg_payments\n"
        "    semantic_model:\n"
        "      enabled: true\n"
        "    metrics:\n"
        "      - {name: revenue, type: simple, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "name": "orders", "op": "delete"}],
        "orders-gone.json",
    )

    assert rc == 0, envelope
    assert envelope["data"]["removed"] == ["orders"]


def test_a_nested_duplicate_does_not_hide_a_real_reader(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A top-level metric that reads a removed measure is reported even where a
    nested metric elsewhere repeats its name: only the nested one is exempt."""

    _land_baseline(
        tmp_path,
        capsys,
        _VALID_SEMANTIC_YAML.replace(
            "\nmetrics:\n",
            "  - name: orders\n"
            "    model: ref('stg_orders')\n"
            "    entities:\n"
            "      - {name: order, type: primary, expr: id}\n"
            "    measures:\n"
            "      - {name: order_total, agg: sum, expr: amount}\n"
            "\nmetrics:\n",
        ),
    )
    staging = dbt_project_dir / "models" / "staging"
    (staging / "a_nested.yml").write_text(
        "models:\n"
        "  - name: stg_payments\n"
        "    semantic_model:\n"
        "      enabled: true\n"
        "    metrics:\n"
        "      - {name: revenue, type: simple, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    (staging / "z_top.yml").write_text(
        "metrics:\n  - name: revenue\n    type: simple\n"
        "    type_params: {measure: order_total}\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "name": "orders", "op": "delete"}],
        "orders-read.json",
    )

    assert rc == 1, envelope
    assert "still reads measure 'order_total'" in envelope["errors"][0]


def test_a_nested_simple_metric_is_no_measure_to_a_new_metric(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A latest-spec simple metric stands for a measure of its own name only for
    lineage (#1790); an authored metric still cannot draw on it as a measure."""

    (dbt_project_dir / "models" / "staging" / "semantic.yml").write_text(
        "models:\n"
        "  - name: stg_orders\n"
        "    semantic_model:\n"
        "      enabled: true\n"
        "    metrics:\n"
        "      - {name: revenue, type: simple, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "path": "models/staging/extra.yml",
                "content": "name: gross\nlabel: Gross\ntype: simple\n"
                "type_params:\n  measure: revenue\n",
            }
        ],
        "placeholder.json",
        mode="define",
    )
    assert rc == 1
    assert "revenue" in envelope["errors"][0]


def test_a_new_metric_can_read_a_nested_one(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A latest-spec metric is declared under its model (#1790), so a new
    top-level metric that reads it is not refused as reading an unknown one."""

    (dbt_project_dir / "models" / "staging" / "semantic.yml").write_text(
        "models:\n"
        "  - name: stg_orders\n"
        "    semantic_model: true\n"
        "    metrics:\n"
        "      - {name: revenue, agg: sum, expr: amount}\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "path": "models/staging/extra.yml",
                "content": "name: doubled\nlabel: Doubled\ntype: derived\n"
                "type_params:\n  expr: revenue * 2\n"
                "  metrics: [{name: revenue}]\n",
            }
        ],
        "reads-nested.json",
        mode="define",
    )
    assert rc == 0, envelope


# --- files written in dbt's latest YAML spec (#2003) --------------------------


_LATEST_YAML = """\
version: 2

models:
  # the order fact
  - name: stg_orders
    semantic_model:
      enabled: true
      name: orders
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        data_tests: [not_null]
        entity: primary
      - name: ordered_at
        granularity: day
        dimension: {type: time}
    metrics:
      - name: revenue
        type: simple
        agg: sum
        expr: amount
      - name: order_count
        type: simple
        agg: count
        expr: order_id
      - name: aov
        type: ratio
        numerator: revenue
        denominator: order_count
"""

_LATEST_PATH = "models/staging/orders.yml"

# Both of dbt's spellings in one file, which dbt parses.
_OLDER_DOUBLED = (
    "\nmetrics:\n  - name: doubled\n    label: Doubled\n    type: derived\n"
    "    type_params:\n      expr: revenue * 2\n      metrics: [{name: revenue}]\n"
)

_LATEST_DOUBLED = (
    "\nmetrics:\n  - name: doubled\n    type: derived\n    expr: revenue * 2\n"
    "    input_metrics: [{name: revenue}]\n"
)


def _write_latest(dbt_project_dir: Path, content: str = _LATEST_YAML) -> Path:
    landed = dbt_project_dir / _LATEST_PATH
    landed.write_text(content, encoding="utf-8")
    return landed


def _plan_latest(
    tmp_path: Path, capsys, content: str, mode: str = "plan", no_parse: bool = True
) -> tuple[int, dict]:
    payload = tmp_path / "latest-file.json"
    payload.write_text(
        json.dumps({"edits": [{"path": _LATEST_PATH, "content": content}]}),
        encoding="utf-8",
    )
    argv = ["--repo-root", str(tmp_path), "semantic", mode, "latest spec"]
    argv += ["--edits-file", str(payload), *(["--no-parse"] if no_parse else [])]
    return _run(argv, capsys)


def _land_latest(tmp_path: Path, capsys, definitions: list[dict], name: str) -> None:
    rc, envelope = _plan_definitions(tmp_path, capsys, definitions, name)
    assert rc == 0, envelope
    rc, applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, applied


def _without_metricflow(monkeypatch) -> None:
    monkeypatch.setattr(
        "exmergo_dex_core.transform.semantic._metricflow_validators", lambda: None
    )


def _changed(text: str, old: str, new: str) -> str:
    assert text.count(old) == 1, f"fixture must hold {old!r} once"
    return text.replace(old, new)


@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("name: revenue", "name: [bad]"),
        ("name: revenue", "name: []"),
        ("name: orders", "name: [bad]"),
        ("name: orders", "name: []"),
        ("  - name: stg_orders", "  - name: [bad]"),
        ("  - name: stg_orders", "  - name: []"),
        ("      name: orders", "      name: [bad]"),
        ("      name: orders", "      name: []"),
    ],
)
def test_invalid_nested_name_warns_when_editing_another_file(
    field: str,
    replacement: str,
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
):
    _write_latest(dbt_project_dir, _changed(_LATEST_YAML, field, replacement))
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    assert any(_LATEST_PATH in w and "name" in w for w in envelope["warnings"])


@pytest.mark.parametrize("semantic", ["{}", "{enabled: true}"])
def test_invalid_model_name_warns_for_every_enabled_semantic_form(
    semantic: str, dbt_project_dir: Path, tmp_path: Path, capsys
):
    content = _changed(
        _LATEST_YAML,
        "    semantic_model:\n      enabled: true\n      name: orders\n",
        f"    semantic_model: {semantic}\n",
    )
    content = _changed(content, "  - name: stg_orders", "  - name: [bad]")
    _write_latest(dbt_project_dir, content)
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    assert any(_LATEST_PATH in w and "name" in w for w in envelope["warnings"])


def test_disabled_semantic_model_does_not_warn_about_model_name(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    content = _changed(
        _LATEST_YAML,
        "    semantic_model:\n      enabled: true\n      name: orders\n",
        "    semantic_model: {enabled: false}\n",
    )
    content = _changed(content, "  - name: stg_orders", "  - name: [bad]")
    _write_latest(dbt_project_dir, content)
    rc, envelope = _plan_file(tmp_path, capsys, _VALID_SEMANTIC_YAML)
    assert rc == 0, envelope
    assert not any(_LATEST_PATH in w and "name" in w for w in envelope["warnings"])


def test_repair_preserves_valid_nested_metrics(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _write_latest(dbt_project_dir, _LATEST_YAML + "      - name: [bad]\n")
    edited = _changed(_LATEST_YAML, "agg: sum", "agg: max")
    rc, envelope = _plan_latest(tmp_path, capsys, edited, mode="update")
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["revenue"]
    assert envelope["data"]["defined"] == []


@pytest.mark.parametrize("metricflow", [True, False])
def test_a_whole_file_in_the_latest_spec_is_planned(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch, metricflow: bool
):
    """The way out a nested definition's refusal names has to work: the file is
    planned, and the plan says MetricFlow's schemas did not check it."""

    if not metricflow:
        _without_metricflow(monkeypatch)
    landed = _write_latest(dbt_project_dir)
    added = _LATEST_YAML + (
        "      - name: max_order\n        type: simple\n"
        "        agg: max\n        expr: amount\n"
    )
    rc, envelope = _plan_latest(tmp_path, capsys, added)

    assert rc == 0, envelope
    data = envelope["data"]
    assert data["defined"] == ["max_order"]
    assert data["updated"] == []
    assert data["unchanged"] == ["aov", "order_count", "orders", "revenue"]
    assert any("schemas do not cover" in w for w in envelope["warnings"])
    # Installing the extra would not have validated it, so nothing says so.
    assert not any("not installed" in w for w in envelope["warnings"])

    rc, applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)
    assert rc == 0, applied
    assert landed.read_text(encoding="utf-8") == added


def test_a_nested_metric_that_moved_reads_as_updated_alone(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The semantic model beside it did not change, though the reader lists each
    simple metric as one of its measures."""

    _write_latest(dbt_project_dir)
    rc, envelope = _plan_latest(
        tmp_path,
        capsys,
        _changed(_LATEST_YAML, "agg: sum", "agg: max"),
        mode="update",
    )
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["revenue"]
    assert "orders" in envelope["data"]["unchanged"]


def test_a_metric_moved_to_another_model_reads_as_updated(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Its body says nothing of its model, and the same `agg` and `expr` measure
    another table there."""

    revenue = (
        "      - name: revenue\n        type: simple\n        agg: sum\n"
        "        expr: amount\n"
    )
    other = (
        "  - name: stg_customers\n    semantic_model: {enabled: true}\n"
        "    columns:\n      - {name: id, entity: primary}\n    metrics:\n"
        "      - {name: people, type: simple, agg: count, expr: id}\n"
    )
    _write_latest(dbt_project_dir, _LATEST_YAML + other)
    moved = _changed(_LATEST_YAML, revenue, "") + other + revenue
    rc, envelope = _plan_latest(tmp_path, capsys, moved)
    assert rc == 0, envelope
    assert envelope["data"]["updated"] == ["revenue"]


@pytest.mark.parametrize("no_parse", [True, False])
@pytest.mark.parametrize(
    ("content", "message"),
    [
        (_LATEST_YAML + "      - {type: simple, agg: sum}\n", "needs a name"),
        ("metrics:\n  - {type: derived, expr: x}\n", "needs a name"),
        (_LATEST_YAML + "      - {name: 2024, agg: sum}\n", "got 2024"),
        (
            _changed(_LATEST_YAML, "      name: orders", "      name: 2024"),
            "the semantic_model of 'stg_orders' needs a name",
        ),
        (
            _LATEST_YAML
            + "      - {name: x, type: derived, expr: aov, input_metrics: aov}\n",
            "metric 'x': input_metrics must be a list",
        ),
        (
            "metrics:\n  - {name: x, type: derived, expr: aov, metrics: 5}\n",
            "metric 'x': metrics must be a list",
        ),
        (
            _LATEST_YAML + "  - semantic_model: true\n",
            "a model with a semantic_model needs a name",
        ),
        (
            "models:\n  - name: [bad]\n    semantic_model: {}\n",
            "a model with a semantic_model needs a name",
        ),
        (
            _LATEST_YAML + "  - {name: a, metrics: {name: b, agg: count}}\n",
            "metrics under model 'a' must be a list of metric entries",
        ),
        (
            _LATEST_YAML + "      - aov\n",
            "metrics under model 'stg_orders' must be a list of metric entries",
        ),
    ],
    ids=[
        "nested",
        "top-level",
        "number",
        "model number",
        "text input",
        "number input",
        "nameless model",
        "empty semantic mapping",
        "metrics mapping",
        "metric text",
    ],
)
def test_a_malformed_latest_spec_entry_is_refused_by_name(
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
    content: str,
    message: str,
    no_parse: bool,
):
    """Ahead of the classification, which sorts names and reads inputs."""

    rc, envelope = _plan_latest(tmp_path, capsys, content, no_parse=no_parse)
    assert rc == 1, envelope
    assert message in envelope["errors"][0]


def test_dbt_parses_a_latest_spec_plan(dbt_project_dir: Path, tmp_path: Path, capsys):
    """The warning says dbt's parse is what validates the file, so it has to run:
    dbt takes the file, and refuses an aggregation dex does not check."""

    models = dbt_project_dir / "models"
    (models / "spine.sql").write_text(
        "select cast('2026-01-01' as date) as date_day\n", encoding="utf-8"
    )
    (models / "spine.yml").write_text(
        "models:\n  - name: spine\n"
        "    time_spine: {standard_granularity_column: date_day}\n"
        "    columns: [{name: date_day, granularity: day}]\n",
        encoding="utf-8",
    )
    (models / "staging" / "stg_orders.sql").write_text(
        "select 1 as order_id, 2.0 as amount, current_date as ordered_at\n",
        encoding="utf-8",
    )
    rc, envelope = _plan_latest(tmp_path, capsys, _LATEST_YAML, no_parse=False)
    assert rc == 0, envelope
    assert not any("dbt parse skipped" in w for w in envelope["warnings"])

    unknown = _changed(_LATEST_YAML, "agg: sum", "agg: summ")
    rc, envelope = _plan_latest(tmp_path, capsys, unknown, no_parse=False)
    assert rc == 1
    assert envelope["errors"][0].startswith("dbt parse failed")


def test_the_mode_guards_read_a_latest_spec_file(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _plan_latest(tmp_path, capsys, _LATEST_YAML, mode="update")
    assert rc == 1
    assert "not defined in the project: aov" in envelope["errors"][0]

    _write_latest(dbt_project_dir)
    rc, envelope = _plan_latest(tmp_path, capsys, _LATEST_YAML, mode="define")
    assert rc == 1
    assert "already defined in the project: aov" in envelope["errors"][0]


@pytest.mark.parametrize(
    "content",
    [
        _changed(_LATEST_YAML, "numerator: revenue", "numerator: revenu"),
        _LATEST_YAML + _changed(_LATEST_DOUBLED, "{name: revenue}", "{name: revenu}"),
    ],
    ids=["nested", "top-level"],
)
def test_a_latest_spec_metric_with_an_unknown_input_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys, content: str
):
    rc, envelope = _plan_latest(tmp_path, capsys, content)
    assert rc == 1
    assert "references unknown metric 'revenu'" in envelope["errors"][0]


def test_a_nested_cumulative_metric_without_period_agg_warns(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    running = _LATEST_YAML + (
        "      - name: running\n        type: cumulative\n"
        "        input_metric: revenue\n        grain_to_date: month\n"
    )
    for content, warned in (
        (running, True),
        (running + "        period_agg: last\n", False),
    ):
        rc, envelope = _plan_latest(tmp_path, capsys, content)
        assert rc == 0, envelope
        assert (
            any(
                "'running' is cumulative with no period_agg" in w
                for w in envelope["warnings"]
            )
            is warned
        )


@pytest.mark.parametrize("metricflow", [True, False])
@pytest.mark.parametrize(
    ("content", "message"),
    [
        (
            _changed(
                _LATEST_YAML,
                "        numerator: revenue\n        denominator: order_count\n",
                "        type_params: {numerator: revenue, denominator: order_count}\n",
            ),
            "metric 'aov' is nested under a model and carries type_params",
        ),
        (
            _LATEST_YAML
            + "metrics:\n  - {name: top, type: simple, agg: sum, expr: amount}\n",
            "metric 'top' aggregates a column",
        ),
        (
            _changed(_LATEST_YAML, "enabled: true", "enabled: false"),
            "must declare semantic_models or metrics",
        ),
        (
            _LATEST_YAML + "        config: {meta: {dex: {limit: {maxx: 1}}}}\n",
            "metric 'aov': limit",
        ),
    ],
    ids=["nested type_params", "top-level simple", "disabled", "limit"],
)
def test_a_latest_spec_document_dbt_or_dex_cannot_use_is_refused(
    monkeypatch, metricflow: bool, content: str, message: str
):
    """The first two are refused by dbt's parse too, which `--no-parse` skips."""

    if not metricflow:
        _without_metricflow(monkeypatch)
    with pytest.raises(EditValidationError, match=message):
        validate_semantic_yaml(_LATEST_PATH, yaml.safe_load(content))


def test_the_older_entries_of_a_mixed_file_are_still_validated(monkeypatch):
    """The latest spec's exemption from MetricFlow's schemas is per entry."""

    mixed = yaml.safe_load(_LATEST_YAML + _OLDER_DOUBLED)
    (latest,) = validate_semantic_yaml(_LATEST_PATH, mixed)
    assert "schemas do not cover" in latest

    broken = yaml.safe_load(
        _LATEST_YAML + _changed(_OLDER_DOUBLED, "type: derived", "type: nope")
    )
    with pytest.raises(EditValidationError, match="'nope' is not one of"):
        validate_semantic_yaml(_LATEST_PATH, broken)

    # dbt reads an entry by its type_params, whatever else it carries.
    both = yaml.safe_load(_OLDER_DOUBLED + "    agg: sum\n")
    with pytest.raises(EditValidationError, match="Additional properties"):
        validate_semantic_yaml(_LATEST_PATH, both)

    _without_metricflow(monkeypatch)
    warnings = validate_semantic_yaml(_LATEST_PATH, mixed)
    assert len(warnings) == 2
    assert "schemas do not cover" in warnings[0]
    assert "not installed" in warnings[1]


def test_a_file_of_cross_model_metrics_alone_is_a_latest_spec_file():
    """The latest spec keeps a top-level ``metrics:`` for a metric that reads
    metrics of more than one model, so the key alone is not the older spelling."""

    (warning,) = validate_semantic_yaml(_LATEST_PATH, yaml.safe_load(_LATEST_DOUBLED))
    assert "schemas do not cover" in warning


def test_a_latest_spec_file_answers_to_the_properties_checks(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The layer sits in its models' own properties file, so `validate_edit`
    makes the same checks of it as of a schema_yml edit."""

    rc, envelope = _plan_latest(
        tmp_path,
        capsys,
        _changed(
            _LATEST_YAML,
            "        data_tests: [not_null]\n",
            "        data_tests: [not_null]\n        tests: [unique]\n",
        ),
    )
    assert rc == 1
    assert "'stg_orders.order_id'" in envelope["errors"][0]


_OLDER_METRIC = (
    "name: doubled\nlabel: Doubled\ntype: derived\n"
    "type_params:\n  expr: revenue * 2\n  metrics: [{name: revenue}]\n"
)
_OLDER_MODEL = (
    "name: customers\nmodel: ref('stg_customers')\n"
    "entities:\n  - {name: customer, type: primary, expr: id}\n"
)


@pytest.mark.parametrize("extra", [{}, {"path": _LATEST_PATH}], ids=["no path", "path"])
@pytest.mark.parametrize("top_level", ["", _LATEST_DOUBLED.replace("doubled", "twice")])
@pytest.mark.parametrize(
    ("kind", "content"),
    [("metric", _OLDER_METRIC), ("semantic_model", _OLDER_MODEL)],
)
def test_an_older_definition_is_refused_in_a_latest_spec_file(
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
    kind: str,
    content: str,
    top_level: str,
    extra: dict,
):
    """dbt parses a file in both spellings, so nothing after this would stop the
    older block. With no path that file is no candidate, and it says why."""

    _write_latest(dbt_project_dir, _LATEST_YAML + top_level)
    rc, envelope = _plan_definitions(
        tmp_path, capsys, [{"kind": kind, "content": content, **extra}], "older.json"
    )
    assert rc == 1, envelope
    (error,) = envelope["errors"]
    assert f"{_LATEST_PATH} is written in dbt's latest YAML spec" in error
    assert "author it in that spec, with its `model` beside the content" in error

    # The other way out it names.
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": kind, "content": content, "path": "models/staging/older.yml"}],
        "elsewhere.json",
    )
    assert rc == 0, envelope


def test_a_model_file_with_no_semantics_still_takes_an_older_definition(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A ``models:`` key is not the latest spec; a nested semantic model is."""

    landed = _write_latest(
        dbt_project_dir, "version: 2\nmodels:\n  - name: stg_orders\n"
    )
    _land_latest(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "path": _LATEST_PATH, "content": _OLDER_MODEL}],
        "plain-models.json",
    )
    assert "\nsemantic_models:\n" in landed.read_text(encoding="utf-8")


def test_a_target_that_does_not_parse_is_named_as_broken(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _write_latest(dbt_project_dir, "models:\n  - name: [unclosed\n")
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "path": _LATEST_PATH, "content": _OLDER_MODEL}],
        "broken-target.json",
    )
    assert rc == 1
    assert "the file does not parse as YAML" in envelope["errors"][0]


def test_an_older_body_for_a_top_level_latest_metric_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """It exists there, so another file is no way out: that would declare it twice."""

    _write_latest(dbt_project_dir, _LATEST_YAML + _LATEST_DOUBLED)
    rc, envelope = _plan_definitions(
        tmp_path, capsys, [{"kind": "metric", "content": _OLDER_METRIC}], "over.json"
    )
    assert rc == 1, envelope
    (error,) = envelope["errors"]
    assert "would rewrite it in the older spelling" in error
    assert "author it in that spec" in error
    assert "another file" not in error


def test_a_file_in_both_spellings_is_edited_as_before(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Its older block is already there, so an older definition lands in it, and
    its last one can go: what stays under the models is still a layer."""

    landed = _write_latest(dbt_project_dir, _LATEST_YAML + _OLDER_DOUBLED)
    renamed = _changed(_OLDER_METRIC, "label: Doubled", "label: Twice")
    _land_latest(
        tmp_path, capsys, [{"kind": "metric", "content": renamed}], "mixed.json"
    )
    text = landed.read_text(encoding="utf-8")
    assert text.startswith(_LATEST_YAML)
    assert "label: Twice" in text

    _land_latest(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "doubled", "op": "delete"}],
        "mixed-gone.json",
    )
    assert landed.read_text(encoding="utf-8").rstrip() == _LATEST_YAML.rstrip()


def test_a_file_with_an_older_semantic_model_takes_another(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    older = _VALID_SEMANTIC_YAML[: _VALID_SEMANTIC_YAML.index("\nmetrics:")]
    landed = _write_latest(dbt_project_dir, f"{_LATEST_YAML}\n{older}")
    body = _OLDER_MODEL.replace("customers\n", "customers_again\n", 1)
    _land_latest(
        tmp_path,
        capsys,
        [{"kind": "semantic_model", "path": _LATEST_PATH, "content": body}],
        "mixed-model.json",
    )
    assert "  - name: customers_again\n" in landed.read_text(encoding="utf-8")


def test_a_top_level_latest_spec_metric_can_be_removed(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A removal writes no spelling, and this one is a top-level item."""

    landed = _write_latest(dbt_project_dir, _LATEST_YAML + _LATEST_DOUBLED)
    _land_latest(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "doubled", "op": "delete"}],
        "top-gone.json",
    )
    assert landed.read_text(encoding="utf-8").rstrip() == _LATEST_YAML.rstrip()


def test_a_delete_entry_is_a_name_and_no_content(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """There is no body to write, so the name is declared rather than read out
    of one, and content beside it would mean two different things at once."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "op": "delete"}],
        "nameless-delete.json",
    )
    assert rc == 1
    assert "needs the name" in envelope["errors"][0]
    assert envelope["errors"][0].endswith(
        '{"kind": "metric", "op": "delete", "name": "<name>"}'
    )

    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "name": "doubled",
                "op": "delete",
                "content": "name: doubled\n",
            }
        ],
        "content-delete.json",
    )
    assert rc == 1
    assert "carries no content" in envelope["errors"][0]
    assert envelope["errors"][0].endswith(
        '{"kind": "metric", "op": "delete", "name": "<name>"}'
    )


def test_one_payload_names_each_definition_once(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Otherwise what the payload asks for depends on the order it is read in,
    and a delete paired with an upsert of the same name has no answer at all."""

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)
    rc, envelope = _plan_definitions(
        tmp_path,
        capsys,
        [
            {"kind": "metric", "name": "doubled", "op": "delete"},
            {
                "kind": "metric",
                "content": (
                    "name: doubled\n"
                    "type: derived\n"
                    "type_params:\n"
                    "  expr: customer_count * 2\n"
                    "  metrics:\n"
                    "    - name: customer_count\n"
                ),
            },
        ],
        "twice.json",
    )
    assert rc == 1
    assert "already definitions[0]" in envelope["errors"][0]


def test_the_removal_unit_reaches_the_engine_surface_too(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A flag the CLI parses into a keyword the engine cannot pass would be a
    capability only one of the two surfaces has, and `semantic update` is where
    a removal belongs beside the evolutions it usually travels with."""

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.semantic import parse_definition_payload

    _land_baseline(tmp_path, capsys, _COMMENTED_YAML)

    definitions = parse_definition_payload(
        [{"kind": "metric", "name": "doubled", "op": "delete"}]
    )
    with DexEngine.from_repo(tmp_path, connector="duckdb") as engine:
        result = engine.semantic_update(
            "drop the derived metric", [], definitions=definitions, no_parse=True
        )

    assert result.removed == ["doubled"]
    assert result.updated == []
    assert len(result.diffs) == 1


# --- indentless sequences (#728) -----------------------------------------------

# `yaml.safe_dump` and many dbt projects write a top-level sequence with its
# `- ` items at column 0, directly under the key. That is valid YAML, so the
# definition editor has to splice into it rather than refuse the file.
_INDENTLESS_YAML = "".join(
    line[2:] if line.startswith("  ") else line
    for line in _VALID_SEMANTIC_YAML.splitlines(keepends=True)
)
assert "metrics:\n- name: customer_count\n" in _INDENTLESS_YAML, "fixture must dedent"

_NEW_METRIC = {
    "kind": "metric",
    "content": (
        "name: doubled\n"
        "label: Doubled\n"
        "type: derived\n"
        "type_params:\n"
        "  expr: customer_count * 2\n"
        "  metrics:\n"
        "    - name: customer_count\n"
    ),
    "path": "models/semantic/customers.yml",
}


def test_definition_edit_adds_to_an_indentless_sequence(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _INDENTLESS_YAML)
    envelope, landed = _apply_definitions(tmp_path, capsys, [_NEW_METRIC], "add.json")
    assert envelope["data"]["defined"] == ["doubled"]
    assert landed == (
        _INDENTLESS_YAML
        + "\n- name: doubled\n"
        + "  label: Doubled\n"
        + "  type: derived\n"
        + "  type_params:\n"
        + "    expr: customer_count * 2\n"
        + "    metrics:\n"
        + "      - name: customer_count\n"
    )


def test_definition_edit_updates_an_indentless_sequence_item(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _land_baseline(tmp_path, capsys, _INDENTLESS_YAML)
    envelope, landed = _apply_definitions(
        tmp_path,
        capsys,
        [
            {
                "kind": "metric",
                "content": (
                    "name: customer_count\n"
                    "label: Count of customers\n"
                    "type: simple\n"
                    "type_params:\n"
                    "  measure: customer_count\n"
                ),
            }
        ],
        "update.json",
    )
    assert envelope["data"]["updated"] == ["customer_count"]
    assert landed == _INDENTLESS_YAML.replace(
        "label: Customer count", "label: Count of customers"
    )


def test_definition_edit_removes_from_an_indentless_sequence(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    with_two = _INDENTLESS_YAML + (
        "- name: doubled\n"
        "  label: Doubled\n"
        "  type: derived\n"
        "  type_params:\n"
        "    expr: customer_count * 2\n"
        "    metrics:\n"
        "      - name: customer_count\n"
    )
    _land_baseline(tmp_path, capsys, with_two)
    _envelope, landed = _apply_definitions(
        tmp_path,
        capsys,
        [{"kind": "metric", "name": "doubled", "op": "delete"}],
        "remove.json",
    )
    assert landed == _INDENTLESS_YAML


def test_validate_semantic_yaml_uses_metricflow_semantic_interfaces(monkeypatch):
    """When metricflow_semantic_interfaces is available, it validates the schema."""
    imported = []
    orig_import = __import__

    def tracked_import(name, *args, **kwargs):
        if name.startswith("metricflow_semantic_interfaces"):
            imported.append("metricflow")
        return orig_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", tracked_import)

    parsed = yaml.safe_load(_VALID_SEMANTIC_YAML)
    warnings = validate_semantic_yaml("models/semantic/customers.yml", parsed)
    assert warnings == []
    assert "metricflow" in imported

    no_model = yaml.safe_load(
        "semantic_models:\n"
        "  - name: customers\n"
        "    entities:\n"
        "      - name: customer\n"
        "        type: primary\n"
        "        expr: id\n"
    )
    with pytest.raises(EditValidationError, match="needs a model: ref"):
        validate_semantic_yaml("models/semantic/customers.yml", no_model)

    bad_metric = yaml.safe_load(
        "metrics:\n  - name: revenue\n    type: nope\n    type_params: {}\n"
    )
    with pytest.raises(EditValidationError, match="'nope' is not one of"):
        validate_semantic_yaml("models/semantic/customers.yml", bad_metric)


def test_validate_semantic_yaml_falls_back_to_structural_check(monkeypatch):
    """When neither interface package is installed, structural check warns cleanly."""
    orig_import = __import__

    def missing_both_import(name, *args, **kwargs):
        if name.startswith(
            ("metricflow_semantic_interfaces", "dbt_semantic_interfaces")
        ):
            raise ImportError(f"No module named '{name}'")
        return orig_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", missing_both_import)

    parsed = yaml.safe_load(_VALID_SEMANTIC_YAML)
    warnings = validate_semantic_yaml("models/semantic/customers.yml", parsed)
    assert warnings == [
        "metricflow is not installed (neither metricflow_semantic_interfaces "
        "nor dbt_semantic_interfaces could be imported); semantic YAML got a "
        "structural check only. Install the 'semantic' extra "
        "(exmergo-dex-core[semantic]) to validate against MetricFlow's schemas."
    ]

    no_model = yaml.safe_load("semantic_models:\n  - name: customers\n")
    with pytest.raises(EditValidationError, match="needs at least name and model"):
        validate_semantic_yaml("models/semantic/customers.yml", no_model)

    bad_metric = yaml.safe_load("metrics:\n  - name: revenue\n    type: simple\n")
    with pytest.raises(
        EditValidationError, match="needs at least name, type, and type_params"
    ):
        validate_semantic_yaml("models/semantic/customers.yml", bad_metric)


def test_a_metrics_malformed_limit_is_refused_before_it_is_stored():
    """`config.meta` is free-form to MetricFlow, so its schema accepts a limit
    Dex could only ever report as unreadable (#2055)."""

    metric = {
        "name": "late",
        "label": "Late",
        "type": "simple",
        "type_params": {"measure": "late"},
        "config": {
            "meta": {"dex": {"limit": {"max": 1, "period": {"grain": "month"}}}}
        },
    }
    assert validate_semantic_yaml("m.yml", {"metrics": [metric]}) == []
    metric["config"]["meta"]["dex"]["limit"].pop("period")
    with pytest.raises(EditValidationError, match=r"metric 'late': limit\.period"):
        validate_semantic_yaml("m.yml", {"metrics": [metric]})
