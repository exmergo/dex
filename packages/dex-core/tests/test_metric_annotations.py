"""What Dex adds to a metric, and the companion files that carry it (#2055)."""

from __future__ import annotations

import datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from exmergo_dex_core.metric_annotations import (
    AnnotationKind,
    LimitPeriod,
    MetricLimit,
    annotation_problems,
    native_annotations,
)
from exmergo_dex_core.semantic_companions import (
    companion_of,
    load_companions,
    pruned,
    read_companions,
    refuse_companions,
    updated_metrics,
    without_companions,
)

DATE = datetime.date


@pytest.mark.parametrize(
    ("period", "today", "start", "end"),
    [
        # The period in progress is never included, its first day included.
        ({"grain": "month"}, DATE(2026, 3, 1), DATE(2026, 2, 1), DATE(2026, 3, 1)),
        ({"grain": "month"}, DATE(2028, 3, 31), DATE(2028, 2, 1), DATE(2028, 3, 1)),
        ({"grain": "month"}, DATE(2027, 1, 15), DATE(2026, 12, 1), DATE(2027, 1, 1)),
        (
            {"grain": "month", "last": 14},
            DATE(2026, 2, 9),
            DATE(2024, 12, 1),
            DATE(2026, 2, 1),
        ),
        ({"grain": "quarter"}, DATE(2026, 1, 1), DATE(2025, 10, 1), DATE(2026, 1, 1)),
        ({"grain": "quarter"}, DATE(2026, 12, 24), DATE(2026, 7, 1), DATE(2026, 10, 1)),
        ({"grain": "year"}, DATE(2026, 12, 31), DATE(2025, 1, 1), DATE(2026, 1, 1)),
        # A week starts on Monday: 2026-12-24 is a Thursday.
        ({"grain": "week"}, DATE(2026, 12, 24), DATE(2026, 12, 14), DATE(2026, 12, 21)),
        ({"grain": "week"}, DATE(2026, 12, 21), DATE(2026, 12, 14), DATE(2026, 12, 21)),
        (
            {"grain": "day", "last": 30},
            DATE(2028, 3, 1),
            DATE(2028, 1, 31),
            DATE(2028, 3, 1),
        ),
    ],
)
def test_a_period_is_the_last_complete_ones(period, today, start, end):
    assert LimitPeriod(**period).bounds(today) == (start, end)


def _limit(**fields):
    return MetricLimit(**{"period": "all", **fields})


def test_a_limit_compares_as_its_author_wrote_it():
    at_most = _limit(max=0.05)
    assert at_most.allows(Decimal("0.05"))
    assert not at_most.allows(Decimal("0.0500001"))
    below = _limit(max=0.05, max_inclusive=False)
    # 0.05 as a binary float is above the decimal 0.05, so a float comparison
    # would let the excluded bound through.
    assert not below.allows(Decimal("0.05"))
    assert _limit(min=0, min_inclusive=False).allows(Decimal("0.001"))
    assert not _limit(min=0, min_inclusive=False).allows(Decimal(0))


@pytest.mark.parametrize(
    "fields",
    [
        {"max": 1, "period": None},
        {"max": 1, "period": {"grain": "fortnight"}},
        {"max": 1, "period": {"grain": "day", "last": 0}},
        {"max": 1, "period": "forever"},
        {"period": "all"},
        {"max": "2026-01-01", "period": "all"},
        {"min": 2, "max": 1, "period": "all"},
        {"max": 1, "period": "all", "time": "ordered_at"},
        {"max": 1, "period": "all", "group_by": ["a,b"]},
        {"maximum": 1, "period": "all"},
    ],
)
def test_a_malformed_limit_is_refused(fields):
    with pytest.raises(ValidationError):
        MetricLimit(**fields)


def test_a_period_is_required():
    with pytest.raises(ValidationError, match="period"):
        MetricLimit(max=1)


def test_native_metadata_reads_or_says_why_not():
    assert native_annotations(None) is None
    assert native_annotations({"dex": {"unit": "fraction"}}) is None
    read = native_annotations({"dex": {"limit": {"max": 1, "period": "all"}}})
    assert read is not None and read.annotations.limit is not None
    assert read.source.kind is AnnotationKind.NATIVE_METADATA
    for broken in ({"limit": None}, {"limit": 3}, {"limit": {"max": 1}}):
        bad = native_annotations({"dex": broken})
        assert bad is not None and bad.problem and bad.annotations.limit is None


def test_authoring_finds_a_malformed_limit_in_every_spelling():
    bad = {"dex": {"limit": {"max": 1}}}
    documents = [
        {"metrics": [{"name": "m", "config": {"meta": bad}}]},
        {"measures": [{"name": "m", "meta": bad}]},
        {"cubes": [{"measures": [{"name": "m", "meta": bad}]}]},
        {"datasets": [{"metrics": [{"name": "m", "ai_context": bad}]}]},
    ]
    for document in documents:
        assert [p.split(":")[0] for p in annotation_problems(document)] == [
            "metric 'm'"
        ]
    assert annotation_problems({"metrics": [{"name": "m"}]}) == []


# --- companion files ----------------------------------------------------------------

VIEW = "views/orders.yaml"
BESIDE = "views/orders.dex.yaml"
METRICS = {VIEW: ["orders.late", "orders.revenue"]}
GOOD = """\
version: 1
metrics:
  # filed late, by policy
  orders.late:
    limit: {max: 0.05, period: {grain: month}, time: orders.day}
  orders.revenue:
    limit:
      min: 1
      period: all
"""


def test_a_companion_sits_beside_its_view():
    assert companion_of("a/b/orders.yml") == "a/b/orders.dex.yml"
    assert without_companions([VIEW, BESIDE, "views/x.dex.yaml"]) == [
        VIEW,
        "views/x.dex.yaml",
    ]


def test_a_companion_annotates_by_name_whatever_the_case(tmp_path):
    (tmp_path / "views").mkdir()
    (tmp_path / BESIDE).write_text(GOOD.replace("orders.late:", "ORDERS.LATE:"))
    found = load_companions(tmp_path, METRICS)
    assert not found.problems
    assert set(found.metrics) == {"orders.late", "orders.revenue"}
    late = found.metrics["orders.late"]
    assert late.source.path == BESIDE
    assert late.data()["limit"]["max"] == 0.05


@pytest.mark.parametrize(
    ("text", "said"),
    [
        ("metrics: {}", "version"),
        ("version: 2\nmetrics: {}", "version"),
        ("version: 1\nlimits: {}", "limits"),
        ("[1]", "version: 1"),
        ("version: 1\nmetrics: [a]", "keyed by metric name"),
        ("version: 1\nmetrics: {orders.gone: {limit: {max: 1, period: all}}}", "gone"),
        ("version: 1\nmetrics: {orders.late: {}}", "states no `limit`"),
        ("version: 1\nmetrics: {orders.late: {limt: 3}}", "limt"),
        ("version: 1\nmetrics: {a: 1, a: 2}", "written twice"),
        ("a: &x [*x]", "aliases"),
    ],
)
def test_a_companion_problem_is_named(text, said):
    found = read_companions({BESIDE: text}, METRICS)
    assert any(said in p and p.startswith(BESIDE) for p in found.problems)
    with pytest.raises(ValueError, match="companion files"):
        refuse_companions({BESIDE: text}, METRICS)


def test_one_malformed_entry_leaves_the_others_read():
    text = GOOD.replace("max: 0.05", "max: [1]")
    found = read_companions({BESIDE: text}, METRICS)
    assert found.metrics["orders.late"].problem
    assert found.metrics["orders.revenue"].problem is None


def test_a_companion_outside_the_repository_is_not_read(tmp_path):
    repo, outside = tmp_path / "repo", tmp_path / "elsewhere.yaml"
    (repo / "views").mkdir(parents=True)
    outside.write_text(GOOD)
    (repo / BESIDE).symlink_to(outside)
    found = load_companions(repo, METRICS)
    assert not found.metrics
    assert "outside the repository" in found.problems[0]


def test_pruning_cuts_the_entry_and_keeps_the_rest():
    left = pruned(GOOD, ["orders.revenue"])
    assert left == GOOD.split("  orders.revenue")[0]
    first = pruned(GOOD, ["orders.late"])
    assert first == GOOD.replace(
        "  orders.late:\n"
        "    limit: {max: 0.05, period: {grain: month}, time: orders.day}\n",
        "",
    )
    assert pruned(GOOD, ["orders.other"]) == GOOD
    emptied = pruned(GOOD, ["orders.late", "orders.revenue"])
    assert emptied is not None
    refuse_companions({BESIDE: emptied}, METRICS)
    assert pruned("version: 1\nmetrics: {orders.late: {}}", ["orders.late"]) is None


def test_updated_metrics_names_what_changed():
    after = GOOD.replace("0.05", "0.1")
    assert updated_metrics({BESIDE: GOOD}, {BESIDE: after}, METRICS) == ["orders.late"]
    assert updated_metrics({}, {BESIDE: GOOD}, METRICS) == METRICS[VIEW]
    assert updated_metrics({BESIDE: GOOD}, {BESIDE: GOOD}, METRICS) == []


def test_a_json_document_keeps_its_numbers():
    """`1e-06` is a number in JSON and text in YAML 1.1 (#2055)."""

    import json

    from exmergo_dex_core.transform.native_semantic import (
        _refuse_malformed_annotations,
    )
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    limit = {"max": 1e-06, "period": "all"}
    body = {"metrics": [{"name": "m", "ai_context": {"dex": {"limit": limit}}}]}

    def refuse(document):
        edit = PlanEdit(
            path="m.ossie.json",
            kind=EditKind.SEMANTIC_DOCUMENT,
            new_content=json.dumps(document),
        )
        _refuse_malformed_annotations([edit])

    refuse(body)
    limit["max"] = "a lot"
    with pytest.raises(ValueError, match="metric 'm'"):
        refuse(body)
