"""`maintain verify` holds a metric to its declared limit (#2055).

The verdict is tested over a stand-in layer, so every answer a warehouse could give
is reachable; the period filter over each layer's own dialect; and the whole path
over a real SLayer layer on DuckDB, with no transformation project beside it.
"""

from __future__ import annotations

import datetime
import json
from types import SimpleNamespace
from typing import Any

import pytest

from exmergo_dex_core.explore.semantic import (
    SemanticBackendError,
    SemanticQuery,
    SemanticQueryRefusedError,
)
from exmergo_dex_core.explore.semantic import backend as backend_mod
from exmergo_dex_core.explore.semantic.period import (
    PeriodRequest,
    PeriodUnsupportedError,
    TimeRequiredError,
    cube_period_query,
    metricflow_period_query,
    predicate_period_query,
    slayer_period_query,
)
from exmergo_dex_core.guards.cost_guard import CostGuardError
from exmergo_dex_core.maintain import metric_limits
from exmergo_dex_core.maintain.metric_limits import LimitCheck
from exmergo_dex_core.metric_annotations import native_annotations
from exmergo_dex_core.semantic_catalog import (
    MetricComposition,
    MetricInfo,
    SemanticCatalogView,
    SemanticModelInfo,
)

TODAY = datetime.date(2026, 12, 24)


@pytest.fixture(autouse=True)
def _pinned_today(monkeypatch):
    monkeypatch.setattr(metric_limits, "_today", lambda: TODAY)


def _metric(name: str = "late", limit: Any = None, **fields: Any) -> MetricInfo:
    limit = {"max": 0.05, "period": {"grain": "month"}} if limit is None else limit
    return MetricInfo(
        name=name,
        type=fields.pop("type", "simple"),
        annotations=native_annotations({"dex": {"limit": limit}}),
        **fields,
    )


class Layer:
    """A layer Dex executes for, answering what the test tells it to."""

    vendor = "stand-in"

    def __init__(
        self, columns=("late",), cells=((0.01,),), truncated=False, error=None
    ):
        self.answer = SimpleNamespace(
            columns=list(columns),
            cells=[list(row) for row in cells],
            truncated=truncated,
            warnings=[],
            notes=[],
            execution="dex",
        )
        self.error = error
        self.ran: list[SemanticQuery] = []

    def period_query(self, metric, request):
        return metricflow_period_query(metric, request)

    def prepare(self, q, adapter):
        if self.error is not None:
            raise self.error
        return SimpleNamespace(estimate=7.0, execute=lambda: self.query(q))

    def query(self, q):
        self.ran.append(q)
        return self.answer


def _check(monkeypatch, layer, *metrics, scope=None, api=False, local=False):
    view = SemanticCatalogView(
        metrics=list(metrics) or [_metric()],
        semantic_models=[SemanticModelInfo(name="filings", model_ref="fct_filings")],
    )
    engine = SimpleNamespace(
        config=SimpleNamespace(semantic=SimpleNamespace(vendor="slayer")),
        semantic_catalog_source=lambda: SimpleNamespace(
            name="stand-in", semantic_catalog=lambda: view
        ),
    )
    import exmergo_dex_core.explore.semantic as semantic

    monkeypatch.setattr(semantic, "governed_layer", lambda *_a, **_k: layer)
    monkeypatch.setattr(semantic, "resolve_semantic_layer", lambda *_a, **_k: layer)
    return LimitCheck(engine, scope=scope, api=api, local=local)


def _run(check, ask=lambda _estimate, _count: None):
    return check.run(object(), ask)


# --- the verdict --------------------------------------------------------------------


def test_a_metric_outside_its_limit_is_a_finding_with_value_limit_and_period(
    monkeypatch,
):
    result = _run(_check(monkeypatch, Layer(cells=[[0.08]])))
    (record,) = result.records
    assert record["status"] == "contradicted"
    assert record["value"] == 0.08
    (finding,) = result.findings
    assert finding.code == "metric_out_of_bounds"
    assert (finding.identifier, finding.severity) == ("late", "high")
    assert finding.data["value"] == 0.08
    assert finding.data["limit"] == {"max": 0.05, "max_inclusive": True}
    assert finding.data["period"] == {
        "grain": "month",
        "last": 1,
        "first_day": "2026-11-01",
        "last_day": "2026-11-30",
    }
    assert result.suppressed is None


def test_the_finding_keeps_its_identity_as_the_period_and_value_move(monkeypatch):
    first = _run(_check(monkeypatch, Layer(cells=[[0.08]]))).findings[0]
    monkeypatch.setattr(
        metric_limits, "_today", lambda: TODAY + datetime.timedelta(days=40)
    )
    later = _run(_check(monkeypatch, Layer(cells=[[0.2]]))).findings[0]
    assert later.data["period"] != first.data["period"]
    assert later.finding_id == first.finding_id


def test_a_metric_inside_its_limit_is_recorded_as_checked(monkeypatch):
    result = _run(_check(monkeypatch, Layer(cells=[["0.05"]])))
    assert [r["status"] for r in result.records] == ["satisfied"]
    assert result.records[0]["value"] == 0.05
    assert not result.findings


@pytest.mark.parametrize("cells", [[], [[None]], [[float("nan")]], [["NaN"]], [[True]]])
def test_no_value_is_unchecked_never_within_the_limit(monkeypatch, cells):
    result = _run(_check(monkeypatch, Layer(cells=cells)))
    assert result.records[0]["status"] == "unchecked"
    assert result.records[0]["reason_code"] == "no_value"
    assert "no_value" in result.suppressed


GROUPED = {"max": 0.05, "period": {"grain": "month"}, "group_by": ["filing__region"]}


def test_every_group_is_held_to_the_limit(monkeypatch):
    layer = Layer(("filing__region", "LATE"), [["emea", 0.2], ["amer", 0.01]])
    result = _run(_check(monkeypatch, layer, _metric(limit=GROUPED)))
    (record,) = result.records
    assert record["groups_checked"] == 2
    assert record["groups_outside"] == [
        {"group": {"filing__region": "emea"}, "value": 0.2}
    ]
    assert "1 of 2 groups" in result.findings[0].detail
    assert "value" not in record


def test_a_group_with_no_value_leaves_the_limit_unchecked(monkeypatch):
    layer = Layer(("filing__region", "late"), [["emea", 0.01], ["amer", None]])
    result = _run(_check(monkeypatch, layer, _metric(limit=GROUPED)))
    assert result.records[0]["reason_code"] == "no_value"
    assert result.records[0]["groups_without_value"] == 1


def test_a_cut_result_only_ever_proves_a_breach(monkeypatch):
    columns = ("filing__region", "late")
    metric = _metric(limit=GROUPED)
    clean = _run(_check(monkeypatch, Layer(columns, [["a", 0.0]], True), metric))
    assert clean.records[0]["reason_code"] == "truncated"
    metric = _metric(limit=GROUPED)
    breach = _run(_check(monkeypatch, Layer(columns, [["a", 1]], True), metric))
    assert breach.records[0]["status"] == "contradicted"
    assert breach.findings[0].data["complete"] is False


def test_the_listed_groups_are_capped_and_counted(monkeypatch):
    cells = [[f"g{i}", 1] for i in range(50)]
    layer = Layer(("filing__region", "late"), cells)
    record = _run(_check(monkeypatch, layer, _metric(limit=GROUPED))).records[0]
    assert len(record["groups_outside"]) == metric_limits.GROUP_CAP
    assert record["groups_outside_count"] == 50


# --- what it costs, and who runs it ---------------------------------------------------


def test_nothing_runs_until_the_offer_is_taken(monkeypatch):
    layer = Layer()
    asked = []

    def ask(estimate, count):
        asked.append((estimate, count))
        return "offer"

    result = _run(_check(monkeypatch, layer, _metric(), _metric("other")), ask)
    assert asked == [(14.0, 2)]
    assert result.offer == "offer"
    assert layer.ran == []
    assert {r["reason_code"] for r in result.records} == {"not_confirmed"}


def test_a_cost_refusal_is_the_commands_not_one_metrics(monkeypatch):
    with pytest.raises(CostGuardError):
        _run(_check(monkeypatch, Layer(error=CostGuardError("over the ceiling"))))


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (SemanticQueryRefusedError("would surface PII"), "refused"),
        (SemanticBackendError("unknown metric"), "query_failed"),
        (RuntimeError("driver fell over"), "query_failed"),
    ],
)
def test_a_metric_that_cannot_be_computed_says_why(monkeypatch, error, reason):
    result = _run(_check(monkeypatch, Layer(error=error)))
    assert result.records[0]["reason_code"] == reason
    assert not result.findings


def test_a_vendor_run_layer_is_not_queried_and_the_record_says_how(monkeypatch):
    check = _check(monkeypatch, None)
    assert check.needs_connection is False
    record = _run(check).records[0]
    assert record["reason_code"] == "cost_not_boundable"
    assert record["command"].startswith("dex explore semantic query late --where ")
    assert record["command"].endswith(" --api")
    assert "2026-11-01" in record["command"]


def test_api_sends_the_query_to_the_vendor(monkeypatch):
    layer = Layer(cells=[[0.2]])
    layer.answer.execution = "vendor"
    layer.answer.warnings = ["cost guard unavailable"]
    check = _check(monkeypatch, layer, api=True)
    assert check.needs_connection is False

    def never(_estimate, _count):
        raise AssertionError("a vendor's query has no price to ask about")

    result = _run(check, never)
    assert len(layer.ran) == 1
    assert result.records[0]["execution"] == "vendor"
    assert result.warnings == ["cost guard unavailable"]
    assert result.findings


def test_a_layer_with_no_runtime_is_declared_and_not_checked(monkeypatch):
    check = _check(monkeypatch, SimpleNamespace(vendor="ossie"))
    assert check.needs_connection is False
    assert _run(check).records[0]["reason_code"] == "no_query_runtime"


def _config(vendor, deployment):
    return SimpleNamespace(
        config=SimpleNamespace(
            semantic=SimpleNamespace(vendor=vendor, deployment=deployment, backend=None)
        )
    )


def test_the_default_execution_is_the_one_dex_can_price(monkeypatch):
    seen = []
    monkeypatch.setattr(
        backend_mod, "resolve_semantic_layer", lambda _e, **k: seen.append(k) or "layer"
    )
    assert backend_mod.governed_layer(_config("dbt", "dbt_cloud")) is None
    assert seen == []
    # Cube Cloud renders and dex executes, whatever `explore semantic` defaults to.
    assert backend_mod.governed_layer(_config("cube", "cube_cloud")) == "layer"
    assert backend_mod.governed_layer(_config("dbt", "dbt_cloud"), local=True)
    assert seen == [{"local": True}, {"local": True}]


# --- what is in scope -----------------------------------------------------------------


def test_a_limit_that_cannot_be_read_is_unchecked(monkeypatch):
    layer = Layer()
    result = _run(_check(monkeypatch, layer, _metric(limit={"max": 1})))
    assert result.records[0]["reason_code"] == "invalid_limit"
    assert "period" in result.records[0]["detail"]
    assert layer.ran == []


@pytest.mark.parametrize(
    ("scope", "expected"),
    [
        ({"late"}, ["late"]),
        ({"fct_filings"}, ["late"]),
        ({"other"}, ["other"]),
        ({"nothing"}, []),
    ],
)
def test_a_selector_names_a_metric_or_the_model_it_reads(monkeypatch, scope, expected):
    metrics = [_metric(semantic_models=["filings"]), _metric("other")]
    layer = Layer(("late",))
    result = _run(_check(monkeypatch, layer, *metrics, scope=scope))
    assert [r["metric"] for r in result.records] == expected
    if not expected:
        assert result.suppressed == "no metric in scope declares a limit"


def test_a_selector_names_a_model_built_under_another_name(monkeypatch):
    """The catalog names an aliased model by its alias; the project's relations
    say which model that is."""

    check = _check(
        monkeypatch, Layer(), _metric(semantic_models=["filings"]), scope={"fct_x"}
    )
    view = check._engine.semantic_catalog_source().semantic_catalog()
    view.semantic_models[0].relation = "wh.main.public_name"
    check.model_relations = {"fct_x": "main.public_name", "other": "main.other"}
    assert [r["metric"] for r in _run(check).records] == ["late"]


def test_a_period_before_the_calendar_leaves_the_other_limits_judged(monkeypatch):
    far = _metric(limit={"max": 1, "period": {"grain": "year", "last": 3660}})
    result = _run(_check(monkeypatch, Layer(("other",)), far, _metric("other")))
    assert result.records[0]["reason_code"] == "period_unsupported"
    assert result.records[1]["status"] == "satisfied"


def test_a_dbt_limit_that_is_not_compiled_yet_is_unchecked(monkeypatch, tmp_path):
    """One annotated metric in the old manifest does not vouch for the rest."""

    import os

    def metric(name, limit=None):
        meta = {"config": {"meta": {"dex": {"limit": limit}}}} if limit else {}
        return {"name": name, "type": "simple", "type_params": {}, **meta}

    old = {"max": 1, "period": "all"}
    (tmp_path / "models").mkdir()
    (tmp_path / "target").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: p\nversion: '1'\nprofile: p\n")
    manifest = tmp_path / "target" / "semantic_manifest.json"
    metrics = [metric("kept", old), metric("changed", old), metric("added")]
    manifest.write_text(
        json.dumps({"semantic_models": [{"name": "m"}], "metrics": metrics})
    )
    new = [metric("kept", old), metric("changed", {**old, "max": 2})]
    models = tmp_path / "models" / "m.yml"
    models.write_text(json.dumps({"metrics": [*new, metric("added", old)]}))
    os.utime(manifest, (1, 1))

    engine = SimpleNamespace(
        config=SimpleNamespace(semantic=SimpleNamespace(vendor="dbt")),
        project_dir=lambda: tmp_path,
        semantic_catalog_source=lambda: SimpleNamespace(
            name="dbt",
            semantic_catalog=lambda: SemanticCatalogView(
                metrics=[
                    _metric("kept", old),
                    _metric("changed", old),
                    MetricInfo("added", "simple"),
                ]
            ),
        ),
    )
    import exmergo_dex_core.explore.semantic as semantic

    monkeypatch.setattr(
        semantic, "governed_layer", lambda *_a, **_k: Layer(("kept",), [[0]])
    )
    records = {r["metric"]: r for r in _run(LimitCheck(engine)).records}
    assert records["kept"]["status"] == "satisfied"
    for name in ("added", "changed"):
        assert records[name]["reason_code"] == "stale_definition"

    # `new` is in no compiled layer, so nothing says which model it reads.
    models.write_text(json.dumps({"metrics": [metric("new", old)]}))
    by_model = _run(LimitCheck(engine, scope={"fct_orders"}))
    assert by_model.records == []
    assert "new declares a limit and is not compiled yet" in by_model.suppressed
    by_name = _run(LimitCheck(engine, scope={"kept"}))
    assert [r["metric"] for r in by_name.records] == ["kept"]
    assert by_name.warnings == []


# --- the period, in each layer's dialect ----------------------------------------

MONTH = {
    "start": datetime.date(2026, 11, 1),
    "end": datetime.date(2026, 12, 1),
    "grain": "month",
}


def test_metricflow_filters_metric_time_by_the_day():
    q = metricflow_period_query(_metric(), PeriodRequest(**MONTH, group_by=("r",)))
    axis = "{{ TimeDimension('metric_time', 'day') }}"
    assert q.where == [f"{axis} >= '2026-11-01' and {axis} < '2026-12-01'"]
    assert q.group_by == ["r"]
    named = metricflow_period_query(
        _metric(), PeriodRequest(**MONTH, time="filing__filed_at")
    )
    assert "TimeDimension('filing__filed_at', 'day')" in named.where[0]


def test_metricflow_groups_a_windowed_metric_by_its_one_period():
    metric = _metric(type="cumulative")
    q = metricflow_period_query(metric, PeriodRequest(**MONTH))
    assert q.group_by == ["metric_time__month"]
    assert "'month'" in q.where[0]
    with pytest.raises(PeriodUnsupportedError):
        metricflow_period_query(metric, PeriodRequest(**MONTH, last=3))
    with pytest.raises(PeriodUnsupportedError):
        metricflow_period_query(metric, PeriodRequest())


def test_the_period_bucket_is_no_group(monkeypatch):
    layer = Layer(("metric_time__month", "late"), [["2026-11-01", 0.2]])
    record = _run(_check(monkeypatch, layer, _metric(type="cumulative"))).records[0]
    assert record["value"] == 0.2
    assert "groups_checked" not in record


# --- the value a cumulative metric reports for a period (#2217) ------------------


def _running(name="late", *, period_agg=None, grain="month", **fields) -> MetricInfo:
    fields.setdefault("queryable_granularities", ["day", "week", "month"])
    params = {"requires_metric_time": True}
    return _metric(
        name,
        limit={"min": 1000, "period": {"grain": grain}},
        type="cumulative",
        vendor_params=params | ({"period_agg": period_agg} if period_agg else {}),
        **fields,
    )


def _bucket(grain="month", value=100) -> Layer:
    start = "2026-12-23" if grain == "day" else "2026-11-01"
    return Layer((f"metric_time__{grain}", "late"), [[start, value]])


@pytest.mark.parametrize("period_agg", [None, "first"])
def test_a_cumulative_limit_held_to_the_first_day_says_so(monkeypatch, period_agg):
    result = _run(_check(monkeypatch, _bucket(), _running(period_agg=period_agg)))
    (record,) = result.records
    assert (record["period_agg"], record["value_day"]) == ("first", "2026-11-01")
    assert (record["status"], record["value"]) == ("contradicted", 100)
    (warning,) = result.warnings
    assert warning.startswith("late is cumulative with period_agg: first")
    assert "2026-11-01, or the next day with data" in warning
    assert "period_agg: last on late" in warning
    assert result.findings[0].data["value_day"] == "2026-11-01"


def test_a_limit_the_first_day_satisfies_is_warned_about_too(monkeypatch):
    result = _run(_check(monkeypatch, _bucket(value=2000), _running()))
    assert result.records[0]["status"] == "satisfied"
    assert "2026-11-01" in result.warnings[0]


@pytest.mark.parametrize("period_agg", ["last", "average"])
def test_a_stated_period_agg_is_recorded_without_a_warning(monkeypatch, period_agg):
    result = _run(_check(monkeypatch, _bucket(), _running(period_agg=period_agg)))
    assert result.records[0]["period_agg"] == period_agg
    assert "value_day" not in result.records[0]
    assert result.warnings == []


@pytest.mark.parametrize(
    ("grain", "finest"), [("day", "day"), ("week", "week"), ("month", "month")]
)
def test_a_period_with_one_value_has_nothing_to_say(monkeypatch, grain, finest):
    """MetricFlow applies ``period_agg`` to a grain coarser than the metric's own."""

    metric = _running(grain=grain, queryable_granularities=[finest])
    result = _run(_check(monkeypatch, _bucket(grain), metric))
    assert "period_agg" not in result.records[0]
    assert result.warnings == []


# The values below are MetricFlow 0.214's, on DuckDB with dbt 1.12.5: 100 orders a day
# from 2026-09-25, 5 of them in the first hour, and the clock at TODAY.


def test_a_weekly_metric_is_held_to_the_week_the_period_starts_in(monkeypatch):
    """An all-time total by week: 3,800 orders up to the week of 2026-10-26, whose last
    day is the period's first. The first week inside the period has 4,500."""

    metric = _running(queryable_granularities=["week", "month"])
    result = _run(_check(monkeypatch, _bucket(value=3800), metric))
    assert result.records[0]["value_day"] == "2026-10-26"
    (warning,) = result.warnings
    assert "the value for the first week of the month" in warning
    assert "the week starting 2026-10-26, or the next week with data" in warning


@pytest.mark.parametrize(
    ("grain", "value", "day"),
    [("day", 8905, "2026-12-23"), ("month", 3705, "2026-11-01")],
)
def test_an_hourly_metric_is_held_to_the_first_hour(monkeypatch, grain, value, day):
    """An all-time total by hour. The day closed at 9,000 and the month at 6,700."""

    metric = _running(grain=grain, queryable_granularities=["hour", "day", "month"])
    result = _run(_check(monkeypatch, _bucket(grain, value), metric))
    record = result.records[0]
    assert (record["period_agg"], record["value_day"]) == ("first", day)
    (warning,) = result.warnings
    assert f"the value for the first hour of the {grain}" in warning
    assert f"{day} 00:00, or the next hour with data" in warning


@pytest.mark.parametrize(
    ("numerator", "denominator", "value"),
    [("to_date", "total", 0.03333333333333333), ("total", "to_date", 30)],
)
def test_a_ratio_names_its_cumulative_input(monkeypatch, numerator, denominator, value):
    """The month's first 100 orders against its 3,000, either way up."""

    ratio = _metric(
        type="ratio",
        composition=MetricComposition(numerator=numerator, denominator=denominator),
    )
    inputs = [MetricInfo("to_date", "cumulative"), MetricInfo("total", "simple")]
    result = _run(_check(monkeypatch, _bucket(value=value), ratio, *inputs))
    assert "period_agg" not in result.records[0]
    (warning,) = result.warnings
    assert warning.startswith("late reads the cumulative metric to_date with")
    assert "2026-11-01" in warning


def test_a_metric_that_is_not_cumulative_has_the_record_it_had(monkeypatch):
    result = _run(_check(monkeypatch, Layer()))
    assert set(result.records[0]) == {
        "metric",
        "source",
        "limit",
        "period",
        "execution",
        "value",
        "status",
    }
    assert result.warnings == []


def _over(*inputs: str, **vendor_params: Any) -> MetricInfo:
    return _metric(
        type="derived",
        composition=MetricComposition(expr="a / b", input_metrics=list(inputs)),
        vendor_params=vendor_params or None,
    )


def test_a_derived_metric_names_its_cumulative_input(monkeypatch):
    metrics = [
        _over("to_date", "closing"),
        MetricInfo("to_date", "cumulative"),
        MetricInfo("closing", "cumulative", vendor_params={"period_agg": "last"}),
    ]
    result = _run(_check(monkeypatch, _bucket(value=0.01), *metrics))
    assert "period_agg" not in result.records[0]
    (warning,) = result.warnings
    assert warning.startswith("late reads the cumulative metric to_date with")
    assert "2026-11-01" in warning
    assert "period_agg: last on to_date" in warning


@pytest.mark.parametrize(
    "offset",
    [
        {"offset_windows": {"prior": {"count": 1, "granularity": "month"}}},
        {"offset_to_grain": {"prior": "month"}},
    ],
)
def test_only_an_offset_input_is_named_without_a_day(monkeypatch, offset):
    """Its value comes from another period, so the limit's first day is not its."""

    metrics = [
        _over("current", "prior", requires_metric_time=True, **offset),
        MetricInfo("current", "cumulative"),
        MetricInfo("prior", "cumulative"),
    ]
    current, prior = _run(_check(monkeypatch, _bucket(), *metrics)).warnings
    assert "metric current with" in current
    assert "2026-11-01" in current
    assert "metric prior with" in prior
    assert "2026-" not in prior


def test_each_input_offset_to_a_grain_is_read_by_name():
    from exmergo_dex_core.dbt_project import _metricflow_params

    inputs = [{"name": "a"}, {"name": "b", "offset_to_grain": "month"}]
    vendor = _metricflow_params({"type": "derived"}, {"metrics": inputs})
    assert vendor == {
        "offset_to_grain": {"b": "month"},
        "requires_metric_time": True,
    }


def test_a_limit_only_the_vendor_can_run_says_it_beside_the_command(monkeypatch):
    result = _run(_check(monkeypatch, None, _running()))
    assert result.records[0]["reason_code"] == "cost_not_boundable"
    assert result.records[0]["period_agg"] == "first"
    assert len(result.warnings) == 1


def test_a_period_the_layer_refuses_has_no_value_to_describe(monkeypatch):
    metric = _running()
    metric.annotations = native_annotations(
        {"dex": {"limit": {"max": 1, "period": {"grain": "month", "last": 3}}}}
    )
    result = _run(_check(monkeypatch, _bucket(), metric))
    assert result.records[0]["reason_code"] == "period_unsupported"
    assert "period_agg" not in result.records[0]
    assert result.warnings == []


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ({"type_params": {"cumulative_type_params": {"period_agg": "last"}}}, "last"),
        ({"type_params": {}, "period_agg": "LAST"}, "last"),
        ({"type_params": {"cumulative_type_params": {"period_agg": None}}}, None),
        ({"type_params": {}}, None),
    ],
)
def test_both_spellings_of_period_agg_are_read(entry, expected):
    from exmergo_dex_core.dbt_project import _metricflow_params

    params = entry["type_params"]
    vendor = _metricflow_params({"type": "cumulative", **entry}, params)
    assert vendor.get("period_agg") == expected
    simple = _metricflow_params({"type": "simple", **entry}, params)
    assert simple is None


def test_a_derived_metric_over_a_windowed_one_is_windowed():
    inner = _metric("orders.running", type="cumulative")
    outer = _metric(
        "orders.share",
        type="ratio",
        composition=MetricComposition(numerator="running", denominator="total"),
    )
    request = PeriodRequest(**MONTH, metrics={"orders.running": inner})
    with pytest.raises(PeriodUnsupportedError):
        cube_period_query(outer, request)


def test_the_other_layers_spell_the_same_period():
    metric = _metric("orders.late", time_axis=["ordered_at"])
    slayer = slayer_period_query(metric, PeriodRequest(**MONTH))
    predicate = "ordered_at >= '2026-11-01' AND ordered_at < '2026-12-01'"
    assert slayer.where == [predicate]
    # Cube's range includes its last day whole.
    cube = json.loads(cube_period_query(metric, PeriodRequest(**MONTH)).where[0])
    assert cube == {
        "member": "orders.ordered_at",
        "operator": "inDateRange",
        "values": ["2026-11-01", "2026-11-30"],
    }
    view = predicate_period_query(metric, PeriodRequest(**MONTH, time="orders.day"))
    assert view.where == ["orders.day >= '2026-11-01' AND orders.day < '2026-12-01'"]
    with pytest.raises(TimeRequiredError):
        predicate_period_query(metric, PeriodRequest(**MONTH))
    assert predicate_period_query(metric, PeriodRequest()).where == []


def test_a_slayer_transform_reads_past_its_period():
    metric = _metric(
        "orders.running",
        type="formula",
        time_axis=["ordered_at"],
        composition=MetricComposition(expr="cumsum(sum(amount))"),
    )
    with pytest.raises(PeriodUnsupportedError):
        slayer_period_query(metric, PeriodRequest(**MONTH))


def test_a_slayer_formula_over_a_windowed_measure_is_windowed():
    running = _metric(
        "orders.running",
        type="formula",
        composition=MetricComposition(expr="cumsum(sum(amount))"),
    )
    share = _metric(
        "orders.share",
        type="formula",
        time_axis=["ordered_at"],
        composition=MetricComposition(expr="running / total"),
    )
    with pytest.raises(PeriodUnsupportedError):
        slayer_period_query(
            share, PeriodRequest(**MONTH, metrics={"orders.running": running})
        )


# --- end to end, with no transformation project ---------------------------------


@pytest.fixture
def slayer_repo(tmp_path):
    from exmergo_dex_core.slayer import dependency

    if dependency.installed_version() != dependency.SLAYER_VERSION:
        pytest.skip("the [slayer] extra is not installed")
    import yaml

    from exmergo_dex_core.slayer.loader import FORMAT_VERSION

    duckdb = pytest.importorskip("duckdb")
    conn = duckdb.connect(str(tmp_path / "shop.duckdb"))
    conn.execute("CREATE TABLE orders (id INT, ordered_at TIMESTAMP, late INT, r TEXT)")
    conn.executemany(
        "INSERT INTO orders VALUES (?, ?, ?, ?)",
        [
            (1, "2026-10-31 23:59:59", 1, "x"),  # the day before the period
            (2, "2026-11-01 00:00:00", 0, "x"),
            (3, "2026-11-30 23:59:59", 1, "x"),
            (4, "2026-12-01 00:00:00", 1, "y"),  # the period in progress
        ],
    )
    conn.close()

    def meta(**limit):
        return {"dex": {"limit": {"period": {"grain": "month"}, **limit}}}

    model = {
        "version": FORMAT_VERSION,
        "name": "orders",
        "sql_table": "shop.main.orders",
        "data_source": "wh",
        "default_time_dimension": "ordered_at",
        "columns": [
            {"name": "id", "type": "INT", "primary_key": True},
            {"name": "ordered_at", "type": "TIMESTAMP"},
            {"name": "late", "type": "INT"},
        ],
        "measures": [
            {"name": "late_share", "formula": "late:avg", "meta": meta(max=0.4)},
            {"name": "count", "formula": "*:count", "meta": meta(min=2, max=2)},
            {"name": "free", "formula": "*:count"},
        ],
    }
    (tmp_path / "s" / "models" / "wh").mkdir(parents=True)
    (tmp_path / "s" / "models" / "wh" / "orders.yaml").write_text(yaml.safe_dump(model))
    (tmp_path / ".dex").mkdir()
    config = {
        "connector": "duckdb",
        "duckdb": {"path": str(tmp_path / "shop.duckdb")},
        "semantic": {
            "vendor": "slayer",
            "slayer": {"base_dir": "s", "models": ["models/wh/orders.yaml"]},
        },
    }
    (tmp_path / ".dex" / "config.yml").write_text(yaml.safe_dump(config))
    return tmp_path


def test_verify_computes_the_period_and_nothing_beside_it(slayer_repo, capsys):
    from exmergo_dex_core.cli import main
    from exmergo_dex_core.engine import DexEngine

    assert main(["--repo-root", str(slayer_repo), "maintain", "verify"]) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    records = {r["metric"]: r for r in data["metric_limits"]}
    # Two orders in November, one late: the days on either side are left out.
    assert set(records) == {"orders.late_share", "orders.count"}
    assert records["orders.late_share"]["value"] == 0.5
    assert records["orders.count"]["value"] == 2
    assert records["orders.count"]["status"] == "satisfied"
    codes = [f["code"] for f in data["findings"]]
    assert codes == ["metric_out_of_bounds"]
    assert "metric_limit" not in data["suppressed"]

    library = DexEngine.from_repo(str(slayer_repo)).verify().data()
    assert library["metric_limits"] == data["metric_limits"]
    assert library["findings"] == data["findings"]


def test_verify_takes_a_metric_as_its_selector(slayer_repo):
    from exmergo_dex_core.engine import DexEngine

    result = DexEngine.from_repo(str(slayer_repo)).verify(["orders.count"])
    assert [r["metric"] for r in result.metric_limits] == ["orders.count"]
    assert result.findings == []


def test_verify_refuses_an_execution_the_layer_lacks(slayer_repo):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.errors import DexError

    engine = DexEngine.from_repo(str(slayer_repo))
    with pytest.raises(DexError, match="not both"):
        engine.verify(api=True, local=True)
    with pytest.raises(DexError, match="no hosted execution"):
        engine.verify(api=True)


def test_the_catalog_lists_the_limit_beside_the_metric(slayer_repo):
    from exmergo_dex_core.engine import DexEngine

    listed = DexEngine.from_repo(str(slayer_repo)).semantic_list().data()["metrics"]
    by_name = {metric["name"]: metric for metric in listed}
    assert by_name["orders.count"]["annotations"] == {
        "source": {"kind": "native_metadata"},
        "limit": {
            "min": 2,
            "min_inclusive": True,
            "max": 2,
            "max_inclusive": True,
            "period": {"grain": "month", "last": 1},
        },
    }
    assert "annotations" not in by_name["orders.free"]
