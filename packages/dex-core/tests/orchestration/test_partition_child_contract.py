"""What the component relies on for an unpartitioned child of a partitioned
model (#1740): a contract with Dagster's automation, pinned on Dagster's own
evaluator.

No partition mapping is written. With none, an unpartitioned asset's
dependency on a time-partitioned one is Dagster's ``AllPartitionMapping``
(``infer_partition_mapping``), and dagster-dbt's
``DagsterDbtTranslator.get_partition_mapping`` returns ``None``, so that
default applies. A dependency condition holds where "at least one partition"
of the dependency matches (``AutomationCondition.all_deps_match``), and mapping
a parent's true partitions down to an unpartitioned child returns the whole
child whenever any is true (``AssetGraphView.compute_mapped_subset``). So the
``on_cron`` condition the component gives a model,
``on_cron(cron, tz) & all_deps_blocking_checks_passed()``, requests the child
at the first tick after any parent partition was materialized since the cron
tick, and a failing blocking check on the parent holds it back.

Each case runs ``dg.evaluate_automation_conditions`` at synthetic evaluation
times over a daily-partitioned parent with a blocking check and an
unpartitioned child, the child's condition built by the component's own rule
and by the ejected module's, from a ``dex_schedule.yml`` entry. What was
requested is read from the evaluator's result, never from Dex. The control
adds a missing-partition wait (``~any_deps_missing()``, which ``eager()``
holds) to show the instrument sees the trap the component does not set.
"""

# No `from __future__ import annotations`: Dagster reads the asset functions'
# annotations to find their config class.

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

dg = pytest.importorskip("dagster")

from exmergo_dex_core.dagster import component as component_mod  # noqa: E402
from exmergo_dex_core.dagster import ejected as ejected_mod  # noqa: E402
from exmergo_dex_core.orchestration_schedule import load_schedule  # noqa: E402

CRON = "0 6 * * *"
START = "2026-12-01"
LATEST = "2026-12-09"
OLD = "2026-12-03"
#: T0 to T2 lead up to the 06:00 tick and pass it; T3 follows with no tick
#: between. At T3 the latest daily partition is LATEST. All lie in the past,
#: so every partition key is valid on any clock this runs on.
TIMES = (
    datetime(2026, 12, 10, 4, 0, tzinfo=UTC),
    datetime(2026, 12, 10, 5, 0, tzinfo=UTC),
    datetime(2026, 12, 10, 6, 0, 30, tzinfo=UTC),
)
T3 = datetime(2026, 12, 10, 6, 10, tzinfo=UTC)

SCHEDULE = f"""\
version: 1
entries:
  - model: fct_events
    trigger: downstream
    partitions: {{grain: day, start: "{START}"}}
    evidence: {{kind: consumer}}
  - model: mart_counts
    trigger: on_cron
    cron: "{CRON}"
    tz: UTC
    evidence: {{kind: default}}
"""

RULES: dict[str, Callable[..., Any]] = {
    "component": component_mod._condition,
    "ejected": ejected_mod._condition,
}


class _ParentRun(dg.Config):
    """Whether the parent's blocking check passes on this run."""

    ok: bool = True


def _child_condition(rule: str) -> Any:
    entries = {e.name: e for e in load_schedule(SCHEDULE).models()}
    return RULES[rule](entries["mart_counts"], None)


def _definitions(child_condition: Any) -> tuple[Any, Any, Any]:
    partitions = dg.DailyPartitionsDefinition(start_date=START, timezone="UTC")

    @dg.asset(
        name="fct_events",
        partitions_def=partitions,
        check_specs=[dg.AssetCheckSpec("ok", asset="fct_events", blocking=True)],
    )
    def parent(config: _ParentRun) -> dg.MaterializeResult:
        return dg.MaterializeResult(
            check_results=[dg.AssetCheckResult(check_name="ok", passed=config.ok)]
        )

    @dg.asset(name="mart_counts", deps=[parent], automation_condition=child_condition)
    def child() -> None:
        return None

    return dg.Definitions(assets=[parent, child]), parent, child


def _requested(
    child_condition: Any, action: tuple[str, bool] | None
) -> tuple[bool, list[bool]]:
    """Whether the evaluator requests the child at T3, after ``action`` (a
    parent partition and whether its check passes) ran between T2 and T3; and
    the parent's check results that run recorded."""

    definitions, parent, child = _definitions(child_condition)
    checks: list[bool] = []
    with dg.DagsterInstance.ephemeral() as instance:
        cursor = None
        for at in TIMES:
            result = dg.evaluate_automation_conditions(
                defs=definitions, instance=instance, evaluation_time=at, cursor=cursor
            )
            cursor = result.cursor
            assert not result.get_requested_partitions(child.key)
        if action is not None:
            partition, ok = action
            run = dg.materialize(
                [parent, child],
                selection=dg.AssetSelection.assets(parent.key),
                partition_key=partition,
                instance=instance,
                run_config={"ops": {"fct_events": {"config": {"ok": ok}}}},
                raise_on_error=False,
            )
            checks = [e.passed for e in run.get_asset_check_evaluations()]
        result = dg.evaluate_automation_conditions(
            defs=definitions, instance=instance, evaluation_time=T3, cursor=cursor
        )
        return bool(result.get_requested_partitions(child.key)), checks


def test_no_partition_mapping_is_written() -> None:
    """The child's dependency keeps Dagster's default: the translator writes
    no mapping, and the graph holds ``AllPartitionMapping``."""

    translator = ejected_mod.ScheduleTranslator(load_schedule(SCHEDULE))
    assert translator.get_partition_mapping({"name": "mart_counts"}, {}) is None
    definitions, parent, child = _definitions(_child_condition("component"))
    graph = definitions.resolve_asset_graph()
    mapping = graph.get_partition_mapping(child.key, parent.key)
    assert isinstance(mapping, dg.AllPartitionMapping)


@pytest.mark.parametrize("rule", sorted(RULES))
@pytest.mark.parametrize("partition", [LATEST, OLD], ids=["latest", "old"])
def test_the_child_is_requested_after_a_parent_partition(
    rule: str, partition: str
) -> None:
    """After the parent's latest partition, and after an older partition a
    backfill re-ran, the child is requested at the first tick."""

    requested, checks = _requested(_child_condition(rule), (partition, True))
    assert checks == [True]
    assert requested


@pytest.mark.parametrize("rule", sorted(RULES))
def test_the_child_is_not_requested_with_nothing_materialized(rule: str) -> None:
    requested, _checks = _requested(_child_condition(rule), None)
    assert not requested


@pytest.mark.parametrize("rule", sorted(RULES))
def test_a_failing_blocking_check_holds_the_child_back(rule: str) -> None:
    requested, checks = _requested(_child_condition(rule), (LATEST, False))
    assert checks == [False]
    assert not requested


@pytest.mark.parametrize("rule", sorted(RULES))
def test_a_passing_blocking_check_lets_the_child_run(rule: str) -> None:
    requested, checks = _requested(_child_condition(rule), (LATEST, True))
    assert checks == [True]
    assert requested


def test_the_instrument_sees_a_missing_partition_wait() -> None:
    """The control: the same condition with a missing-partition wait added
    (``eager()`` holds ``~any_deps_missing()``) waits on the parent's
    unmaterialized partitions forever, so the cases above would fail had the
    component set that trap."""

    trapped = _child_condition("component") & ~dg.AutomationCondition.any_deps_missing()
    requested, checks = _requested(trapped, (LATEST, True))
    assert checks == [True]
    assert not requested
