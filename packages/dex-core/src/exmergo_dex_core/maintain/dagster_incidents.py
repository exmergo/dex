"""Dagster's run history as an incident source (#1732).

:func:`~.dagster_runs.read_dagster_runs` reads the runs and their checks'
executions through Dagster's GraphQL API; this module turns that read into what
the fold takes: one :class:`~.observations.Observation` per check execution of a
dbt test, and one :class:`~.observations.RunRef` per run. It reads nothing
itself, so it is tested without an instance.

- **A check is a dbt test** where the component's graph file
  (``dex_schedule.graph.json``, #1785) names the test's ``unique_id`` for the
  check, or else where exactly one test of the manifest carries the check's name
  and is attached to the asset's model (or, with no graph, where exactly one test
  of the manifest carries that name). Any other check is not a dbt test Dex knows
  (``unmapped``), and a name several tests carry is ``ambiguous``: both are
  counted and never guessed. A Dex verify check the graph file lists under
  ``dex_checks`` (#1728) is no dbt test either: counted apart as ``dex_checks``
  and not folded, since it is keyed by its claim rather than by a test.
- **Only an evaluation measures a test.** A planned check without one is
  unobserved, even when a failed run resolves it to EXECUTION_FAILED.
- **A run's commit is the orchestrator's** (``orchestrator_commit``), read from
  the two named tags :data:`~.dagster_runs.COMMIT_TAG_KEYS`; a run carrying
  neither has none, and its commit reads ``unknown``.
- **Elementary first.** Where Elementary recorded the dbt invocation a Dagster
  run executed (its ``dbt_invocations.job_run_id`` is the run's id, under
  ``orchestrator: dagster``), the run is that invocation: Elementary's row is the
  observation for each test it recorded, the run takes the invocation's id and
  place in the order, and Dagster supplies the commit, as the invocation's
  ``orchestrator_commit``. A Dagster run Elementary did not record follows
  Elementary's newest run where it started after it, and is left out of the fold
  (``unplaced``) otherwise, as dbt's run results are (#1472).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ..verify_claims import ClaimKind
from .dagster_runs import SOURCE, DagsterRun
from .incidents import SourceHistory
from .observations import (
    Observation,
    ObservedPoint,
    RunRef,
    Subject,
)

__all__ = [
    "GRAPH_FILE",
    "SOURCE",
    "CheckTests",
    "DagsterHistory",
    "check_tests",
    "dagster_history",
]

#: The graph file the Dex component writes beside its schedule file
#: (:data:`exmergo_dex_core.dagster.component.GRAPH_FILE`), spelled here so the
#: CLI reads it with no Dagster import.
GRAPH_FILE = "dex_schedule.graph.json"

#: Which outcome a run keeps where two checks name one test: bad over good
#: over unobserved.
_RANK = {"bad": 0, "good": 1, "unobserved": 2}


@dataclass(frozen=True)
class CheckTests:
    """Each (asset key, check name) a dbt test, and those no one test answers."""

    tests: Mapping[tuple[str, str], str]
    ambiguous: frozenset[tuple[str, str]]


def _is_test(node: Any) -> bool:
    return isinstance(node, Mapping) and node.get("resource_type") == "test"


def _tests(manifest: Mapping[str, Any]) -> dict[str, list[tuple[str, Any]]]:
    """The manifest's test nodes, by name: each one's ``unique_id`` and node."""

    by_name: dict[str, list[tuple[str, Any]]] = {}
    for uid, node in (manifest.get("nodes") or {}).items():
        if not _is_test(node):
            continue
        name = node.get("name")
        if isinstance(name, str):
            by_name.setdefault(name, []).append((uid, node))
    return by_name


def _attached(node: Any, model: str) -> bool:
    attached = node.get("attached_node")
    if attached == model:
        return True
    depends = (node.get("depends_on") or {}).get("nodes") or ()
    return attached is None and model in depends


def check_tests(
    manifest: Mapping[str, Any],
    graph: Mapping[str, Any] | None,
    pairs: Iterable[tuple[str, str]],
) -> CheckTests:
    """The dbt test each ``(asset key, check name)`` in ``pairs`` is.

    ``graph`` is the component's graph file as loaded, or ``None`` where none was
    found: then only a check name that one test of the manifest carries maps.
    With a graph, a check on an asset the graph does not place on a model of
    this project maps to nothing.
    """

    nodes = manifest.get("nodes") or {}
    by_name = _tests(manifest)
    assets: dict[str, Mapping[str, Any]] = {}
    for asset in (graph or {}).get("assets") or ():
        if isinstance(asset, Mapping) and isinstance(asset.get("key"), str):
            assets[asset["key"]] = asset
    tests: dict[tuple[str, str], str] = {}
    ambiguous: set[tuple[str, str]] = set()
    for pair in set(pairs):
        key, name = pair
        asset = assets.get(key)
        named: str | None = None
        model: str | None = None
        if asset is not None:
            model = (
                asset.get("unique_id")
                if isinstance(asset.get("unique_id"), str)
                else None
            )
            for check in asset.get("checks") or ():
                if isinstance(check, Mapping) and check.get("name") == name:
                    uid = check.get("unique_id")
                    named = uid if isinstance(uid, str) else None
        if named is not None and _is_test(nodes.get(named)):
            tests[pair] = named
            continue
        if graph is not None and model is None:
            # The graph does not place the asset in this project: a check of
            # another code location on a shared instance is no test of ours.
            continue
        candidates = by_name.get(name, [])
        if model is not None:
            candidates = [
                (uid, node) for uid, node in candidates if _attached(node, model)
            ]
        if len(candidates) == 1:
            tests[pair] = candidates[0][0]
        elif candidates:
            ambiguous.add(pair)
    return CheckTests(tests=tests, ambiguous=frozenset(ambiguous))


@dataclass(frozen=True)
class DagsterHistory:
    """What the fold takes from one Dagster read, and how it got there.

    ``elementary`` is Elementary's history with each run a Dagster run executed
    carrying that run's commit as its ``orchestrator_commit``, or ``None`` where
    no Elementary history was handed in.
    """

    observations: tuple[Observation, ...]
    history: SourceHistory
    elementary: SourceHistory | None
    #: Runs folded: placed on their own, after Elementary's window, or as the
    #: Elementary invocation they executed.
    placed: int
    #: Runs Elementary recorded (by ``job_run_id``).
    matched: int
    #: Runs that started within Elementary's window and that it did not record:
    #: they have no place in the one order, so they are not folded.
    unplaced: int
    #: Runs carrying a commit tag.
    commits: int
    #: Check executions that are no dbt test Dex knows, or that several tests
    #: answer to.
    unmapped: int
    ambiguous: int
    #: Executions Elementary recorded too, whose row stands.
    superseded: int
    #: Executions of Dex verify's own checks (#1728): not dbt tests, not folded.
    dex_checks: int = 0
    # Original Dagster run IDs survive Elementary placement for artifact matching.
    unevaluated: tuple[tuple[str, str, str], ...] = ()


def _order(runs: Sequence[DagsterRun]) -> list[DagsterRun]:
    """Oldest first. ``runsOrError`` answers newest first."""

    return list(reversed(runs))


def dagster_history(
    runs: Sequence[DagsterRun],
    *,
    manifest: Mapping[str, Any],
    claims: Mapping[str, str],
    graph: Mapping[str, Any] | None = None,
    elementary: SourceHistory | None = None,
    elementary_observations: Iterable[Observation] = (),
    jobs: Mapping[str, Sequence[str]] | None = None,
) -> DagsterHistory:
    """The observations and history of ``runs``, placed on Elementary's order.

    ``jobs`` maps a Dagster run id to the Elementary invocations that recorded
    it, in invocation order (a run whose dbt steps ran apart holds several);
    ``elementary_observations`` are Elementary's, so a test Elementary recorded
    in one of them is not observed twice. The run is placed as the newest of
    them, and its commit given to each.
    """

    ordered = _order(runs)
    pairs = [
        (check.asset_key, check.check)
        for run in ordered
        for check in run.checks
        if check.read and check.status is not None
    ]
    mapped = check_tests(manifest, graph, pairs)
    dex_pairs = _dex_check_pairs(graph)
    by_invocation: dict[str, RunRef] = {}
    if elementary is not None:
        by_invocation = {ref.run: ref for ref in elementary.runs}
    # Only a measured outcome stands for Dagster's: an Elementary row read as
    # unobserved (a 0.16.4 pass that cannot tell) leaves Dagster's execution.
    recorded = {
        (o.run, o.test) for o in elementary_observations if o.outcome != "unobserved"
    }
    executed_by: dict[str, list[str]] = {}
    for dagster, invocations in (jobs or {}).items():
        known = [
            invocation for invocation in invocations if invocation in by_invocation
        ]
        if known:
            executed_by[dagster] = known

    newest = elementary.runs[-1] if elementary is not None and elementary.runs else None
    next_sequence = newest.sequence + 1 if newest is not None else 1
    refs: list[RunRef] = []
    commits_for: dict[str, str] = {}
    observations: list[Observation] = []
    matched = unplaced = unmapped = ambiguous = superseded = dex_checks = 0
    unevaluated: list[tuple[str, str, str]] = []
    for run in ordered:
        invocations = executed_by.get(run.run_id, [])
        if invocations:
            held = max(
                (by_invocation[invocation] for invocation in invocations),
                key=lambda ref: ref.sequence,
            )
            run_id, sequence = held.run, held.sequence
            matched += 1
            if run.commit is not None:
                commits_for.update(dict.fromkeys(invocations, run.commit))
        elif newest is None or (
            run.started_at is not None
            and newest.at is not None
            and run.started_at > newest.at
        ):
            run_id, sequence = run.run_id, next_sequence
            next_sequence += 1
        else:
            unplaced += 1
            continue
        refs.append(
            RunRef(
                run=run_id,
                sequence=sequence,
                at=run.started_at,
                orchestrator_commit=run.commit,
            )
        )
        kept: dict[str, Observation] = {}
        for check in run.checks:
            status = check.status
            if not check.read or status is None:
                continue
            pair = (check.asset_key, check.check)
            test = mapped.tests.get(pair)
            if pair in dex_pairs or (test is None and is_dex_check_name(check.check)):
                # Listed by today's graph, or named as every Dex check is: an
                # execution from before a claim changed keeps its name.
                dex_checks += 1
                continue
            if test is None:
                if pair in mapped.ambiguous:
                    ambiguous += 1
                else:
                    unmapped += 1
                continue
            if any((invocation, test) in recorded for invocation in invocations):
                superseded += 1
                continue
            observation = Observation(
                subject=Subject.of(test, claims.get(test)),
                test=test,
                outcome="unobserved"
                if check.success is None
                else "good"
                if check.success
                else "bad",
                source=SOURCE,
                run=run_id,
                sequence=sequence,
                at=run.started_at,
            )
            held_observation = kept.get(test)
            if (
                held_observation is None
                or _RANK[observation.outcome] < _RANK[held_observation.outcome]
            ):
                kept[test] = observation
        if run.status == "FAILURE":
            unevaluated.extend(
                (run.run_id, run_id, test)
                for test, obs in kept.items()
                if obs.outcome == "unobserved"
            )
        observations.extend(kept[test] for test in sorted(kept))

    refs.sort(key=lambda ref: ref.sequence)
    oldest = refs[0] if refs else None
    history = SourceHistory(
        name=SOURCE,
        runs=tuple(refs),
        retention_bound=(
            None
            if oldest is None
            else ObservedPoint(run=oldest.run, at=oldest.at, source=SOURCE)
        ),
    )
    updated = elementary
    if elementary is not None and commits_for:
        updated = elementary.model_copy(
            update={
                "runs": tuple(
                    ref.model_copy(update={"orchestrator_commit": commits_for[ref.run]})
                    if ref.run in commits_for
                    else ref
                    for ref in elementary.runs
                )
            }
        )
    return DagsterHistory(
        observations=tuple(observations),
        history=history,
        elementary=updated,
        placed=len(refs),
        matched=matched,
        unplaced=unplaced,
        commits=sum(1 for run in ordered if run.commit is not None),
        unmapped=unmapped,
        ambiguous=ambiguous,
        superseded=superseded,
        dex_checks=dex_checks,
        unevaluated=tuple(unevaluated),
    )


def _dex_check_pairs(graph: Mapping[str, Any] | None) -> frozenset[tuple[str, str]]:
    """Each Dex verify check the graph file lists, as (asset key, check name).
    A section that is not a list of checks lists none."""

    section = (graph or {}).get("dex_checks")
    checks = section.get("checks") if isinstance(section, Mapping) else None
    if not isinstance(checks, list):
        return frozenset()
    return frozenset(
        (check["asset"], check["check"])
        for check in checks
        if isinstance(check, Mapping)
        and isinstance(check.get("asset"), str)
        and isinstance(check.get("check"), str)
    )


#: A Dex verify check's name (:func:`~..dagster.verify_checks.check_name`):
#: ``dex_<kind>``, an optional column and list side, and the claim's first
#: eight hexadecimal digits. No dbt test Dex renders ends that way.
_DEX_CHECK_NAME = re.compile(
    r"^dex_(?:"
    + "|".join(sorted((kind.value for kind in ClaimKind), key=len, reverse=True))
    + r")(?:_[A-Za-z0-9_]+)?_[0-9a-f]{8}$"
)


def is_dex_check_name(name: str) -> bool:
    """Whether ``name`` is a Dex verify check's name."""

    return bool(_DEX_CHECK_NAME.match(name))
