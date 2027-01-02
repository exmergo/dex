"""Dev-target dbt builds: prod-refusing, preflight-gated, subprocess-isolated.

The refusal and the cost gate live here in the engine, not in the command layer,
so every caller is gated: prod-target execution is never initiated by dex, and
nothing runs unconfirmed. The target rule is two-layered: an allowlist (``dev``
or the configured ``dbt_target``) and a denylist backstop that config cannot
whitelist, so a misconfigured ``dbt_target: prod`` still refuses.

dbt runs as a subprocess rather than in-process: dbt logs to stdout, and the
command contract is exactly one JSON envelope there, so the run is isolated and
only a sanitized summary crosses the boundary. Node results come from dbt's own
``run_results.json`` in the artifact directory for this build, not from
scraping log text. That directory is ``<project>/target`` unless the caller
named a runtime or an artifact directory.
"""

from __future__ import annotations

import contextlib
import csv
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any, NamedTuple

import yaml
from pydantic import BaseModel

from ..dbt_project import (
    PROFILES_FILE,
    DbtProjectError,
    Edit,
    EditOp,
    contained_path,
    manifest_node_label,
    profiles_dir,
    strip_relation_quoting,
    types_equal,
)
from ..dbt_project import load as load_project
from ..envelope import Cost, EstimateQuality, Paradigm, redact
from ..errors import DexError, PrerequisiteError
from ..guards.cost_guard import UPTIME_LINE, preflight
from ..manifest_paths import posix
from ..value_mask import mask_values
from .artifact_runtime import (
    DEFAULT_ARTIFACT_POLICY,
    artifact_directory_label,
    artifact_paths,
    clear_run_results,
    dbt_runtime_key,
    prepare_artifact_dir,
    readable_artifact_dir,
    resolve_build_artifact_dir,
    sanitize_artifact_directory,
    shared_target_dir,
)
from .evidence import provider_operation_id
from .node_record import record_node_runs

# Names that mean production no matter what the config says. The build target
# must additionally be on the allowlist (dev or the configured dbt_target); this
# set is the backstop config cannot override.
_PROD_TARGET_NAMES = {"prod", "production", "prd", "live", "release", "main"}

_DBT_TIMEOUT_SECONDS = 600.0
_DEPS_TIMEOUT_SECONDS = 300.0
_PARSE_TIMEOUT_SECONDS = 120.0

# Envelope hygiene for dbt output: enough of each message to act on, never a
# multi-KB traceback, never the same message twice.
_MESSAGE_MAX_CHARS = 400
# Appended when a message is cut at the cap, so a reader knows the rest exists
# rather than taking the cut for the whole of what dbt said.
_MESSAGE_CUT_NOTE = f"... (cut at {_MESSAGE_MAX_CHARS} characters)"
_MESSAGE_CAP = 20

Runner = Callable[[list[str]], subprocess.CompletedProcess]


class DependencyPolicy(str, Enum):
    """What a build does when a declared package is not installed.

    ``INSTALL`` is what an interactive user wants and what every build did before
    this existed: run ``dbt deps`` post-gate so a first build never fails on a
    step the agent has no verb for. ``REFUSE`` is what a sandbox wants: no
    network, a pinned dependency set, and a build that must not quietly reach out
    and resolve a package. The refusal names the packages, which a dbt failure
    would not.
    """

    INSTALL = "install"
    REFUSE = "refuse"


class ProdTargetRefusedError(DexError):
    pass


class DbtRunError(DexError):
    pass


class DbtStoppedAtBudgetError(DbtRunError):
    """dbt ran for all the confirmed budget left for it and Dex stopped it
    (#1817). ``seconds`` is how long it ran, on the wall clock: what the
    connector settles the stopped run at, since no artifact says more."""

    def __init__(
        self,
        message: str,
        *,
        seconds: float,
        stop: Any = None,
        finished: Sequence[float] = (),
    ) -> None:
        super().__init__(message)
        self.seconds = seconds
        #: What the connector's ``on_deadline`` hook reported, where it has one.
        self.stop = stop
        #: The execution time of each node dbt reported finished before it was
        #: stopped, read from its output: a stopped run writes no run results.
        self.finished = tuple(finished)


#: The dbt log events that report one finished node with its execution time.
_NODE_RESULT_EVENTS = frozenset(
    {"LogModelResult", "LogTestResult", "LogSeedResult", "LogSnapshotResult"}
)


def finished_execution_times(stdout: str | None) -> list[float]:
    """The execution time of each node a ``--log-format json`` dbt output
    reports finished, in the order it printed them. Lines that are not such an
    event are skipped, so a run cut off mid-line still reads."""

    times: list[float] = []
    for line in (stdout or "").splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        info, data = event.get("info"), event.get("data")
        if not isinstance(info, dict) or not isinstance(data, dict):
            continue
        if info.get("name") not in _NODE_RESULT_EVENTS:
            continue
        with contextlib.suppress(TypeError, ValueError):
            times.append(float(data.get("execution_time") or 0.0))
    return times


def assert_dev_target(
    target: str, configured: str | None = None, *, prod: str | None = None
) -> str:
    """Refuse anything that is not an explicit dev target.

    The denylist is checked first and wins even over the configured target, so
    configuration alone can never route a build at production. ``prod`` is the
    project's own production target (``dbt_prod_target``, #1462), refused by
    name before anything else, so a production target whose name looks like
    nothing production (``analytics``) is refused too.
    """

    if prod and target.lower() == prod.lower():
        raise ProdTargetRefusedError(
            f"target '{target}' is the production target (dbt_prod_target in "
            ".dex/config.yml); dex never initiates prod-target execution "
            "(builds are dev-target only)"
        )
    if target.lower() in _PROD_TARGET_NAMES:
        raise ProdTargetRefusedError(
            f"target '{target}' looks like production; dex never initiates "
            "prod-target execution (builds are dev-target only)"
        )
    allowed = {"dev"} | ({configured} if configured else set())
    if target not in allowed:
        raise ProdTargetRefusedError(
            f"target '{target}' is not the dev target; allowed here: "
            f"{', '.join(sorted(allowed))} (set dbt_target in .dex/config.yml to "
            "name your dev target)"
        )
    return target


def build(
    project_dir: Path | str | None = None,
    *,
    target: str,
    configured_target: str | None = None,
    prod_target: str | None = None,
    select: str | None = None,
    ceiling: float | None = None,
    confirmed: bool = False,
    paradigm: Paradigm = Paradigm.FREE_LOCAL,
    connector: str | None = None,
    estimate: float | None = None,
    estimate_quality: EstimateQuality | None = None,
    dev_target_check: Callable[[], list[str]] | None = None,
    runner: Runner | None = None,
    timeout: float = _DBT_TIMEOUT_SECONDS,
    dependencies: DependencyPolicy = DependencyPolicy.INSTALL,
    guarded_subset: bool = False,
    approved_functions: frozenset[str] | None = None,
    runtime_key: str | None = None,
    artifact_directory: Path | str | None = None,
    artifact_policy: str = DEFAULT_ARTIFACT_POLICY,
    relation_columns: RelationColumns | None = None,
    full_refresh: bool = False,
    run_cwd: Path | None = None,
    seed_history_directory: Path | None = None,
    budget_seconds: float | None = None,
    on_deadline: Callable[[], Any] | None = None,
    document_binding: Callable[[], str | None] | None = None,
) -> tuple[dict[str, Any], Cost]:
    """Run ``dbt build`` against a dev target, gated. Returns (summary, cost).

    Refusal order is deliberate. The target check runs first, so a prod target is
    refused outright rather than merely unconfirmed. ``dev_target_check`` runs
    next, before the cost gate: it is free, and a dev target that has drifted or
    does not exist makes the build impossible, so the user should learn that
    instead of being asked to weigh a budget for a run that cannot succeed. It
    returns warnings and raises to refuse; the callable is injected so the engine
    stays independent of connection handling and testable without a warehouse.

    On a billed paradigm ``estimate`` is the whole-build cost the command layer
    priced from a free ``dbt compile`` dry-run of each node (see
    :func:`compile_estimate`); it is ``None`` only when that pricing could not be
    produced (no reachable connection, a compile failure), in which case the
    ceiling and confirmation gates still bind and the profile's per-statement
    server-side cap (``maximum_bytes_billed`` on BigQuery, a statement timeout on
    the others) is the backstop. The gate here is defense in depth: the command
    layer has already run the confirm handshake from the same estimate, and this
    re-check binds every caller of the engine regardless.

    Where dbt writes is decided once, before anything runs, and every dbt
    invocation below gets it as ``--target-path`` (issue #1014).
    ``artifact_directory`` names it outright. ``runtime_key`` is the older
    spelling from #883: reuse a clean shared target path, isolate on a
    collision. Otherwise ``artifact_policy`` decides, through
    :func:`~.artifact_runtime.resolve_build_artifact_dir`: ``isolated`` (the
    default) is Dex's own ``<target-path>/dex/<runtime>``, and ``shared`` is the
    project's target path, refused when another runtime left it incompatible.
    The summary names the directory under ``artifact_directory``.

    ``full_refresh`` passes ``--full-refresh`` to ``dbt build``, which rebuilds
    each selected incremental model and seed from scratch (issue #1015). The
    summary's ``full_refresh`` then names them, with any whose own
    ``full_refresh: false`` config makes dbt ignore the flag. The stale-seed
    pre-step is skipped, since the build itself now refreshes every seed it
    selects.

    ``relation_columns`` reads the dev target: it takes seed relation names and
    returns the columns of each one that exists, each a name or a ``(name,
    type)`` pair. With it, a seed whose CSV header or declared ``column_types``
    no longer match its relation (see :func:`stale_seeds`) is rebuilt with
    ``dbt seed --full-refresh`` right before the build, and the summary says so
    under ``full_refresh``. Injected like ``dev_target_check``, and for the same
    reason; without it the build runs as it always has.

    ``budget_seconds`` is what is left of the confirmed budget for a connector
    whose dbt adapter Dex cannot hand a server-side cap (#1817): dbt is held to
    it on the wall clock and stopped there, raising
    :class:`DbtStoppedAtBudgetError`, after ``on_deadline`` has had its chance
    to stop dbt's statement on the warehouse. Ignored where ``runner`` is given.
    """

    assert_dev_target(target, configured_target, prod=prod_target)

    if project_dir is None:
        raise DbtRunError("no dbt project directory resolved for the build")
    # Absolute so --project-dir/--profiles-dir cannot resolve a second time
    # against the cwd we pin below: a relative project dir would otherwise
    # double (dbt would look for project/project and fail).
    project = Path(project_dir).resolve()

    # Resolved ahead of every gate: it is free, and a shared directory another
    # runtime left incompatible refuses here, before anyone weighs a budget.
    if artifact_directory is not None:
        artifacts = Path(artifact_directory)
        if not artifacts.is_absolute():
            artifacts = project / artifacts
        artifacts.mkdir(parents=True, exist_ok=True)
    elif runtime_key is not None:
        artifacts = prepare_artifact_dir(
            project,
            runtime_key,
            shared_relative=str(shared_target_dir(project)),
        )
    else:
        artifacts = resolve_build_artifact_dir(project, artifact_policy)

    target_warnings = dev_target_check() if dev_target_check is not None else []

    if dependencies is DependencyPolicy.REFUSE:
        assert_packages_installed(project)

    gate_estimate = 0.0 if paradigm is Paradigm.FREE_LOCAL else estimate
    cost = preflight(
        gate_estimate,
        ceiling,
        paradigm=paradigm,
        confirmed=confirmed,
        # Carried so a finished build reports its estimate's worth exactly as the
        # confirmation ask did. Without it the handshake said `exact` and the run
        # it authorized came back claiming nothing had been priced.
        estimate_quality=estimate_quality,
    )

    # Most real projects carry a packages.yml, and dbt refuses to compile until
    # its packages are installed; running deps here (post-gate) means the first
    # build never fails on a missing `dbt deps` step the agent has no verb for.
    # A sandbox with no network asks for the refusal before the subprocess, so
    # the policy is read ahead of the presence check rather than inside it: the
    # useful message names the packages, and `dbt deps` failing to reach a
    # registry does not.
    deps_ran = False
    if needs_deps(project):
        deps_summary = deps(project, runner=runner)
        deps_ran = True
        if not deps_summary["success"]:
            return {
                "target": target,
                "success": False,
                "returncode": deps_summary["returncode"],
                "nodes": [],
                "counts": {},
                "messages": deps_summary["messages"],
                "deps": {"ran": True, "success": False},
            }, cost

    flags = [
        "--target",
        target,
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(profiles_dir(project).resolve()),
        "--log-format",
        "json",
        "--target-path",
        str(artifacts),
    ]
    # A copy's logs go with it, and a failure's "full output" line names the file.
    detached = (
        run_cwd is not None and Path(run_cwd).resolve() != Path(project).resolve()
    )
    log_file = None
    if detached:
        log_file = Path(artifacts) / "logs" / "dbt.log"
        flags += ["--log-path", str(log_file.parent)]
    argv = [_dbt_executable(), "build", *flags]
    if select:
        argv += ["--select", select]
    if full_refresh:
        argv.append("--full-refresh")

    # A hard compile-time/parse-time failure (a Jinja context error, for
    # instance) dies before dbt ever reaches node execution, so it never
    # (re)writes run_results.json -- a stale one left over from a prior
    # successful build would otherwise still be sitting there, and _summarize
    # would report its node results as if they belonged to this invocation
    # (issue #76). Clearing the resolved directory first means "file absent"
    # always means "this invocation wrote nothing", never "an old invocation's
    # results carried over". The shared directory is left untouched when this
    # runtime was isolated away from it.
    from .seed_history import remember_seed_types

    seed_history_directory = seed_history_directory or artifacts
    prior_seed_types: dict[str, dict[str, str]] = {}
    try:
        prior_seed_types = remember_seed_types(
            artifacts, seed_history_directory, target
        )
    except (OSError, ValueError) as exc:
        target_warnings = [*target_warnings, f"could not read seed type history: {exc}"]
    # cwd is pinned to the project dir so relative paths in profiles.yml (for
    # example a DuckDB `path: ./dev.duckdb`) resolve against the project, never
    # against whatever directory the caller happened to launch from.
    # A cold checkout builds a copy and keeps cwd at the real project, for the
    # relative DuckDB path the comment above is about (see `ShadowRun`).
    # Where no server-side cap carries the budget (#1817), the runner holds
    # dbt to what is left of it and stops it there.
    run = runner or (
        watched_runner(
            min(timeout, budget_seconds),
            run_cwd or project,
            env=_build_env(connector, paradigm, ceiling),
            on_deadline=on_deadline,
        )
        if budget_seconds is not None
        else _default_runner(
            timeout, run_cwd or project, env=_build_env(connector, paradigm, ceiling)
        )
    )
    if guarded_subset or approved_functions:
        from ..adapters import get_dialect

        with compile_directory(artifacts, guarded_subset) as checked:
            _compile_checked(
                project,
                target=target,
                select=select,
                runner=run,
                artifacts=checked,
                full_refresh=full_refresh,
                dialect=get_dialect(connector or "duckdb"),
                guarded_subset=guarded_subset,
                approved_functions=approved_functions,
            )
    clear_run_results(artifacts)
    stale: list[dict[str, Any]] = []
    # A requested full refresh rebuilds every seed the build selects, stale or
    # not, so the pre-step would only drop the same tables twice.
    if relation_columns is not None and not full_refresh:
        try:
            stale = _seeds_to_refresh(
                project,
                artifacts,
                flags,
                select,
                run,
                relation_columns,
                prior_seed_types=prior_seed_types,
            )
        except Exception as exc:
            # Reported, never raised: a check that cannot read the dev target
            # must not break a build dbt could run, nor go quiet about it.
            target_warnings = [
                *target_warnings,
                "could not compare seed headers and column types with the dev target "
                f"({type(exc).__name__}: {exc}); a seed whose columns changed "
                "fails as dbt reports it, and a changed column_types entry "
                "may not apply",
            ]
    # After every gate above, so a refused build has dropped nothing.
    refreshed: list[str] = []
    if stale:
        seed_argv = [_dbt_executable(), "seed", "--full-refresh", *flags]
        seed_argv += ["--select", " ".join(_exact_seed(node) for node in stale)]
        clear_run_results(artifacts)
        seed_run = run(seed_argv)
        record_node_runs(artifacts)
        seeded = _summarize(
            project,
            target,
            seed_run,
            artifact_directory=artifacts,
            label_root=run_cwd if detached else None,
        )
        try:
            remember_seed_types(artifacts, seed_history_directory, target)
        except (OSError, ValueError) as exc:
            target_warnings = [
                *target_warnings,
                f"could not save seed type history: {exc}",
            ]
        refreshed = [node["name"] for node in seeded["nodes"]]
        if not seeded["success"]:
            seeded["full_refresh"] = {
                "seeds": refreshed or [str(node["name"]) for node in stale],
                "success": False,
            }
            return seeded, cost
        # The build that follows reloads these seeds and tests them, so its own
        # results are the evidence; the refresh's are not.
        clear_run_results(artifacts)
    digest = document_binding() if document_binding else None
    checked_at = datetime.now(UTC).isoformat()
    completed = run(argv)
    # A persistent change during dbt invalidates the pre-build observation.
    if document_binding and (not digest or document_binding() != digest):
        digest = None
        target_warnings = [
            *target_warnings,
            "build_not_bound: could not confirm the document edits "
            "in the build checkout before and after dbt. A cold checkout "
            "can rewrite local package paths.",
        ]
    # Before anything else reads or replaces it: the next build overwrites this
    # run_results.json, and the record keeps what this one attempted (#1524).
    record_node_runs(
        artifacts,
        binding=(digest, checked_at) if digest else None,
        logged_id=_logged_invocation_id(completed),
    )

    summary = _summarize(
        project,
        target,
        completed,
        artifact_directory=artifacts,
        log_file=log_file,
        label_root=run_cwd if detached else None,
    )
    if digest:
        summary["bound_document_digest"] = digest
    if select is not None:
        summary.setdefault("selection", select)
    try:
        remember_seed_types(artifacts, seed_history_directory, target)
    except (OSError, ValueError) as exc:
        target_warnings = [*target_warnings, f"could not save seed type history: {exc}"]
    if deps_ran:
        summary["deps"] = {"ran": True, "success": True}
    if full_refresh:
        rebuilt = full_refresh_nodes(artifacts)
        summary["full_refresh"] = {
            "requested": True,
            **rebuilt,
            "success": bool(summary["success"]),
        }
        if not select:
            target_warnings = [
                *target_warnings,
                full_refresh_unselected_warning(rebuilt),
            ]
    elif refreshed:
        summary["full_refresh"] = {"seeds": refreshed, "success": True}
        reasons = {
            str(node["name"]): node.get("dex_stale_reason", "header") for node in stale
        }
        by_header = [name for name in refreshed if reasons.get(name) != "column_types"]
        by_types = [name for name in refreshed if reasons.get(name) == "column_types"]
        if by_header:
            target_warnings = [
                *target_warnings,
                f"rebuilt {', '.join(by_header)} with dbt seed --full-refresh before "
                "the build: its CSV header no longer matched the columns of its "
                "relation in the dev target, and a changed header either fails to "
                "load into the table dbt already built or loads values into the "
                "wrong columns",
            ]
        if by_types:
            target_warnings = [
                *target_warnings,
                f"rebuilt {', '.join(by_types)} with dbt seed --full-refresh before "
                "the build: its declared column_types no longer matched the column "
                "types of its relation in the dev target, and a reload into the "
                "table dbt already built keeps the old types",
            ]
    if target_warnings:
        # Notes, not failure causes: kept out of `messages`, whose first entry
        # is promoted to the envelope's error line on failure.
        summary["notes"] = list(target_warnings)
    return summary, cost


#: A reader of the dev target: seed relation names to the columns of each one
#: that exists, in order. A column is its name, or ``(name, type)`` where the
#: reader knows the type, which is what lets a declared ``column_types`` change
#: count as stale (issue #1083).
RelationColumns = Callable[[list[str]], dict[str, list[Any]]]


def _column_name_and_type(column: Any) -> tuple[str, str | None]:
    """Read a column name with an optional metadata type."""

    if isinstance(column, (tuple, list)):
        name, data_type = column[0], column[1] if len(column) > 1 else None
        return str(name), str(data_type) if data_type else None
    return str(column), None


def stale_seeds(
    manifest_path: Path,
    project: Path,
    relation_columns: RelationColumns,
    *,
    prior_seed_types: dict[str, dict[str, str]] | None = None,
) -> dict[str, dict[str, Any]]:
    """The seeds whose CSV header or declared column types no longer match the
    relation they load into, as ``unique_id`` to manifest node. Each node
    returned carries ``dex_stale_reason``: ``header`` or ``column_types``.

    dbt reloads a seed into the table it already built unless told to rebuild
    it, so a header that gained or lost a column fails to load (issue #943), and
    on dbt-duckdb, which loads by position, one that reordered its columns loads
    each value under the wrong name. Likewise a ``column_types`` entry changed
    after the table was built is ignored: the reload keeps the old column type,
    so a type repair to the project's own input data silently does nothing
    (issue #1083). Only ``--full-refresh`` recreates the table. Names compare
    case-insensitively, since a warehouse may fold them, and in order; types
    compare through :func:`types_equal`, so an equivalent spelling is not a
    change, and only where the reader reports one. A seed whose relation does not
    exist yet is not stale: dbt creates it. ``prior_seed_types`` records the last
    successful load, so deleting a type declaration also triggers a refresh and
    restores CSV inference. A missing history entry makes no removal claim.
    """

    nodes: dict[str, Any] = {}
    with contextlib.suppress(OSError, json.JSONDecodeError, AttributeError):
        nodes = json.loads(manifest_path.read_text(encoding="utf-8")).get("nodes") or {}
    seeds = {
        strip_relation_quoting(node["relation_name"]): (unique_id, node)
        for unique_id, node in nodes.items()
        if isinstance(node, dict)
        and node.get("resource_type") == "seed"
        and node.get("fqn")
        and node.get("relation_name")
        and node.get("original_file_path")
    }
    if not seeds:
        return {}
    live = relation_columns(list(seeds))
    stale: dict[str, dict[str, Any]] = {}
    for relation, (unique_id, node) in seeds.items():
        columns = live.get(relation)
        if not columns:
            continue
        delimiter = (node.get("config") or {}).get("delimiter") or ","
        csv_file = Path(node.get("root_path") or project) / node["original_file_path"]
        try:
            with csv_file.open(encoding="utf-8-sig", newline="") as handle:
                header = next(csv.reader(handle, delimiter=delimiter), [])
        except OSError:
            continue
        live_columns = [_column_name_and_type(column) for column in columns]
        if [name.lower() for name, _ in live_columns] != [h.lower() for h in header]:
            stale[unique_id] = {**node, "dex_stale_reason": "header"}
            continue
        declared = (node.get("config") or {}).get("column_types") or {}
        from .seed_history import column_types

        removed = set((prior_seed_types or {}).get(unique_id, {})) - set(
            column_types(node.get("config") or {})
        )
        if removed:
            stale[unique_id] = {**node, "dex_stale_reason": "column_types"}
            continue
        live_types = {name.lower(): data_type for name, data_type in live_columns}
        if isinstance(declared, dict) and any(
            isinstance(declared_type, str)
            and live_types.get(str(name).strip('"`').lower())
            and not types_equal(
                declared_type, live_types[str(name).strip('"`').lower()]
            )
            for name, declared_type in declared.items()
        ):
            stale[unique_id] = {**node, "dex_stale_reason": "column_types"}
    return stale


def _seeds_to_refresh(
    project: Path,
    artifacts: Path,
    flags: list[str],
    select: str | None,
    run: Runner,
    relation_columns: RelationColumns,
    *,
    prior_seed_types: dict[str, dict[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """The manifest node of each stale seed this build selects.

    A full refresh drops the table, so a seed the build would not select is left
    alone. dex does not evaluate dbt's selector language, which includes a
    project's default selector, so ``dbt ls`` answers which seeds the build
    selects. It parses afresh for this target, so neither a cleaned target
    directory nor a manifest another target left behind decides which table a
    seed loads into.
    """

    argv = [_dbt_executable(), "ls", "--quiet", "--resource-type", "seed"]
    argv += ["--output", "json", "--output-keys", "unique_id", *flags]
    if select:
        argv += ["--select", select]
    listed: set[str] = set()
    for line in (run(argv).stdout or "").splitlines():
        # Under --log-format json each printed node is a PrintEvent whose
        # message is that node's own JSON.
        with contextlib.suppress(ValueError, TypeError, KeyError, AttributeError):
            event = json.loads(line)
            if event["info"]["name"] == "PrintEvent":
                listed.add(json.loads(event["data"]["msg"])["unique_id"])
    if not listed:
        return []
    stale = stale_seeds(
        artifact_paths(artifacts).manifest,
        project,
        relation_columns,
        prior_seed_types=prior_seed_types,
    )
    return [stale[unique_id] for unique_id in sorted(stale) if unique_id in listed]


def exact_node_selector(node: Mapping[str, Any]) -> str:
    """A dbt selection matching this one manifest node and nothing else.

    dbt's fqn method also matches an fqn without its package and as a prefix,
    which reaches a same-named node in another package or the nodes in a
    directory of the same name, so the package and the file name pin it. dbt reads
    ``*``, ``?`` and ``[`` in either as a pattern, so a literal one is escaped.
    """

    fqn = [str(part) for part in node["fqn"]]
    name = Path(str(node["original_file_path"])).name
    full_name = glob.escape(".".join(fqn))
    return f"package:{fqn[0]},fqn:{full_name},file:{glob.escape(name)}"


def _exact_seed(node: dict[str, Any]) -> str:
    """A dbt selection matching this one seed and nothing else."""

    return exact_node_selector(node)


@contextlib.contextmanager
def shadow_project(
    project_dir: Path | str, edits: Sequence[Edit] = (), *, skip_packages: bool = False
) -> Iterator[Path]:
    """A throwaway copy of the project with ``edits`` overlaid, yielded by path.

    The copy is what lets dex run dbt against a hypothetical version of a project
    without touching the real one: everything dbt writes into it (``target/``,
    ``logs/``, any stray database a relative profile path would create) lives and
    dies with the copy.

    ``dbt_packages/`` is deliberately copied, because parsing needs the installed
    macros. Warehouse files deliberately are not: they can be huge, and a copy of
    a database is not the database, so a caller that needs the real warehouse must
    reach it through the profile rather than through the tree. ``.dex`` matters
    when the project is the repo root. ``skip_packages`` leaves ``dbt_packages/``
    out, for a caller about to install it afresh.
    """

    project = Path(project_dir).resolve()
    view = load_project(project)
    by_name = shutil.ignore_patterns(".git", ".venv", ".dex", "*.duckdb", "*.db")
    # A configured target-path holds artifacts as surely as `target/` does,
    # Dex's own isolated ones included (issue #1014). It is skipped by its full
    # path: `target-path: models/target` must not skip `models/`.
    packages = packages_dir(project).resolve()
    artifacts: Path | None = None
    with contextlib.suppress(ValueError, OSError):
        configured = shared_target_dir(project).resolve()
        if configured != project and configured.is_relative_to(project):
            artifacts = configured

    def ignore(directory: str, names: list[str]) -> set[str]:
        skipped = set(by_name(directory, names))
        # At the root only: `models/logs/` is a folder of models, not dbt's logs.
        if Path(directory).resolve() == project:
            skipped.update(name for name in names if name in ("target", "logs"))
        if artifacts is not None and Path(directory).resolve() == artifacts.parent:
            skipped.update(name for name in names if name == artifacts.name)
        if skip_packages and Path(directory).resolve() == packages.parent:
            skipped.update(name for name in names if name == packages.name)
        return skipped

    with tempfile.TemporaryDirectory(prefix="dex-shadow-") as tmp:
        shadow = Path(tmp) / (project.name or "project")
        shutil.copytree(project, shadow, ignore=ignore)
        for edit in edits:
            edit_path = contained_path(shadow, edit.path, view)
            if edit.op is EditOp.DELETE:
                # Remove it from the copy so the parse runs against the true
                # post-deletion tree: a surviving ref() to it fails dbt's parse.
                edit_path.unlink(missing_ok=True)
            else:
                edit_path.parent.mkdir(parents=True, exist_ok=True)
                edit_path.write_text(edit.new_content, encoding="utf-8")
        yield shadow


def shadow_parse(
    project_dir: Path | str,
    edits: list[Edit],
    *,
    target: str | None = None,
    runner: Runner | None = None,
    timeout: float = _PARSE_TIMEOUT_SECONDS,
    keep_manifest: bool = False,
) -> dict[str, Any]:
    """Validate proposed edits with dbt's own parser, without touching the project.

    The project is copied to a throwaway directory (warehouse files and build
    artifacts excluded), the edits are overlaid there, and ``dbt parse`` runs
    against the copy with cwd pinned to it, so everything dbt writes (target/,
    logs/, any stray database a relative profile path would create) lives and
    dies with the copy.

    Returns ``{"available", "reason", "success", "messages"}``: unavailable
    means the caller degrades to a warning (dbt or profiles missing, mirroring
    the schema-validation fallback). When available, ``success`` says whether
    the parse itself passed; ``messages`` is populated either way, since dbt
    logs deprecation notices on a project that parses cleanly, and a plan that
    validates today should not go on to warn about them for the first time at
    `transform build` (#55). On failure, ``messages`` are the parse errors
    (dbt's own summary event leads if present; see :func:`_collect_messages`).

    ``keep_manifest`` adds ``manifest``, the parsed ``manifest.json`` of the
    post-change copy (``None`` where it could not be read), for a caller that
    must confirm what dbt resolved rather than what the files suggest (#859).
    """

    # Absolute so --profiles-dir (pointing at the real project) does not
    # resolve against the shadow tempdir we pin as cwd below.
    project = Path(project_dir).resolve()
    try:
        executable = _dbt_executable()
    except DbtRunError:
        return {
            "available": False,
            "reason": "dbt is not installed; plan validated by schema checks only",
            "success": None,
            "messages": [],
        }
    try:
        profiles = profiles_dir(project)
    except DbtProjectError:
        return {
            "available": False,
            "reason": "no profiles.yml found; dbt parse skipped",
            "success": None,
            "messages": [],
        }

    with shadow_project(project, edits) as shadow:
        # A profiles.yml edit only takes effect if dbt reads the shadowed copy;
        # pointing --profiles-dir at the real project would parse the edit
        # against the unedited profile. Redirect to the shadow when the
        # project-local profiles is the one being edited (the copytree already
        # placed it there and the overlay above wrote the new content).
        profiles_arg = profiles.resolve()
        if profiles_arg == project and any(
            Path(edit.path).name == PROFILES_FILE and Path(edit.path).parent == Path()
            for edit in edits
        ):
            profiles_arg = shadow.resolve()
        argv = [
            executable,
            "parse",
            "--project-dir",
            str(shadow),
            "--profiles-dir",
            str(profiles_arg),
            "--log-format",
            "json",
        ]
        if target:
            argv += ["--target", target]
        manifest_dir = shadow / ".dex-parse-target"
        if keep_manifest:
            argv += ["--target-path", str(manifest_dir)]
        run = runner or _default_runner(timeout, shadow)
        completed = run(argv)
        success = completed.returncode == 0
        manifest: dict[str, Any] | None = None
        if keep_manifest and success:
            with contextlib.suppress(OSError, ValueError):
                loaded = json.loads(
                    (manifest_dir / "manifest.json").read_text(encoding="utf-8")
                )
                manifest = loaded if isinstance(loaded, dict) else None
        # Collected unconditionally: a passing parse can still have logged
        # deprecation notices, which the caller surfaces as plan-time warnings
        # rather than letting the author discover them for the first time at
        # `transform build`.
        messages = _collect_messages(completed)
        if not success and not messages:
            messages = ["dbt parse failed"]
    result: dict[str, Any] = {
        "available": True,
        "reason": None,
        "success": success,
        "messages": messages,
    }
    if keep_manifest:
        result["manifest"] = manifest
    return result


# dbt reads these from the environment, and each one can silently change which
# tests run, what a status means, or where dbt writes. A mutation run has to mean
# the same thing on every machine, and the one that matters most is
# `DBT_INDIRECT_SELECTION`: set to `cautious` it drops the tests from the
# selection, every mutant then survives, and the report says the suite is weak
# when in fact it was never asked.
_ISOLATED_ENV_SCRUBBED = (
    "DBT_TARGET_PATH",
    "DBT_LOG_PATH",
    "DBT_STATE",
    "DBT_DEFER_STATE",
    "DBT_STORE_FAILURES",
    "DBT_WARN_ERROR",
    "DBT_WARN_ERROR_OPTIONS",
    "DBT_RESOURCE_TYPES",
    "DBT_EXCLUDE_RESOURCE_TYPES",
    "DBT_SELECTOR",
    "DBT_EMPTY",
    "DBT_FULL_REFRESH",
    "DBT_INDIRECT_SELECTION",
    "DBT_DEFER",
    "DBT_FAVOR_STATE",
    "DBT_FAIL_FAST",
)

# Credentials in the agent's environment that dbt never reads, withheld from
# every dbt child. dbt runs project and package code, and Jinja's `env_var()`
# reads any variable the child holds, so whatever is left here is readable by
# every macro in every installed package. A deny list rather than an allowlist,
# because dex-rendered profiles read warehouse credentials (`PGPASSWORD`,
# `SNOWFLAKE_PASSWORD`, `DATABRICKS_TOKEN`, ...) from this same environment, and
# a hand-written profile may read any name it likes.
_CHILD_ENV_WITHHELD = (
    # ClickHouse Cloud control-plane keys: dex's usage preflight reads them, dbt
    # connects with the SQL user's password.
    "CLICKHOUSE_CLOUD_API_KEY",
    "CLICKHOUSE_CLOUD_API_SECRET",
    "DEX_TEST_CH_CLOUD_API_KEY",
    "DEX_TEST_CH_CLOUD_API_SECRET",
    # The hosted Semantic Layer token belongs to dex's own GraphQL client.
    "DBT_SL_TOKEN",
    # The test suite's MotherDuck token. `MOTHERDUCK_TOKEN` and
    # `motherduck_token` reach dbt, which builds on MotherDuck (#1816), as
    # every other connector's credential does.
    "DEX_TEST_MOTHERDUCK_TOKEN",
    # Source-forge and agent-host tokens.
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "GHRS_TOKEN",
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "CLAUDE_CODE_OAUTH_TOKEN",
)


def _child_environ(*, isolated: bool = False) -> dict[str, str]:
    """The environment every dbt child starts from.

    The parent's environment minus the credentials dbt never reads, with usage
    tracking off. ``isolated`` also drops the ``DBT_*`` settings that change
    what a run means, for the shadow runs whose verdict must not depend on the
    caller's machine; an ordinary build keeps them, since a user's own
    ``DBT_TARGET_PATH`` is theirs to set.
    """

    withheld = set(_CHILD_ENV_WITHHELD)
    if isolated:
        withheld.update(_ISOLATED_ENV_SCRUBBED)
        # dbt 1.12 reads each of these first as `DBT_ENGINE_<NAME>`, so the old
        # name alone would leave the setting in place.
        withheld.update(
            name.replace("DBT_", "DBT_ENGINE_", 1) for name in _ISOLATED_ENV_SCRUBBED
        )
    env = {key: value for key, value in os.environ.items() if key not in withheld}
    # dbt writes a `.user.yml` into the profiles directory when usage tracking
    # is on, and the profiles directory here is often the real project.
    env["DO_NOT_TRACK"] = "1"
    return env


class ShadowRun:
    """A copied project that dbt can be run against many times, never the real one.

    :func:`shadow_parse` copies a project to parse it once. This is the same
    isolation held open across a sequence of invocations, which is what mutation
    coverage needs: one copy, then a compile and N test runs against it, each
    with a different version of one model's file, and an aggregate ``show`` for
    each survivor. The verbs are ``parse``, ``compile``, ``test`` and ``show``,
    never ``run`` or ``build``: none of them can materialize a relation.

    Stateful by nature, hence a class rather than a function taking the same six
    arguments each call: it owns the copy's lifetime, and dbt's partial-parse
    cache inside the copy is what keeps run N+1 from re-parsing the whole project.

    **cwd stays at the real project, and every artifact path is passed as a flag.**
    That split is deliberate and it is the only arrangement that is safe on every
    connector. dbt resolves ``target/`` and ``logs/`` against ``--project-dir``,
    so the flags keep its writes inside the copy; dbt-duckdb resolves a relative
    ``path:`` in the profile against the *process* cwd, so leaving cwd at the real
    project is what lets a copied project still reach the real dev database.
    Copying or linking the database instead would split it from its
    write-ahead log, which risks the user's data rather than merely confusing dbt.
    """

    def __init__(
        self,
        project_dir: Path | str,
        *,
        target: str,
        connector: str | None = None,
        paradigm: Paradigm = Paradigm.FREE_LOCAL,
        ceiling: float | None = None,
        runner: Runner | None = None,
        timeout: float = _DBT_TIMEOUT_SECONDS,
    ):
        self.project = Path(project_dir).resolve()
        self.target = target
        self._connector = connector
        self._paradigm = paradigm
        self._ceiling = ceiling
        self._runner = runner
        self._timeout = timeout
        self._stack = contextlib.ExitStack()
        self.shadow: Path | None = None
        self.view = None

    def __enter__(self) -> ShadowRun:
        self.view = load_project(self.project)
        self.shadow = self._stack.enter_context(shadow_project(self.project))
        return self

    def __exit__(self, *exc: object) -> None:
        self._stack.close()
        self.shadow = None

    def write(self, rel_path: str, text: str) -> None:
        """Put a file into the copy, confined to the project's editing surface."""

        path = contained_path(self._require_shadow(), rel_path, self.view)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def remove(self, rel_path: str) -> None:
        """Take a file back out of the copy, confined the same way as ``write``."""

        contained_path(self._require_shadow(), rel_path, self.view).unlink(
            missing_ok=True
        )

    def strip_run_hooks(self) -> list[str]:
        """Drop ``on-run-start`` and ``on-run-end`` from the copy.

        A hook fires once per invocation, and this runs dbt once per mutant, so a
        project whose hooks grant permissions or write an audit row would do that
        N+1 times for a command the user thinks of as read-only.

        dbt also runs the hooks every installed package declares in its own
        ``dbt_project.yml`` (``task/run.py``, 1.11.11 and 1.12.5), and a
        package such as Elementary declares them there and nowhere else, so
        those go too (#1307). Only files inside the copy are written. Returns
        the project names whose hooks went, the root project's first.
        """

        stripped: list[str] = []
        for path, inside in self._project_files():
            # A file that may lie outside the copy is never written.
            if not inside:
                continue
            parsed = _hooked_project(path)
            if parsed is None:
                continue
            for key in _RUN_HOOK_KEYS:
                parsed.pop(key, None)
            path.write_text(yaml.safe_dump(parsed, sort_keys=False), encoding="utf-8")
            stripped.append(_project_label(parsed, path))
        return stripped

    def run_hooks_outside_copy(self) -> list[str]:
        """The installed packages whose run hooks ``strip_run_hooks`` cannot reach.

        An absolute or far-climbing ``packages-install-path`` names the same
        directory from the copy as from the project, so the packages there are
        not copied and their ``dbt_project.yml`` is the real one, which is
        never written. dbt still runs the hooks it declares on every
        invocation, so a caller that runs dbt once per mutant refuses where
        this is not empty. Read only.
        """

        return [
            _project_label(parsed, path)
            for path, inside in self._project_files()
            if not inside and (parsed := _hooked_project(path)) is not None
        ]

    def _project_files(self) -> list[tuple[Path, bool]]:
        """The copy's root ``dbt_project.yml`` and each installed package's,
        with whether it lies inside the copy."""

        shadow = self._require_shadow()
        files = [shadow / "dbt_project.yml"]
        packages = packages_dir(shadow)
        if packages.is_dir():
            files.extend(
                directory / "dbt_project.yml"
                for directory in sorted(packages.iterdir())
                if directory.is_dir()
            )
        located: list[tuple[Path, bool]] = []
        for path in files:
            try:
                inside = path.resolve().is_relative_to(shadow.resolve())
            except (OSError, ValueError):
                inside = False
            located.append((path, inside))
        return located

    def disable_package_models(self, package: str) -> Callable[[], None]:
        """Disable every model of ``package`` in the copy, and return the undo.

        Written as ``models: <package>: +enabled: false`` in the copy's root
        ``dbt_project.yml``, over whatever the project set there. dbt gives a
        package's ``on-run-*`` operations the package's model config, so they
        are disabled with the models (read at Elementary 0.16.4 and 0.26.1). A
        more specific ``+enabled`` further down the package's tree still wins,
        so a caller reads the parse afterwards rather than trusting the write.
        """

        def disable(parsed: dict[str, Any]) -> None:
            models = parsed.get("models")
            if not isinstance(models, dict):
                models = parsed["models"] = {}
            scope = models.get(package)
            if not isinstance(scope, dict):
                scope = models[package] = {}
            scope.pop("enabled", None)
            scope["+enabled"] = False

        return self._edit_root_project(disable)

    def set_project_flag(self, name: str, value: Any) -> Callable[[], None]:
        """Set one of dbt's ``flags`` in the copy's root ``dbt_project.yml``, and
        return the undo. dbt validates the whole block, so a caller reads the
        parse afterwards rather than trusting the write."""

        def flag(parsed: dict[str, Any]) -> None:
            flags = parsed.get("flags")
            if not isinstance(flags, dict):
                flags = parsed["flags"] = {}
            flags[name] = value

        return self._edit_root_project(flag)

    def _edit_root_project(
        self, change: Callable[[dict[str, Any]], None]
    ) -> Callable[[], None]:
        path = self._require_shadow() / "dbt_project.yml"
        original = path.read_text(encoding="utf-8")
        parsed = yaml.safe_load(original) or {}
        change(parsed)
        path.write_text(yaml.safe_dump(parsed, sort_keys=False), encoding="utf-8")

        def undo() -> None:
            path.write_text(original, encoding="utf-8")

        return undo

    def strip_semantic_models(self, model: str) -> bool:
        """Drop semantic models referencing ``model`` from the copy.

        An ephemeral mutant has no relation name, so dbt's semantic validator
        (PydanticSemanticModel) fails project parsing when any semantic model
        references it. Mutation testing only runs data and unit tests, which
        never evaluate the semantic layer, so dropping referencing semantic
        models (and dependent metrics/saved queries) from the shadow copy allows
        dbt to compile and test the ephemeral mutant safely.

        Returns True if any semantic declarations were removed.
        """

        from ..dbt_project import REF_PATTERN

        shadow = self._require_shadow()
        yaml_files = [
            p
            for p in shadow.rglob("*")
            if p.is_file()
            and p.suffix in (".yml", ".yaml")
            and not any(part in {"target", "logs", ".git", ".dex"} for part in p.parts)
        ]

        matching_files: list[tuple[Path, dict[str, Any]]] = []
        model_referenced = False

        for path in yaml_files:
            try:
                parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
            except yaml.YAMLError:
                continue
            if not isinstance(parsed, dict):
                continue
            matching_files.append((path, parsed))
            for entry in parsed.get("semantic_models") or []:
                if not isinstance(entry, dict):
                    continue
                target = entry.get("model")
                if not isinstance(target, str):
                    continue
                m = REF_PATTERN.search(target)
                ref_name = m.group(1) if m else target.strip()
                if ref_name == model:
                    model_referenced = True

        if not model_referenced:
            return False

        stripped = False
        semantic_keys = ("semantic_models", "metrics", "saved_queries")
        for path, parsed in matching_files:
            present = [k for k in semantic_keys if k in parsed]
            if not present:
                continue
            for k in present:
                parsed.pop(k)
            stripped = True
            remaining = [k for k in parsed if k != "version"]
            if not remaining:
                path.unlink(missing_ok=True)
            else:
                path.write_text(
                    yaml.safe_dump(parsed, sort_keys=False), encoding="utf-8"
                )
        return stripped

    def manifest(self) -> dict[str, Any]:
        path = self._require_shadow() / "target" / "manifest.json"
        if not path.is_file():
            raise DbtRunError("dbt wrote no manifest for the copied project")
        return json.loads(path.read_text(encoding="utf-8"))

    def parse(self) -> dict[str, Any]:
        """Parse the copy and return the manifest dbt wrote. Opens no connection."""

        completed = self._invoke("parse")
        if completed.returncode != 0:
            messages = _collect_messages(completed)
            raise DbtRunError(messages[0] if messages else "dbt parse failed")
        return self.manifest()

    def compile(
        self, select: str, *, vars_: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        """Compile one selection in the copy and return the manifest dbt wrote.

        ``vars_`` overrides project variables for this compile alone, which is
        how a flag's branch is compiled without touching any file (#858).
        """

        extra = ("--vars", json.dumps(dict(vars_))) if vars_ else ()
        completed = self._invoke("compile", "--select", select, *extra)
        if completed.returncode != 0:
            messages = _collect_messages(completed)
            raise DbtRunError(messages[0] if messages else "dbt compile failed")
        return self.manifest()

    def compile_isolating(
        self,
        select: str,
        *,
        vars_: Mapping[str, Any] | None = None,
        max_isolated: int = 10,
    ) -> tuple[dict[str, Any], dict[str, str]]:
        """Compile a selection, setting aside each node whose own compile fails.

        dbt stops a compile at the first node that fails and then writes no
        compiled SQL for any node, so one broken model would leave a whole
        project unjudged. Each node dbt names as failing is excluded by its path
        and the compile is run again, at most ``max_isolated`` times, so a
        model that does not compile is that model's problem alone. Returns the
        manifest and ``{original_file_path: message}`` for the nodes set aside.
        A failure dbt pins on no node (a parse error, no profile) still raises.
        """

        extra = ["--vars", json.dumps(dict(vars_))] if vars_ else []
        isolated: dict[str, str] = {}
        while True:
            args = ["--select", select, *extra]
            for path in isolated:
                args += ["--exclude", f"path:{path}"]
            completed = self._invoke("compile", *args)
            if completed.returncode == 0:
                return self.manifest(), isolated
            failed = _failed_node(completed)
            if failed is None or failed[0] in isolated or len(isolated) >= max_isolated:
                messages = _collect_messages(completed)
                raise DbtRunError(messages[0] if messages else "dbt compile failed")
            isolated[failed[0]] = failed[1]

    def test(
        self, select: str, *, exclude: Sequence[str] = ()
    ) -> dict[str, Any] | None:
        """Run one selection's tests. ``None`` when dbt wrote no results at all.

        ``dbt test``, never ``dbt build``. Two reasons, and both are load-bearing.
        A build runs a model's unit tests before the model, so one failing unit
        test marks the model skipped and the skip cascades onto every data test
        attached to it: the run would then report four tests as skipped and the
        caller could not tell which of them would have caught the defect. And
        ``dbt test`` executes no model materialization at all, so even a config
        override that failed to apply could not write a relation.
        """

        args = ["--select", select]
        for name in exclude:
            args += ["--exclude", name]
        completed = self._invoke("test", *args)
        results = self._require_shadow() / "target" / "run_results.json"
        if not results.is_file():
            return None
        return _summarize(
            self._require_shadow(),
            self.target,
            completed,
            read_from=self._require_shadow() / "target",
        )

    def show(
        self, select: str
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]] | None]:
        """Run one node's SELECT and hand back its first row, for an aggregate.

        Only for a node whose every projection is an aggregate dex wrote itself,
        because what comes back is the row. ``dbt show`` executes the compiled
        SELECT and nothing else: no materialization, no DDL, no hook.

        The summary settles spend exactly as a test run's does, and it carries
        no dbt messages: a warehouse error can quote a value from the data it
        failed on, and nothing here is worth that risk. The rows are ``None``
        when dbt failed or printed no preview.
        """

        completed = self._invoke(
            "show", "--select", select, "--limit", "1", "--output", "json"
        )
        results = self._require_shadow() / "target" / "run_results.json"
        summary = None
        if results.is_file():
            summary = {
                **_summarize(
                    self._require_shadow(),
                    self.target,
                    completed,
                    read_from=self._require_shadow() / "target",
                ),
                "messages": [],
            }
        if completed.returncode != 0:
            return summary, None
        return summary, _show_preview(completed)

    def _invoke(self, verb: str, *args: str) -> subprocess.CompletedProcess:
        shadow = self._require_shadow()
        # Cleared first: dbt writes this as part of running, so a leftover from
        # the previous mutant would otherwise be read as this one's answer.
        (shadow / "target" / "run_results.json").unlink(missing_ok=True)
        argv = [
            _dbt_executable(),
            verb,
            "--target",
            self.target,
            "--project-dir",
            str(shadow),
            "--profiles-dir",
            str(profiles_dir(self.project).resolve()),
            "--target-path",
            str(shadow / "target"),
            "--log-path",
            str(shadow / "logs"),
            "--log-format",
            "json",
            # Pinned rather than inherited, for the reason the environment is
            # scrubbed: each of these changes what a run means.
            "--indirect-selection",
            "eager",
            "--no-defer",
            "--no-favor-state",
            "--no-fail-fast",
            *args,
        ]
        run = self._runner or _default_runner(
            self._timeout, self.project, env=self._env()
        )
        return run(argv)

    def _env(self) -> dict[str, str]:
        # Only the cap knobs are merged on top: merging a whole capped
        # environment would put back every `DBT_*` setting just scrubbed.
        env = _child_environ(isolated=True)
        env.update(_cap_overrides(self._connector, self._paradigm, self._ceiling))
        return env

    def _require_shadow(self) -> Path:
        if self.shadow is None:
            raise DbtRunError("the shadow project is only open inside a `with` block")
        return self.shadow


#: The project-root files that decide which packages a project declares and
#: where dbt installs them. A plan's edit to any of them is read in place of the
#: file on disk when the package check runs against the post-edit tree (#1166).
PACKAGE_DECIDING_FILES = ("packages.yml", "dependencies.yml", "dbt_project.yml")

#: Root-relative file name to post-edit text, ``None`` where the edit deletes it.
PackageOverlay = Mapping[str, str | None]


def _root_text(
    project: Path, name: str, overlay: PackageOverlay | None = None
) -> str | None:
    """A project-root file's text, as a plan would leave it where ``overlay``
    says, and as it stands on disk otherwise. ``None`` means it does not exist."""

    if overlay is not None and name in overlay:
        return overlay[name]
    candidate = project / name
    if not candidate.is_file():
        return None
    try:
        return candidate.read_text(encoding="utf-8")
    except OSError:
        return None


def package_overlay(edits: Iterable[Edit]) -> dict[str, str | None]:
    """The edits that change which packages are declared, keyed by file name.

    Only a project-root ``packages.yml``, ``dependencies.yml`` or
    ``dbt_project.yml`` counts: the first two declare the packages and the last
    can move ``packages-install-path``. A delete maps to ``None``.
    """

    overlay: dict[str, str | None] = {}
    for edit in edits:
        path = Path(edit.path)
        if path.parent != Path() or path.name not in PACKAGE_DECIDING_FILES:
            continue
        overlay[path.name] = (
            None if edit.op is EditOp.DELETE else (edit.new_content or "")
        )
    return overlay


def has_package_spec(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> bool:
    """True when the project declares dbt packages (packages.yml, or a
    dependencies.yml with a ``packages:`` key)."""

    project = Path(project_dir)
    if _root_text(project, "packages.yml", overlay) is not None:
        return True
    text = _root_text(project, "dependencies.yml", overlay)
    if text is not None:
        try:
            parsed = yaml.safe_load(text)
        except yaml.YAMLError:
            return False
        return isinstance(parsed, dict) and bool(parsed.get("packages"))
    return False


class DeclaredPackage(BaseModel):
    """One entry from ``packages.yml`` or ``dependencies.yml``.

    ``install_name`` is the directory dbt installs it into, which is what a
    presence check compares against, and it is ``None`` wherever the declaration
    does not determine it. A git URL names a repository and a dbt package names
    itself, and those disagree often enough that guessing would report an
    installed package as missing. ``None`` means dex cannot check this one, never
    that it is fine.
    """

    source: str
    name: str
    version: str | None = None
    install_name: str | None = None

    def describe(self) -> str:
        name = _without_userinfo(self.name)
        return f"{name}@{self.version}" if self.version else name


def _without_userinfo(value: str) -> str:
    """Drop credentials from a URL before it is named in an error.

    ``https://TOKEN@github.com/org/repo.git`` is a valid git package, and a
    caller who can run a plan can read its refusal. Keep the host and path so
    the message still names the package, but never the token; ``git@host:path``
    is a user name, not a secret, and has no ``://``.
    """

    if "://" not in value:
        return value
    scheme, rest = value.split("://", 1)
    authority, separator, tail = rest.partition("/")
    if "@" in authority:
        authority = authority.rsplit("@", 1)[-1]
    return f"{scheme}://{authority}{separator}{tail}"


def _package_entries(
    project: Path, overlay: PackageOverlay | None = None
) -> list[dict[str, Any]]:
    """The raw ``packages:`` list, from whichever file declares it."""

    for filename in ("packages.yml", "dependencies.yml"):
        text = _root_text(project, filename, overlay)
        if text is None:
            continue
        try:
            parsed = yaml.safe_load(text)
        except yaml.YAMLError:
            continue
        if isinstance(parsed, dict) and isinstance(parsed.get("packages"), list):
            return [e for e in parsed["packages"] if isinstance(e, dict)]
    return []


def declared_packages(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> list[DeclaredPackage]:
    """Every package the project declares, in the three forms dbt accepts.

    Read rather than resolved: this says what the project asks for, not what a
    registry would hand back. That is the right half for a refusal, whose whole
    job is to name what the sandbox was expected to already have.
    """

    project = Path(project_dir)
    packages: list[DeclaredPackage] = []
    for entry in _package_entries(project, overlay):
        if isinstance(entry.get("package"), str):
            name = entry["package"]
            packages.append(
                DeclaredPackage(
                    source="hub",
                    name=name,
                    version=_version_text(entry.get("version")),
                    install_name=name.rsplit("/", 1)[-1] or None,
                )
            )
        elif isinstance(entry.get("git"), str):
            packages.append(
                DeclaredPackage(
                    source="git",
                    name=entry["git"],
                    version=_version_text(entry.get("revision")),
                    # A repository name is not a dbt package name, and dbt
                    # installs under the latter. Left unknown rather than guessed.
                    install_name=None,
                )
            )
        elif isinstance(entry.get("local"), str):
            local = entry["local"]
            packages.append(
                DeclaredPackage(
                    source="local",
                    name=local,
                    install_name=_project_name(project / local)
                    or Path(local).name
                    or None,
                )
            )
        elif isinstance(entry.get("tarball"), str):
            packages.append(
                DeclaredPackage(
                    source="tarball", name=entry["tarball"], install_name=None
                )
            )
    return packages


def _project_name(folder: Path) -> str | None:
    """The name a dbt project gives itself, which is where dbt installs it."""

    try:
        parsed = yaml.safe_load((folder / "dbt_project.yml").read_text("utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        return None
    name = parsed.get("name") if isinstance(parsed, dict) else None
    return name if isinstance(name, str) else None


def _version_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    return str(value)


def package_install_dir(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> Path:
    """Where dbt installs declared packages, honoring ``packages-install-path``.

    dbt defaults to ``dbt_packages/`` beside the project; a project may move it.
    Checking the default unconditionally would refuse a project whose packages
    are installed where dbt was told to put them.
    """

    project = Path(project_dir)
    configured: str | None = None
    text = _root_text(project, "dbt_project.yml", overlay)
    if text is not None:
        try:
            parsed = yaml.safe_load(text)
        except yaml.YAMLError:
            parsed = None
        if isinstance(parsed, dict):
            value = parsed.get("packages-install-path")
            if isinstance(value, str) and value.strip():
                configured = value.strip()
    return project / (configured or "dbt_packages")


def installed_packages(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> set[str]:
    """What is actually in the package directory, by directory and by declared name.

    Both, because dbt installs a hub package into a directory named after the
    package's second segment while the package's own ``dbt_project.yml`` may say
    something else, and a check that reads only one of them reports a present
    package as absent. Honours ``packages-install-path`` via
    :func:`package_install_dir`.
    """

    installed: set[str] = set()
    root = package_install_dir(project_dir, overlay=overlay)
    if not root.is_dir():
        return installed
    for child in root.iterdir():
        if not child.is_dir():
            continue
        manifest = child / "dbt_project.yml"
        if not manifest.is_file():
            continue
        try:
            parsed = yaml.safe_load(manifest.read_text(encoding="utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError):
            continue
        if not isinstance(parsed, dict):
            continue
        # Documentation and empty resource directories do not make a recorded
        # package usable. Packages may consist only of seeds, tests or snapshots.
        resource_paths = (
            "model-paths",
            "macro-paths",
            "seed-paths",
            "test-paths",
            "snapshot-paths",
            "analysis-paths",
            "function-paths",
            "docs-paths",
            "data-paths",
            "source-paths",
        )
        defaults = (
            "models",
            "macros",
            "seeds",
            "tests",
            "snapshots",
            "analyses",
            "functions",
            "docs",
            "data",
            "models",
        )
        paths = (
            resolved
            for key, default in zip(resource_paths, defaults, strict=True)
            for path in (
                parsed.get(key) if isinstance(parsed.get(key), list) else [default]
            )
            if isinstance(path, str)
            if (resolved := _resource_path(path)) is not None
        )
        if not any(
            file.is_file() for path in paths for file in (child / path).rglob("*")
        ) and not any(
            (child / name).is_file() for name in ("packages.yml", "dependencies.yml")
        ):
            continue
        installed.add(child.name)
        if isinstance(parsed.get("name"), str):
            installed.add(parsed["name"])
    return installed


_RESOURCE_ENV_VAR = re.compile(
    r"\{\{\s*env_var\(\s*['\"]([^'\"]+)['\"]\s*"
    r"(?:,\s*['\"]([^'\"]*)['\"]\s*)?\)\s*\}\}"
)


def _resource_path(value: str) -> str | None:
    """Resolve a simple dbt env_var path without evaluating package code."""

    match = _RESOURCE_ENV_VAR.fullmatch(value.strip())
    if match:
        return os.environ.get(match.group(1), match.group(2))
    return None if _is_templated(value) else value


def missing_packages(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> list[DeclaredPackage]:
    """Declared packages this project does not have installed.

    An empty ``dbt_packages/`` means every declaration is missing, which is the
    common sandbox case and the one where naming them all is most useful.
    Otherwise only the ones dex can check are reported: a declaration whose
    install name is unknown is left out rather than named on a guess, and
    :func:`unverifiable_packages` is how a caller learns that happened.
    """

    project = Path(project_dir)
    declared = declared_packages(project, overlay=overlay)
    if not declared:
        return []
    installed = installed_packages(project, overlay=overlay)
    if not installed:
        return declared
    return [
        package
        for package in declared
        if package.install_name is not None and package.install_name not in installed
    ]


def unverifiable_packages(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> list[DeclaredPackage]:
    """Declared packages whose presence dex cannot check by name."""

    if not installed_packages(project_dir, overlay=overlay):
        return []
    return [
        p
        for p in declared_packages(project_dir, overlay=overlay)
        if p.install_name is None
    ]


class MissingPackagesError(PrerequisiteError):
    """A build refused because a declared package is not installed.

    A :class:`~..errors.PrerequisiteError` because that is the one refusal family
    a caller can resolve automatically: run the named command and retry. In a
    sandbox with no network the command is not runnable there, and the refusal
    still names what the image was supposed to bake in, which is the actionable
    half.
    """

    def __init__(
        self,
        packages: list[DeclaredPackage],
        unverifiable: list[DeclaredPackage] | None = None,
        *,
        lead: str = "this build may not install dependencies",
    ):
        self.packages = packages
        self.unverifiable = unverifiable or []
        detail = (
            "these declared dbt packages are not installed: "
            + ", ".join(p.describe() for p in packages)
            if packages
            else "the declared dbt package installation cannot be verified"
        )
        if self.unverifiable:
            detail += (
                "; dex could not check "
                + ", ".join(p.describe() for p in self.unverifiable)
                + " by name, so those may be missing too"
            )
        super().__init__(
            f"{lead}, and {detail}. "
            "Run `transform deps` "
            "where the network is available, or bake dbt_packages/ into the "
            "environment before the build. `transform deps` installs the "
            "packages the project already declares (at the versions "
            "package-lock.yml pins, where it matches packages.yml): it is not "
            "installing or upgrading a tool"
        )


def assert_packages_installed(
    project_dir: Path | str,
    *,
    unverifiable_is_fatal: bool = True,
    overlay: PackageOverlay | None = None,
    lead: str | None = None,
) -> None:
    """Check every declaration, even when some packages are already installed.

    REFUSE cannot establish an installation whose declared name is unknown;
    report that uncertainty instead of admitting it as an installed package.
    The interactive installation heuristic remains separate. A caller that
    only needs to know whether something declared is *missing* (a plan, which
    still runs schema checks when dbt cannot parse) passes
    ``unverifiable_is_fatal=False``: a git package's directory name is not
    determined by its URL, so refusing on it would refuse the whole project.
    ``overlay`` reads the package-deciding files as a plan would leave them
    (:func:`package_overlay`), so the check is of the post-edit tree.
    """

    missing = missing_packages(project_dir, overlay=overlay)
    unverifiable = unverifiable_packages(project_dir, overlay=overlay)
    shortfall = has_package_shortfall(project_dir, overlay=overlay)
    if (
        missing
        or (unverifiable_is_fatal and unverifiable)
        or needs_deps(project_dir, overlay=overlay)
        or shortfall
    ):
        # A count shortfall is a definite absence somewhere, so the packages dex
        # could not check are worth naming even when the caller tolerates an
        # unverifiable installation on its own.
        extra = {"lead": lead} if lead else {}
        raise MissingPackagesError(
            missing,
            unverifiable if (unverifiable_is_fatal or shortfall) else [],
            **extra,
        )


class PlanDeclaresMissingPackagesError(MissingPackagesError):
    """A plan refused because its own edit declares a package not installed (#1166).

    dbt cannot parse or compile the plan's other edits against a declaration
    whose package is absent, and a plan installs nothing, since installing can
    reach the network. The way through is two plans: the ``packages.yml``
    change on its own (which needs no parse), applied, then ``transform deps``,
    then the rest.
    """

    def __init__(
        self,
        declared_by_plan: list[DeclaredPackage],
        already_declared: list[DeclaredPackage] | None = None,
        unverifiable: list[DeclaredPackage] | None = None,
    ):
        self.declared_by_plan = declared_by_plan
        already = already_declared or []
        unchecked = unverifiable or []
        # Not super().__init__: the message is this refusal's own, and the
        # attributes a caller reads are the parent's.
        self.packages = [*declared_by_plan, *already]
        self.unverifiable = unchecked
        message = (
            "this plan declares dbt packages that are not installed: "
            + ", ".join(p.describe() for p in declared_by_plan)
            + ". dbt cannot parse the plan's other edits without them, and a "
            "plan installs nothing. Plan the packages.yml change on its own and "
            "apply it, run `transform deps` where the network is available, then "
            "plan the rest"
        )
        if already:
            message += (
                "; the project already declares these, also not installed: "
                + ", ".join(p.describe() for p in already)
            )
        if unchecked:
            message += (
                "; dex could not check "
                + ", ".join(p.describe() for p in unchecked)
                + " by name, so those may be missing too"
            )
        PrerequisiteError.__init__(self, message)


def _package_key(package: DeclaredPackage) -> tuple[str, str]:
    """What makes two declarations the same package across the two trees."""

    return package.source, package.name


def assert_plan_packages_installed(
    project_dir: Path | str, edits: Iterable[Edit]
) -> None:
    """The plan-time package check, read against the post-edit tree (#1166).

    #1060's check read the declarations on disk, so a plan whose own
    ``packages_yml`` edit added a package passed it and then failed in dbt's
    words. Here the plan's edits to the package-deciding files are read in place
    of the disk copies: a package the plan declares is checked, and one the plan
    stops declaring no longer refuses it. A package the plan adds and dex cannot
    check by name (git, tarball) is named whenever the installed count proves
    something declared is absent.
    """

    overlay = package_overlay(edits)
    lead = "a plan installs nothing"
    try:
        assert_packages_installed(
            project_dir, unverifiable_is_fatal=False, overlay=overlay, lead=lead
        )
    except MissingPackagesError as exc:
        if not overlay:
            raise
        before = {_package_key(p) for p in declared_packages(project_dir)}
        added = [
            p
            for p in declared_packages(project_dir, overlay=overlay)
            if _package_key(p) not in before
        ]
        added_keys = {_package_key(p) for p in added}
        named = {_package_key(p) for p in exc.packages}
        ours = [p for p in added if _package_key(p) in named]
        # An added package dex cannot check by name, refused only when the count
        # (or an empty install directory) proves an absence it may account for.
        ours_unchecked = [
            p for p in added if p.install_name is None and _package_key(p) not in named
        ]
        theirs = [p for p in exc.packages if _package_key(p) not in added_keys]
        unchecked = [p for p in exc.unverifiable if _package_key(p) not in added_keys]
        if ours:
            # The plan's unverifiable additions ride along as "may be missing".
            raise PlanDeclaresMissingPackagesError(
                ours, theirs, [*unchecked, *ours_unchecked]
            ) from None
        if ours_unchecked and not theirs:
            # Nothing already declared explains the absence the count proves.
            raise PlanDeclaresMissingPackagesError(
                ours_unchecked, [], unchecked
            ) from None
        raise


def has_package_shortfall(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> bool:
    """True when fewer packages are installed than the project declares.

    A git declaration's install directory name is unknown, so it can never be
    named as missing and a partly installed project would otherwise look
    complete. The count needs no name: every declaration installs into one
    directory of its own, so an installation that is missing one of them cannot
    reach the number of declarations.
    """

    project = Path(project_dir)
    declared = declared_packages(project, overlay=overlay)
    if not declared:
        return False
    root = package_install_dir(project, overlay=overlay)
    if not root.is_dir():
        return False
    installed_names = installed_packages(project, overlay=overlay)
    installed = sum(
        child.is_dir() and child.name in installed_names for child in root.iterdir()
    )
    return installed < len(declared)


def needs_deps(
    project_dir: Path | str, *, overlay: PackageOverlay | None = None
) -> bool:
    """True when declared packages are missing or their install is incomplete.

    Lockfile staleness is not tracked; `transform deps` is the explicit refresh.
    Honours ``packages-install-path`` via
    :func:`package_install_dir`."""

    project = Path(project_dir)
    if not has_package_spec(project, overlay=overlay):
        return False
    install_dir = package_install_dir(project, overlay=overlay)
    if not install_dir.is_dir() or not any(install_dir.iterdir()):
        return True
    return bool(missing_packages(project, overlay=overlay)) or has_package_shortfall(
        project, overlay=overlay
    )


def deps(
    project_dir: Path | str,
    *,
    runner: Runner | None = None,
    timeout: float = _DEPS_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Run ``dbt deps``. Returns a sanitized summary dict.

    Not confirmation-gated: deps never connects to a warehouse and writes only
    ``dbt_packages/`` plus the lockfile under the project dir. Inside ``build()``
    it runs after the target check and the cost gate anyway.
    """

    # Absolute so --project-dir does not double against the pinned cwd.
    project = Path(project_dir).resolve()
    argv = [
        _dbt_executable(),
        "deps",
        "--project-dir",
        str(project),
        "--log-format",
        "json",
    ]
    run = runner or _default_runner(timeout, project)
    completed = run(argv)
    messages: list[str] = []
    if completed.returncode != 0:
        messages = _collect_messages(completed, log_hint=project / "logs" / "dbt.log")
    install_dir = package_install_dir(project)
    return {
        "success": completed.returncode == 0,
        "returncode": completed.returncode,
        "packages_dir_exists": install_dir.is_dir() and any(install_dir.iterdir()),
        "messages": messages,
    }


#: How many paths one list of ``installed_edits`` names before counting the rest.
_COLD_EDIT_NAMES = 20
_LOCK_FILE = "package-lock.yml"
_SPEC_FILES = ("packages.yml", "dependencies.yml")
#: Never part of what a package ships, wherever they sit.
_TREE_SKIPPED = frozenset({".git", "__pycache__"})
#: dbt's own output, at a package's root only: `models/logs/` holds models.
_PACKAGE_OUTPUT = frozenset({"target", "logs"})


class ColdReinstallError(DbtRunError):
    """The explicit reinstall failed, so nothing was built from the old tree."""

    def __init__(self, message: str, report: dict[str, Any]):
        super().__init__(message)
        self.report = report


@dataclass
class ColdCheckout:
    """A copy of the project holding only what ``dbt deps`` installed."""

    path: Path
    report: dict[str, Any]


def _file_digest(path: Path) -> str | None:
    if not path.is_file():
        return None
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def packages_dir(project_dir: Path | str) -> Path:
    """Where dbt installs this project's packages: ``packages-install-path``, or
    ``dbt_packages``. A templated value falls back to the default."""

    project = Path(project_dir)
    configured = _configured_install_path(project)
    if not isinstance(configured, str) or not configured or _is_templated(configured):
        configured = "dbt_packages"
    return project / configured


_RUN_HOOK_KEYS = ("on-run-start", "on-run-end")


def _hooked_project(path: Path) -> dict[str, Any] | None:
    """A ``dbt_project.yml`` that declares a run hook, parsed, or ``None``."""

    try:
        if not path.is_file():
            return None
        parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError):
        return None
    if not isinstance(parsed, dict) or not any(k in parsed for k in _RUN_HOOK_KEYS):
        return None
    return parsed


def _project_label(parsed: dict[str, Any], path: Path) -> str:
    name = parsed.get("name")
    return str(name) if name else path.parent.name


def _configured_install_path(project: Path) -> Any:
    """``packages-install-path`` as written, before dbt renders it."""

    with contextlib.suppress(OSError, yaml.YAMLError, AttributeError):
        parsed = yaml.safe_load((project / "dbt_project.yml").read_text("utf-8"))
        return parsed.get("packages-install-path")
    return None


def _is_templated(value: Any) -> bool:
    return isinstance(value, str) and ("{{" in value or "{%" in value)


def _link_directory(place: Path, real: Path) -> None:
    """Make ``place`` resolve to the directory ``real``.

    A symbolic link where the platform makes one. Windows refuses one to a
    process without the symlink privilege unless Developer Mode is on (WinError
    1314), so there it falls back to a directory junction, which needs no
    privilege and resolves the same path. Removing the copy removes the junction
    and leaves the package it points to: ``shutil.rmtree`` does not descend into
    a junction (Python 3.8 and later).
    """

    try:
        place.symlink_to(real, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi  # Windows only, and only reached there

        _winapi.CreateJunction(str(real), str(place))


def _keep_local_packages_reachable(shadow: Path, project: Path) -> bool:
    """Make each relative ``local:`` package resolve from the copy. True if the
    lockfile had to go.

    dbt reads a ``local:`` path against the project directory, and the copy is
    somewhere else. A link beside the copy keeps the path, the spec and the
    lockfile's hash of that spec exactly as written, so every other package still
    installs at its pin. A path climbing out of the temporary directory cannot be
    linked, so it is rewritten to absolute, which changes the spec's hash: the
    lockfile is dropped and the caller says so.
    """

    rewrote = False
    # Unresolved like `place` below: /var and /private/var are one directory on macOS.
    boundary = shadow.parent
    for name in _SPEC_FILES:
        path = shadow / name
        if not path.is_file():
            continue
        parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
        entries = parsed.get("packages") if isinstance(parsed, dict) else None
        changed = False
        for entry in entries or []:
            local = entry.get("local") if isinstance(entry, dict) else None
            if not isinstance(local, str) or Path(local).is_absolute():
                continue
            real = (project / local).resolve()
            place = Path(os.path.normpath(shadow / local))
            if place.exists():
                continue
            if place.is_relative_to(boundary):
                place.parent.mkdir(parents=True, exist_ok=True)
                _link_directory(place, real)
            else:
                entry["local"] = str(real)
                changed = True
        if changed:
            path.write_text(yaml.safe_dump(parsed, sort_keys=False), encoding="utf-8")
            rewrote = True
    if rewrote:
        (shadow / _LOCK_FILE).unlink(missing_ok=True)
    return rewrote


def _file_digests(root: Path) -> dict[str, str]:
    """Each file a package holds, by relative path, without following a link."""

    digests: dict[str, str] = {}
    for directory, names, files in os.walk(root):
        at_root = Path(directory) == root
        names[:] = [
            n
            for n in names
            if n not in _TREE_SKIPPED and not (at_root and n in _PACKAGE_OUTPUT)
        ]
        for name in files:
            path = Path(directory) / name
            if path.is_file():
                digests[path.relative_to(root).as_posix()] = hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
    return digests


def _package_tree(root: Path, linked: Iterable[str]) -> dict[str, str]:
    """Every file under an install directory, keyed ``<package>/<path>``."""

    found: dict[str, str] = {}
    if not root.is_dir():
        return found
    skipped = set(linked)
    for child in sorted(root.iterdir()):
        if child.is_dir() and not child.is_symlink() and child.name not in skipped:
            for rel, digest in _file_digests(child).items():
                found[f"{child.name}/{rel}"] = digest
    return found


def _capped(paths: list[str]) -> dict[str, Any]:
    return {
        "count": len(paths),
        "paths": paths[:_COLD_EDIT_NAMES],
        "elided": max(0, len(paths) - _COLD_EDIT_NAMES),
    }


def _linked_packages(*roots: Path) -> list[str]:
    return sorted(
        {
            child.name
            for root in roots
            if root.is_dir()
            for child in root.iterdir()
            if child.is_symlink()
        }
    )


def _compare_installed(project: Path, shadow: Path) -> dict[str, Any]:
    """What the install directory holds that a reinstall does not reproduce."""

    installed = packages_dir(project)
    fresh = packages_dir(shadow)
    # dbt links a `local:` package where the platform makes a link and copies it
    # where it does not (Windows without the symlink privilege), and a copy looks
    # like any installed package: the lockfile says which ones are local.
    local = {
        str(entry["name"])
        for entry in _locked_packages(shadow)
        if entry["source"] == "local" and entry["name"]
    }
    linked = sorted(set(_linked_packages(installed, fresh)) | local)
    if not installed.is_dir():
        return {
            "compared": False,
            "reason": "no packages were installed here, so there is nothing to lose",
            **{key: _capped([]) for key in ("changed", "added", "removed")},
            "not_compared": linked,
        }
    before = _package_tree(installed, linked)
    after = _package_tree(fresh, linked)
    changed: list[str] = []
    added: list[str] = []
    removed: list[str] = []
    for rel in sorted(set(before) | set(after)):
        if rel not in after:
            added.append(rel)
        elif rel not in before:
            removed.append(rel)
        elif before[rel] != after[rel]:
            changed.append(rel)
    return {
        "compared": True,
        "changed": _capped(changed),
        "added": _capped(added),
        "removed": _capped(removed),
        "not_compared": linked,
    }


def _locked_packages(shadow: Path) -> list[dict[str, Any]]:
    """Name, source kind and pin of each locked package, never its URL, which may
    carry a credential."""

    path = shadow / _LOCK_FILE
    if not path.is_file():
        return []
    parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
    entries = parsed.get("packages") if isinstance(parsed, dict) else None
    out = []
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        source = next(
            (
                k
                for k in ("package", "git", "local", "tarball", "private")
                if k in entry
            ),
            "unknown",
        )
        pin = entry.get("revision") or entry.get("version")
        name = entry.get("name") or (entry["package"] if source == "package" else None)
        out.append({"name": name, "source": source, "pin": _version_text(pin)})
    return out


@contextlib.contextmanager
def cold_checkout(
    project_dir: Path | str, *, runner: Runner | None = None
) -> Iterator[ColdCheckout]:
    """The project copied without ``dbt_packages/``, then installed afresh (#860).

    The explicit proof that a repair survives a reinstall: the real project's
    packages are never touched, and whatever the build reads from a package here
    came from ``dbt deps``. Honours the project's lockfile. May reach the network,
    which is why only ``--cold-deps`` ever calls this. A failed install raises
    rather than falling back to the installed tree.
    """

    project = Path(project_dir).resolve()
    with shadow_project(project, skip_packages=True) as shadow:
        # dbt renders a templated path (`env_var()`) to somewhere only it can name,
        # so nothing here can show that `dbt deps` would write inside the copy.
        if _is_templated(_configured_install_path(shadow)):
            reason = (
                "packages-install-path is templated, so dex cannot show that a "
                "reinstall stays isolated from the installed packages"
            )
            raise ColdReinstallError(
                reason, {"ran": True, "reinstalled": False, "reason": reason}
            )
        # An absolute or far-climbing packages-install-path names the same directory
        # from the copy as from the project, so `dbt deps` would write over it.
        if not Path(os.path.normpath(packages_dir(shadow))).is_relative_to(
            shadow.parent
        ):
            reason = (
                "packages-install-path points outside the project, so a reinstall "
                "cannot be isolated from the installed packages"
            )
            raise ColdReinstallError(
                reason, {"ran": True, "reinstalled": False, "reason": reason}
            )
        had_lock = (project / _LOCK_FILE).is_file()
        rewrote = _keep_local_packages_reachable(shadow, project)
        lock_before = _file_digest(shadow / _LOCK_FILE)
        summary = deps(shadow, runner=runner)
        report: dict[str, Any] = {
            "ran": True,
            "reinstalled": bool(summary["success"]),
            "reinstalled_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "dbt_runtime": dbt_runtime_key(),
        }
        if not summary["success"]:
            messages = summary.get("messages") or []
            report["reason"] = (
                "dbt deps failed in the isolated copy, so nothing was built; the "
                "installed packages were not used in its place"
            )
            raise ColdReinstallError(
                "dbt deps failed in the isolated copy"
                + (f": {messages[0]}" if messages else ""),
                report,
            )
        lock_after = _file_digest(shadow / _LOCK_FILE)
        fresh_digests = _package_tree(packages_dir(shadow), ())
        tree_digest = hashlib.sha256(
            json.dumps(fresh_digests, sort_keys=True).encode("utf-8")
        ).hexdigest()
        report.update(
            packages=_locked_packages(shadow),
            lock_digest=lock_after,
            installed_tree_digest=tree_digest,
            installed_edits=_compare_installed(project, shadow),
        )
        notes = []
        if rewrote and had_lock:
            notes.append(
                "a relative local: package climbs out of the copy's directory, so its "
                "path was rewritten and package-lock.yml dropped in the copy; this "
                "reinstall resolved every package's version afresh"
            )
        elif lock_before is None or lock_before != lock_after:
            notes.append(
                "the project has no lockfile matching its package spec, so this "
                "reinstall resolved its versions afresh; commit package-lock.yml "
                "for a reinstall that reproduces this one"
            )
        linked = report["installed_edits"]["not_compared"]
        if linked:
            notes.append(
                f"{', '.join(linked)}: dbt links a local package rather than "
                "copying it, so an edit through the install directory writes to its "
                "source and a reinstall keeps it; this run cannot detect such an edit"
            )
        if notes:
            report["notes"] = notes
        yield ColdCheckout(shadow, report)


_COMPILE_TIMEOUT_SECONDS = 300.0

# Node kinds worth pricing: models materialize a table/view (ephemeral ones are
# inlined into their dependents, so they have no scan of their own), snapshots
# write a table, and data tests run a scanning SELECT. Seeds load a local CSV and
# scan nothing; everything else (operations, analyses, sources) issues no billed
# build statement.
_PRICED_RESOURCE_TYPES = {"model", "snapshot", "test"}


#: The ``cost.unpriced`` codes a build's own pricing names (#1099), beside the
#: Elementary package's (#1309). ``build_nodes``: compiled nodes the connector
#: could not price, usually because a cold dev target does not hold their
#: inputs yet, or every node where the connector exposes no estimator.
#: ``verification``: ``--verify`` statements that could not be priced upfront,
#: which the build prices again after it runs and offers if they do not fit.
UNPRICED_BUILD_NODES = "build_nodes"
UNPRICED_VERIFICATION = "verification"


class BuildEstimate(NamedTuple):
    """What :func:`compile_estimate` priced, and what it could not.

    ``total``, ``per_node`` and ``notes`` are what they always were.
    ``complete`` is false where any node the build runs is missing from
    ``total``, and ``excluded`` names each node the connector could not price,
    so a caller learns the estimate is a floor without reading the note that
    says so (#1099).
    """

    total: float
    per_node: dict[str, float]
    notes: list[str]
    complete: bool = True
    excluded: tuple[str, ...] = ()


def compile_estimate(
    project_dir: Path | str,
    adapter: Any,
    *,
    target: str,
    select: str | None = None,
    runner: Runner | None = None,
    env: dict[str, str] | None = None,
    timeout: float = _COMPILE_TIMEOUT_SECONDS,
    guarded_subset: bool = False,
    approved_functions: frozenset[str] | None = None,
    quote_overhead: Callable[[], float] | None = None,
    overhead: float = 0.0,
    artifact_directory: Path | str | None = None,
    full_refresh: bool = False,
) -> BuildEstimate:
    """Price a ``dbt build`` upfront, for free, by dry-running its compiled SQL.

    ``dbt compile`` renders every node's fully-compiled SQL against the dev
    target without executing it, so the build graph can be priced the same way
    ``explore`` prices an ad-hoc query: each node's compiled SQL goes through the
    connector's own free, execution-free estimator (``query_estimate`` -- a real
    dry-run on BigQuery, an ``EXPLAIN`` planner cost on Postgres, a size-based
    heuristic on the compute-time connectors). The per-node estimates are summed
    into a whole-build total in the connector's paradigm unit.

    Returns a :class:`BuildEstimate`. ``per_node`` maps each priced node's
    short name to its estimate (the breakdown the confirm handshake surfaces);
    ``notes`` explains anything left out, so nothing is silently dropped, and
    ``complete`` and ``excluded`` say the same in structured form.

    Degrades rather than fabricates: a node whose compiled SQL cannot be priced
    (a downstream model referencing a dev relation an earlier layer has not built
    yet, an unparseable statement) is skipped and summarized in ``notes``, so on
    a cold dev target the total is an honest partial floor rather than a failure.
    ``query_estimate`` is a duck-typed convention, not part of the ``Adapter``
    protocol, so an adapter that does not expose it yields a zero total with a
    note, and ``complete`` false.

    ``overhead`` is what the warehouse bills the build as a whole rather than
    any node (Snowflake's resume minimum and idle tail), quoted by the caller
    before anything is priced. It is a line of its own under
    :data:`UPTIME_LINE`, so the breakdown says where it went and a build with
    nothing to scan still quotes it.

    ``artifact_directory`` is where the compile writes and where its artifacts
    are read back, the directory the build itself will write (issue #1014); by
    default the one :func:`~.artifact_runtime.resolve_build_artifact_dir`
    resolves for the isolated policy. ``full_refresh`` compiles with
    ``--full-refresh``, so ``is_incremental()`` renders false and each
    incremental node is priced as the full rebuild the build will run rather
    than as a batch (issue #1015).

    Raises :class:`DbtRunError` when ``dbt compile`` itself fails: that same
    failure would sink the build, and the caller degrades to no-estimate so dbt's
    own error is what the user sees, not a masked one from here.
    """

    project = Path(project_dir).resolve()
    artifacts = (
        Path(artifact_directory)
        if artifact_directory is not None
        else resolve_build_artifact_dir(project)
    )
    estimator = getattr(adapter, "query_estimate", None)
    if estimator is None and not (approved_functions or guarded_subset):
        return _unestimated()

    _compile_checked(
        project,
        target=target,
        select=select,
        runner=runner or _default_runner(timeout, project, env),
        artifacts=artifacts,
        full_refresh=full_refresh,
        dialect=adapter.dialect if guarded_subset or approved_functions else "",
        guarded_subset=guarded_subset,
        approved_functions=approved_functions,
    )
    if quote_overhead is not None:
        overhead = quote_overhead()
    if estimator is None:
        return _unestimated()

    compiled = _compiled_nodes(artifacts)
    if compiled is None:
        lines = {UPTIME_LINE: overhead} if overhead > 0 else {}
        return BuildEstimate(
            max(overhead, 0.0),
            lines,
            [
                "dbt compile left no run_results.json or manifest.json to price "
                "the build from; build cost not priced upfront"
            ],
            complete=False,
        )
    total = 0.0
    per_node: dict[str, float] = {}
    skipped: list[str] = []
    for name, code in compiled:
        try:
            per_node[name] = estimator(code)
            total += per_node[name]
        except Exception:  # a node dbt could compile but the connector cannot price
            skipped.append(name)
    notes: list[str] = []
    if skipped:
        shown = ", ".join(skipped[:_MESSAGE_CAP])
        more = (
            f", and {len(skipped) - _MESSAGE_CAP} more"
            if len(skipped) > _MESSAGE_CAP
            else ""
        )
        notes.append(
            f"{len(skipped)} node(s) could not be priced and are excluded from the "
            "estimate (their inputs may not exist in the dev target until an earlier "
            f"layer is built): {shown}{more}; the total is a partial floor"
        )
    if not per_node and not skipped and overhead <= 0:
        notes.append("no scanning build nodes to price; the estimate is zero")
    if full_refresh:
        rebuilt = full_refresh_nodes(artifacts)
        if rebuilt["models"] or rebuilt["seeds"]:
            notes.append(
                "priced as a full refresh: "
                f"{_count(len(rebuilt['models']), 'incremental model')} and "
                f"{_count(len(rebuilt['seeds']), 'seed')} are priced as the full "
                "rebuild they will run, not as an incremental batch"
            )
        if not select:
            notes.append(full_refresh_unselected_warning(rebuilt))
    if overhead > 0:
        per_node[UPTIME_LINE] = overhead
        total += overhead
    return BuildEstimate(
        total, per_node, notes, complete=not skipped, excluded=tuple(skipped)
    )


def _unestimated() -> BuildEstimate:
    """A connector with no estimator: nothing is priced, so nothing is complete."""

    return BuildEstimate(
        0.0,
        {},
        ["connector exposes no estimator; build cost not priced upfront"],
        complete=False,
    )


def unpriced_elementary_work(
    project_dir: Path | str, artifact_directory: Path | str | None = None
) -> Any:
    """What the Elementary package runs in this build that the estimate misses.

    Read from the pricing compile's own artifacts: its manifest, parsed for the
    build's target, and its ``run_results.json``, the build's selection
    (#1309). Returns an :class:`~.elementary.UnpricedWork`, empty where the
    package is not installed, is disabled for the target, or the artifacts
    cannot be read, since a reading that fails here must not cost the build
    its estimate.
    """

    from . import elementary

    project = Path(project_dir)
    directory = (
        Path(artifact_directory)
        if artifact_directory is not None
        else resolve_build_artifact_dir(project)
    )
    paths = artifact_paths(directory)
    try:
        manifest = json.loads(paths.manifest.read_text(encoding="utf-8"))
        selected = {
            str(r["unique_id"])
            for r in json.loads(paths.run_results.read_text(encoding="utf-8")).get(
                "results", []
            )
            if r.get("unique_id")
        }
    except (OSError, ValueError, AttributeError):
        return elementary.UnpricedWork()
    runtime = elementary.read(project, manifest)
    project_yml: str | None = None
    with contextlib.suppress(OSError, UnicodeError):
        project_yml = (project / "dbt_project.yml").read_text(encoding="utf-8")
    return elementary.unpriced_work(runtime, manifest, project_yml, selected=selected)


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}{'' if n == 1 else 's'}"


def full_refresh_nodes(artifact_directory: Path | str) -> dict[str, list[str]]:
    """What a ``--full-refresh`` run over this selection rebuilds from scratch.

    Read from the artifacts of the run (a build's, or the compile that priced
    it, which selects the same nodes): ``models`` are the selected incremental
    models and ``seeds`` the selected seeds. ``not_refreshed`` names the ones
    whose own ``full_refresh: false`` config makes dbt ignore the flag, so a
    caller does not read the rows they keep as rebuilt. A table or a view is
    rebuilt by every build and is not listed; a snapshot ignores the flag.
    """

    paths = artifact_paths(artifact_directory)
    found: dict[str, list[str]] = {"models": [], "seeds": [], "not_refreshed": []}
    try:
        results = json.loads(paths.run_results.read_text(encoding="utf-8"))["results"]
        nodes = json.loads(paths.manifest.read_text(encoding="utf-8"))["nodes"]
    except (OSError, ValueError, KeyError, TypeError):
        return found
    for result in results if isinstance(results, list) else []:
        unique_id = str((result or {}).get("unique_id", ""))
        node = nodes.get(unique_id) if isinstance(nodes, dict) else None
        if not isinstance(node, dict):
            continue
        config = node.get("config") or {}
        kind = node.get("resource_type")
        if kind == "seed":
            bucket = "seeds"
        elif kind == "model" and config.get("materialized") == "incremental":
            bucket = "models"
        else:
            continue
        label = manifest_node_label(unique_id, node)
        if config.get("full_refresh") is False:
            found["not_refreshed"].append(label)
        else:
            found[bucket].append(label)
    return {key: sorted(set(names)) for key, names in found.items()}


def full_refresh_unselected_warning(rebuilt: dict[str, list[str]]) -> str:
    """The warning a ``--full-refresh`` with no ``--select`` carries."""

    models = _count(len(rebuilt["models"]), "incremental model")
    seeds = _count(len(rebuilt["seeds"]), "seed")
    return (
        "--full-refresh with no --select rebuilds every incremental model and "
        "seed dbt's default selection reaches (the whole project, unless a "
        f"default selector narrows it): {models} and {seeds}. Name the models "
        "whose logic changed with --select to rebuild only those"
    )


def compiled_model_ids(
    project: Path, artifact_directory: Path | str | None = None
) -> set[str]:
    """The models dbt's last compile selected, by unique id.

    The same ``run_results.json`` the estimate is built from, which is what
    makes this the build's own selection rather than the whole project: a
    ``--select`` narrows the compile, so it narrows this too.
    """

    directory = (
        Path(artifact_directory)
        if artifact_directory is not None
        else readable_artifact_dir(project)
    )
    run_results = artifact_paths(directory).run_results
    if not run_results.is_file():
        return set()
    try:
        results = json.loads(run_results.read_text(encoding="utf-8")).get("results", [])
    except (OSError, json.JSONDecodeError):
        return set()
    return {
        str(r["unique_id"])
        for r in results
        if str(r.get("unique_id", "")).startswith("model.")
    }


@contextlib.contextmanager
def _own_parse_cache(artifacts: Path) -> Iterator[None]:
    """dbt parses a project afresh when its vars change, so a compile that passes
    vars keeps a parse cache of its own and leaves the build's as it was."""

    cache = artifacts / "partial_parse.msgpack"
    own, build = (cache.with_suffix(f".{who}") for who in ("pricing", "build"))

    def move(source: Path, target: Path) -> None:
        with contextlib.suppress(OSError):
            source.replace(target)

    move(cache, build)
    move(own, cache)
    try:
        yield
    finally:
        move(cache, own)
        move(build, cache)


def _compile_project(
    project: Path,
    *,
    target: str,
    select: str | None,
    runner: Runner,
    artifacts: Path,
    full_refresh: bool = False,
) -> None:
    """Compile the selection afresh into ``artifacts``; never reuse a prior
    invocation's results.

    dbt runs the project's run hooks on a compile too, and this one runs in the
    real project, so an installed Elementary package is told to record nothing
    (#1651).
    """

    from .elementary import quiet_vars

    clear_run_results(artifacts)
    argv = [
        _dbt_executable(),
        "compile",
        "--target",
        target,
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(profiles_dir(project).resolve()),
        "--log-format",
        "json",
        "--target-path",
        str(artifacts),
    ]
    if select:
        argv += ["--select", select]
    if full_refresh:
        argv.append("--full-refresh")
    if quiet := quiet_vars(project):
        argv += ["--vars", json.dumps(quiet)]
    with _own_parse_cache(artifacts) if quiet else contextlib.nullcontext():
        completed = runner(argv)
    if completed.returncode != 0:
        messages = _collect_messages(completed, log_hint=project / "logs" / "dbt.log")
        raise DbtRunError(messages[0] if messages else "dbt compile failed")


@contextlib.contextmanager
def compile_directory(artifacts: Path, strict: bool) -> Iterator[Path]:
    """Bind the entire guarded compile and its readers to a private target."""
    if strict:
        with tempfile.TemporaryDirectory(prefix="dex-guard-") as directory:
            yield Path(directory)
    else:
        yield artifacts


def _compile_checked(
    project: Path,
    *,
    artifacts: Path,
    dialect: str,
    guarded_subset: bool,
    approved_functions: frozenset[str] | None,
    **kwargs: Any,
) -> None:
    from ..guards.sql_guard import GuardedBuildError
    from .elementary import quiet_vars

    try:
        _compile_project(project, artifacts=artifacts, **kwargs)
        # Without a guard nothing approves the SQL, so there is nothing to refuse.
        checked = guarded_subset or approved_functions
        if checked and (quiet := quiet_vars(project)):
            _refuse_quieted_sql(project, artifacts, quiet)
    except (DbtRunError, OSError) as exc:
        if not guarded_subset:
            raise
        raise GuardedBuildError("compilation_failed", node=None) from exc
    if guarded_subset:
        _check_subset(artifacts, dialect, approved_functions or frozenset())
    elif approved_functions:
        _assert_compiled_functions(
            artifacts, dialect=dialect, approved_functions=approved_functions
        )


def _templated_strings(value: Any) -> Iterator[str]:
    """Every string in parsed YAML that dbt renders, at any depth."""

    if isinstance(value, dict):
        for item in value.values():
            yield from _templated_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _templated_strings(item)
    elif _is_templated(value):
        yield value


def _properties_reader(project: Path, root_name: Any) -> Callable[[Any], str]:
    """A function that gives the templated text of a manifest entry's YAML file.

    Before dbt 1.12 ``unrendered_config`` holds what a properties file rendered
    to, so the expression is only in the file. A file that cannot be read raises
    ``OSError``: what it says decides which SQL the build runs.
    """

    from ..manifest_paths import patch_file, posix
    from .package_overrides import _installed

    roots = {name: directory for name, directory, _ in _installed(project)}
    read: dict[Path, str] = {}

    def text(entry: Mapping[str, Any]) -> str:
        patch = entry.get("patch_path")
        # A source or a test has no patch: the file that declares it is its own.
        file = patch_file(patch) or posix(entry.get("original_file_path") or "")
        if not file.endswith((".yml", ".yaml")):
            return ""
        package = entry.get("package_name")
        if isinstance(patch, str) and "://" in patch:
            package = patch.split("://", 1)[0]
        if package in (None, root_name):
            root = project
        elif package in roots:
            root = roots[package]
        elif _is_templated(_configured_install_path(project)):
            # Only dbt knows the directory (see ``quiet_vars``), so this leaves the
            # package's SQL and its config in the manifest to check.
            return ""
        else:
            raise OSError(f"the directory of the package {package} is not known")
        path = root / file
        if path not in read:
            try:
                parsed = yaml.safe_load(path.read_text("utf-8"))
            except yaml.YAMLError as exc:
                raise ValueError(f"{file} is not readable YAML") from exc
            read[path] = " ".join(_templated_strings(parsed))
        return read[path]

    return text


def _refuse_quieted_sql(project: Path, artifacts: Path, quiet: Collection[str]) -> None:
    """Refuse a project whose own SQL reads a var the checked compile sets.

    The build does not set it, so the SQL that was checked need not be the SQL
    that runs, and a model that is disabled for the check may be enabled for it.
    A hook is left out: neither check reads what one renders to.
    """

    from .elementary import PACKAGE

    try:
        manifest = json.loads(artifact_paths(artifacts).manifest.read_text("utf-8"))
        entries = [
            *manifest.get("nodes", {}).items(),
            *manifest.get("macros", {}).items(),
            *manifest.get("sources", {}).items(),
            *manifest.get("unit_tests", {}).items(),
            *(
                (uid, entry)
                for uid, versions in (manifest.get("disabled") or {}).items()
                for entry in versions
            ),
        ]
        properties = _properties_reader(
            project, (manifest.get("metadata") or {}).get("project_name")
        )
        for uid, entry in entries:
            if (
                entry.get("package_name") == PACKAGE
                or entry.get("resource_type") == "operation"
            ):
                continue
            sql = entry.get("raw_code") or entry.get("macro_sql") or ""
            # Config from YAML, such as `enabled`, is not part of the SQL.
            text = f"{sql} {entry.get('unrendered_config') or ''}"
            # A macro's own YAML only documents it.
            if "macro_sql" not in entry:
                text += f" {properties(entry)}"
            if read := next((name for name in quiet if name in text), None):
                raise DbtRunError(
                    f"cannot check the SQL of this build: {uid} reads the var "
                    f"{read}, which dex sets for the check and not for the build"
                )
    except (OSError, ValueError, AttributeError, TypeError) as exc:
        raise DbtRunError(f"cannot check the SQL of this build: {exc}") from exc


def _check_subset(artifacts: Path, dialect: str, approved: frozenset[str]) -> None:
    """Check selected nodes plus run hooks, which ignore dbt selection."""
    from ..guards.execution import guarded_statement_verdict
    from ..guards.sql_guard import GuardedBuildError

    def check(uid: str, sql: Any, hook: str | None = None) -> None:
        if (
            not isinstance(sql, str)
            or not sql.strip()
            or (hook and any(t in sql for t in ("{{", "{%", "{#")))
        ):
            raise GuardedBuildError(
                "unreadable_hook" if hook else "missing_compiled_sql",
                node=uid,
                hook=hook,
            )
        verdict = guarded_statement_verdict(
            sql,
            node=uid,
            dialect=dialect,
            approved_functions=approved,
            guarded_subset=True,
        )
        if verdict.reason:
            raise GuardedBuildError(verdict.reason, node=uid, hook=hook)

    uid = None
    try:
        paths = artifact_paths(artifacts)
        results = json.loads(paths.run_results.read_text(encoding="utf-8"))["results"]
        manifest = json.loads(paths.manifest.read_text(encoding="utf-8"))
        nodes = manifest["nodes"]
        if not isinstance(results, list) or not results or not isinstance(nodes, dict):
            raise ValueError
        for uid, node in nodes.items():
            if node.get("resource_type") == "operation":
                check(uid, node.get("raw_code"), "run")
        # dbt build executes unit tests with their model, but dbt compile
        # omits unit test IDs. SQL fixtures carry executable statements.
        selected = {result["unique_id"] for result in results}
        for uid, test in manifest.get("unit_tests", {}).items():
            if not selected.intersection(test["depends_on"]["nodes"]):
                continue
            for fixture in [*test["given"], test["expect"]]:
                if fixture.get("format") == "sql":
                    check(uid, fixture.get("rows"))
        for result in results:
            uid = result["unique_id"]
            node = nodes[uid]
            kind = node["resource_type"]
            if kind == "operation":
                continue
            config = node["config"]
            for key in ("pre-hook", "post-hook", "pre_hook", "post_hook"):
                hooks = config.get(key, [])
                if not isinstance(hooks, list):
                    hooks = [hooks]
                for index, hook in enumerate(hooks):
                    check(
                        uid,
                        hook.get("sql") if isinstance(hook, dict) else hook,
                        f"{key}[{index}]",
                    )
            if kind == "seed":
                continue
            if (
                kind not in {"model", "test", "snapshot", "analysis"}
                or node.get("language", "sql") != "sql"
            ):
                raise GuardedBuildError("not_a_query", node=uid)
            check(uid, node.get("compiled_code"))
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        raise GuardedBuildError(
            "missing_compiled_sql", node=uid if isinstance(uid, str) else None
        ) from exc


def _assert_compiled_functions(
    artifacts: Path, *, dialect: str, approved_functions: frozenset[str]
) -> None:
    """Adjudicate every selected SQL node before pricing or building it.

    Pricing may omit unreadable nodes. An enabled execution restriction cannot,
    so missing artifacts or compiled SQL are hard failures on this path.
    """

    from ..guards.execution import guarded_statement_verdict
    from ..guards.sql_guard import NotSelectOnlyError, RefusalReason

    try:
        paths = artifact_paths(artifacts)
        results = json.loads(paths.run_results.read_text(encoding="utf-8"))
        manifest = json.loads(paths.manifest.read_text(encoding="utf-8"))
        selected = results["results"]
        nodes = manifest["nodes"]
        if not isinstance(selected, list) or not isinstance(nodes, dict):
            raise ValueError("invalid compile artifact shape")
        for result in selected:
            uid = result["unique_id"]
            node = nodes[uid]
            if node.get("resource_type") == "seed":
                continue
            code = node.get("compiled_code")
            if not isinstance(code, str) or not code.strip():
                raise ValueError(f"{uid}: no compiled SQL available")
            verdict = guarded_statement_verdict(
                code,
                node=uid,
                dialect=dialect,
                approved_functions=approved_functions,
            )
            if not verdict.allowed:
                raise NotSelectOnlyError(
                    f"{uid}: {verdict.detail}",
                    reason=RefusalReason(verdict.reason),
                )
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise DbtRunError(f"cannot enforce guards.approved_functions: {exc}") from exc


def dynamic_bound_nodes(
    project_dir: Path | str,
    *,
    dialect: str,
    artifact_directory: Path | str | None = None,
) -> dict[str, str]:
    """The incremental nodes whose batch filter a dry run prices unpruned.

    An incremental model's batch filter is usually a watermark computed by a
    subquery over the model's own relation (``where d >= (select max(d) ...
    from {{ this }})``). ``dbt compile`` renders that branch once the dev
    relation exists, so the batch ``SELECT`` is what gets priced, but its bound
    is not a constant: a warehouse that prunes partitions only on constant
    predicates in a dry run prices the scan as though the filter pruned nothing,
    and prunes it only when the job runs. Billed then tracks the incremental
    window while the estimate tracks the accumulated history (issue #323).

    Returns each such node's label (the key :func:`compile_estimate` priced it
    under) mapped to the reason, naming the bounded column, so the caller can
    mark that line of the breakdown an upper bound rather than a measurement.
    Read from the same compile artifacts the estimate was built from, after it;
    a node whose SQL does not parse is left out rather than guessed at.
    """

    import sqlglot
    from sqlglot import expressions as exp

    bounded: dict[str, str] = {}
    directory = (
        Path(artifact_directory)
        if artifact_directory is not None
        else readable_artifact_dir(Path(project_dir).resolve())
    )
    for label, node, code in _priced_manifest_nodes(directory):
        if (node.get("config") or {}).get("materialized") != "incremental":
            continue
        try:
            statements = sqlglot.parse(code, dialect=dialect)
        except sqlglot.errors.SqlglotError:
            continue
        columns: set[str] = set()
        for statement in statements:
            if statement is None:
                continue
            for where in statement.find_all(exp.Where):
                for predicate in where.find_all(
                    exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between
                ):
                    if predicate.find(exp.Subquery) is None:
                        continue
                    columns.update(
                        column.name
                        for column in predicate.find_all(exp.Column)
                        if column.find_ancestor(exp.Subquery) is None
                    )
        if columns:
            named = ", ".join(sorted(columns))
            bounded[label] = (
                f"incremental batch filter bounds {named} by a subquery, which "
                "the dry run cannot prune on; the warehouse prunes it when the "
                "job runs, so this line is an upper bound"
            )
    return bounded


def _compiled_nodes(artifacts: Path) -> list[tuple[str, str]] | None:
    """The (label, compiled SQL) of each priced node dbt just compiled.

    ``None`` where the compile left no ``run_results.json`` or
    ``manifest.json`` to read, so a caller cannot take "nothing to price" for
    "everything priced" (#1099).
    """

    if not _compile_artifacts_present(artifacts):
        return None
    return [(label, code) for label, _node, code in _priced_manifest_nodes(artifacts)]


def _compile_artifacts_present(artifacts: Path) -> bool:
    paths = artifact_paths(artifacts)
    return paths.run_results.is_file() and paths.manifest.is_file()


def _priced_manifest_nodes(artifacts: Path) -> list[tuple[str, dict[str, Any], str]]:
    """The (label, manifest node, compiled SQL) of each priced node.

    The selected set comes from compile's ``run_results.json`` (which honors the
    same ``--select`` a build would), joined to ``manifest.json`` for each node's
    compiled SQL, resource type, and materialization. Ephemeral models and nodes
    without compiled SQL contribute no billed statement and are dropped here.
    """

    paths = artifact_paths(artifacts)
    run_results, manifest = paths.run_results, paths.manifest
    if not run_results.is_file() or not manifest.is_file():
        return []
    compiled_ids = [
        str(r.get("unique_id"))
        for r in json.loads(run_results.read_text(encoding="utf-8")).get("results", [])
        if r.get("unique_id")
    ]
    nodes = json.loads(manifest.read_text(encoding="utf-8")).get("nodes", {})
    priced: list[tuple[str, dict[str, Any], str]] = []
    for uid in compiled_ids:
        node = nodes.get(uid)
        if not node or node.get("resource_type") not in _PRICED_RESOURCE_TYPES:
            continue
        if (node.get("config") or {}).get("materialized") == "ephemeral":
            continue
        code = node.get("compiled_code")
        if not code or not str(code).strip():
            continue
        priced.append((manifest_node_label(uid, node), node, str(code)))
    return priced


# --- helpers -----------------------------------------------------------------


def _dbt_executable() -> str:
    # Prefer the dbt installed next to this interpreter (the [duckdb] extra pulls
    # dbt-duckdb, and with it dbt-core); PATH is the fallback.
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.is_file():
        return str(candidate)
    found = shutil.which("dbt")
    if found:
        return found
    raise DbtRunError(
        "dbt executable not found; install the connector extra that carries it "
        "(e.g. exmergo-dex-core[duckdb])"
    )


def _postgres_cap_env(ceiling: int) -> dict[str, str]:
    """libpq honors PGOPTIONS, so the ceiling becomes a per-statement
    server-side ``statement_timeout``."""

    cap = f"-c statement_timeout={ceiling}s"
    existing = os.environ.get("PGOPTIONS", "")
    return {"PGOPTIONS": f"{existing} {cap}".strip()}


# Kept in step with adapters.clickhouse._SCAN_BYTES_PER_SECOND: the cap and the
# quote are two views of one number, so a byte cap derived from a different
# rate than the estimate would bind somewhere the user was never shown.
_CH_SCAN_BYTES_PER_SECOND = 200 * 1024 * 1024


def _clickhouse_cap_env(ceiling: int) -> dict[str, str]:
    """ClickHouse takes its caps as query settings, which dbt-clickhouse carries
    in the profile's ``custom_settings``; a dex-rendered profile references
    these two variables so the value can be tightened per invocation.

    Both are set, not just time: ``max_execution_time`` is checked at block
    boundaries and a single fast block can overshoot it, so the byte cap is the
    one that actually binds on a scan.
    """

    from . import init

    return {
        init.CH_MAX_EXECUTION_TIME_ENV: str(ceiling),
        init.CH_MAX_BYTES_TO_READ_ENV: str(ceiling * _CH_SCAN_BYTES_PER_SECOND),
    }


# Kept in step with adapters.trino._SCAN_BYTES_PER_SECOND, for the same reason
# as ClickHouse's: the byte cap and the quote are two views of one number.
_TRINO_SCAN_BYTES_PER_SECOND = 200 * 1024 * 1024


def _trino_cap_env(ceiling: int) -> dict[str, str]:
    """dbt-trino sends the profile's ``session_properties`` with every
    statement, CTAS included; a dex-rendered profile references these two
    variables so the value can be tightened per invocation. Rendered with the
    units Trino's duration and data-size properties take."""

    from . import init

    scan_bytes = ceiling * _TRINO_SCAN_BYTES_PER_SECOND
    return {
        init.TRINO_QUERY_MAX_RUN_TIME_ENV: f"{ceiling}s",
        init.TRINO_QUERY_MAX_SCAN_BYTES_ENV: f"{scan_bytes}B",
    }


# Which environment variable carries the server-side cap into the dbt
# subprocess, per connector. Keyed by connector rather than by paradigm because
# there is more than one db-load connector and they cap by different mechanisms;
# keying on the paradigm alone would hand ClickHouse a libpq variable it ignores
# and then report that the build had been capped, which is a false safety claim
# rather than a missing feature. An unlisted db-load connector returns None
# rather than inheriting another connector's variable.
_CAP_ENV_BUILDERS: dict[str, Callable[[int], dict[str, str]]] = {
    "postgres": _postgres_cap_env,
    "clickhouse": _clickhouse_cap_env,
    "trino": _trino_cap_env,
}


def _cap_overrides(
    connector: str | None, paradigm: Paradigm, ceiling: float | None
) -> dict[str, str]:
    """The server-side cap variables alone, empty where no cap applies.

    On db-load gating the ceiling becomes a per-statement server-side cap: the
    ``maximum_bytes_billed`` analogue, so a build statement cannot load the
    database past the budget even if the upfront estimate under-priced it.
    """

    if ceiling is None:
        return {}
    # ClickHouse uses the same two server settings under both deployments; only
    # the meaning of the seconds changes. Other compute-time connectors own
    # their caps elsewhere, and other db-load connectors remain opt-in below.
    supported = paradigm is Paradigm.DB_LOAD or (
        connector == "clickhouse" and paradigm is Paradigm.COMPUTE_TIME
    )
    if not supported:
        return {}
    builder = _CAP_ENV_BUILDERS.get(connector or "")
    if builder is None:
        return {}
    return builder(max(int(ceiling), 1))


def _build_env(
    connector: str | None, paradigm: Paradigm, ceiling: float | None
) -> dict[str, str] | None:
    """The whole environment for a capped dbt subprocess, or ``None`` where no
    cap applies, which leaves :func:`_default_runner` to use
    :func:`_child_environ`."""

    overrides = _cap_overrides(connector, paradigm, ceiling)
    if not overrides:
        return None
    return {**_child_environ(), **overrides}


def _stop_tree(process: subprocess.Popen) -> None:
    """Stop a dbt process and everything beneath it. On Windows the venv's
    ``dbt.exe`` is a launcher that runs Python as its own child, which a plain
    kill leaves running, still holding its connection; ``taskkill /T`` ends the
    tree. Elsewhere dbt runs in a session of its own, ended as a group."""

    if process.poll() is not None:
        return
    if sys.platform == "win32":
        system = Path(os.environ.get("SYSTEMROOT", r"C:\Windows")) / "System32"
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            subprocess.run(  # noqa: S603 - a fixed argv naming the child's pid
                [str(system / "taskkill.exe"), "/F", "/T", "/PID", str(process.pid)],
                capture_output=True,
                timeout=30,
                check=False,
            )
    else:
        import signal

        with contextlib.suppress(OSError):
            os.killpg(process.pid, signal.SIGKILL)
    with contextlib.suppress(OSError):
        process.kill()


def watched_runner(
    budget_seconds: float,
    cwd: Path,
    env: dict[str, str] | None = None,
    *,
    on_deadline: Callable[[], Any] | None = None,
) -> Runner:
    """A runner that holds every dbt invocation it runs to one deadline,
    ``budget_seconds`` of wall clock from now, and stops dbt there (#1817).

    For a connector whose dbt adapter carries no server-side cap Dex can set
    per build (MotherDuck: dbt-duckdb has no statement timeout), this is the
    cap. Wall clock bounds compute from above on a connector that bills
    statement time, except where a minimum per statement makes many short
    statements bill more than they ran, which the settlement accounts for and
    the cap cannot. The deadline spans the invocations, so a seed reload
    before the build draws on the same budget the build does.

    ``on_deadline`` runs at the deadline while dbt is still alive, before it is
    stopped: the connector's chance to stop dbt's statement on the warehouse,
    which ending the client does not do (MotherDuck runs it on until it
    notices the disconnect). What it returns rides on the error as ``stop``."""

    deadline = time.monotonic() + budget_seconds

    def stopped(stop: Any = None, out: str | None = None) -> DbtStoppedAtBudgetError:
        return DbtStoppedAtBudgetError(
            f"dbt ran for {budget_seconds:g}s, all the confirmed budget left for "
            "it, and Dex stopped it. Nothing on the warehouse caps a statement "
            "this dbt adapter runs, so stopping dbt is the cap",
            seconds=budget_seconds,
            stop=stop,
            finished=finished_execution_times(out),
        )

    def run(argv: list[str]) -> subprocess.CompletedProcess:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise stopped()
        options: dict[str, Any] = (
            {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
            if sys.platform == "win32"
            else {"start_new_session": True}
        )
        # The argv is engine-built (dbt executable + validated target/paths),
        # never raw user input, and shell=False.
        process = subprocess.Popen(  # noqa: S603
            argv,
            cwd=str(cwd),
            env=env if env is not None else _child_environ(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            **options,
        )
        try:
            stdout, stderr = process.communicate(timeout=remaining)
        except subprocess.TimeoutExpired:
            stop = None
            out: str | None = None
            try:
                if on_deadline is not None:
                    with contextlib.suppress(Exception):
                        stop = on_deadline()
            finally:
                # Even a Ctrl-C while the hook waits on the warehouse ends dbt:
                # it runs in its own process group, out of the terminal's reach.
                _stop_tree(process)
                with contextlib.suppress(
                    subprocess.TimeoutExpired, OSError, ValueError
                ):
                    out, _ = process.communicate(timeout=30)
            raise stopped(stop, out) from None
        except BaseException:
            _stop_tree(process)
            raise
        return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)

    return run


def _default_runner(
    timeout: float, cwd: Path, env: dict[str, str] | None = None
) -> Runner:
    def run(argv: list[str]) -> subprocess.CompletedProcess:
        # The argv is engine-built (dbt executable + validated target/paths),
        # never raw user input, and shell=False.
        return subprocess.run(  # noqa: S603
            argv,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
            cwd=str(cwd),
            # Never `None`: inheriting would hand every macro the credentials
            # `_child_environ` withholds.
            env=env if env is not None else _child_environ(),
        )

    return run


# dbt 1.11 emits deprecation notices (e.g. PropertyMovedToConfigDeprecation) on
# every run of a normally-authored project, tagged `[WARNING]` in their own
# message text regardless of `info.level`. Left undistinguished from a real
# failure, one of these reliably wins the errors[0] slot merely by logging
# before the actual cause does. `MainEncounteredError` is dbt's own summary of
# what actually killed a *run-level* fatal (a connection or parse failure,
# before any node executes) and always leads when present.
#
# A per-node failure has no MainEncounteredError at all; instead dbt fires, in
# order, a bare progress line (`LogModelResult`, e.g. "1 of 1 ERROR creating
# sql view model x .... [ERROR in 0.1s]"), a bare `RunResultFailure` header
# ("Failure in model x (models/x.sql)"), and only then `RunResultError`, whose
# `msg` is the actual dbt exception text (`result.message`) -- the one event
# that names *why* the node failed. None of the first two are deprecation-
# tagged, so without also promoting `RunResultError`, whichever of them
# logged first silently wins errors[0] ahead of the real cause -- verified
# against a real `dbt build --log-format json` failure (issue #76).
_DEPRECATION_MARKER = "[WARNING]"
_MAIN_ENCOUNTERED_ERROR = "MainEncounteredError"
_RUN_RESULT_ERROR = "RunResultError"

# dbt wraps a failure's actual cause behind one or more generic headers with no
# information of their own. dbt_common's DbtRuntimeError (and its Database/
# Compilation/Validation/Runtime subclasses) render a per-node failure as
# "<Type> Error in <node> (<path>)", with the cause on the next line (e.g.
# "Database Error in model x (models/x.sql)\n  Argument 2 to JSON_VALUE must
# be a constant expression\n  compiled code at ..."). A whole-invocation fatal
# caught by dbt's own top-level handler is wrapped again in "Encountered an
# error:", and a chained/nested exception repeats a bare "<Type> Error" once
# per level before the innermost, actual message (verified against a real
# `dbt build --log-format json` run: "Encountered an error:\nRuntime Error\n
# Compilation Error\n    Could not render {{ 1/0 }}: division by zero"). This
# shape comes from dbt_common, not from any connector, so it is identical on
# Snowflake, BigQuery, or any other adapter. Keeping only the first line (a
# bare "first line of msg" truncation) silently dropped the cause behind
# whichever of these wrappers led; the #50 deprecation fix never caught it
# because #50's own repro didn't spell one out in its test message (#76).
_GENERIC_HEADER = re.compile(
    r"^(?:\[[A-Z]+\]:\s*)?(?:Encountered an error:|"
    r"(?:Database|Runtime|Compilation|Validation|Internal|Parsing) Error(?: in .+)?)$"
)
_VALIDATION_HEADER = re.compile(r"^\d+ validation errors? for .+$")

# dbt colors its console messages (red failures, yellow warnings) even under
# --log-format json, baking raw ANSI escapes into info.msg; harmless on a
# terminal, but unreadable noise once that text crosses into a JSON envelope.
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")

#: dbt's header for one node's failure: "Compilation Error in model x (path)".
_NODE_FAILURE = re.compile(
    r"Error in (?:model|seed|snapshot|analysis|test|unit_test|sql_operation) "
    r"\S+ \(([^)\n]+)\)"
)


def _failed_node(completed: subprocess.CompletedProcess) -> tuple[str, str] | None:
    """The file of the node a failed dbt run names, and why it failed.

    The reason is the first line of dbt's message after its header, redacted
    and value-masked, so a warehouse error cannot carry a value out.
    """

    texts: list[str] = []
    for line in (completed.stdout or "").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            texts.append(line)
            continue
        msg = (event.get("info") or {}).get("msg")
        if msg:
            texts.append(str(msg))
    texts.append(completed.stderr or "")
    for text in texts:
        clean = _ANSI_ESCAPE.sub("", text)
        found = _NODE_FAILURE.search(clean)
        if found is None:
            continue
        # Masked before the split: a value can span a line break (#1412).
        tail = mask_values(clean[found.end() :])
        rest = [part.strip() for part in tail.splitlines() if part.strip()]
        reason = rest[0] if rest else found.group(0)
        # dbt names the file with the platform's separator (``models\x.sql`` on
        # Windows); the manifest's ``original_file_path`` it is matched to, and
        # the ``path:`` selector it is excluded by, both read POSIX.
        return posix(found.group(1).strip()), redact(mask_values(reason))[:300]
    return None


def _detail_lines(lines: list[str]) -> list[str]:
    """The lines that continue a cause, up to a blank line, another generic
    header, or the traceback and compiled-code pointers that follow it."""

    details: list[str] = []
    for candidate in lines:
        s = candidate.strip()
        if (
            not s
            or _GENERIC_HEADER.match(s)
            or s.startswith(("Traceback", "compiled code at", "compiled SQL at"))
        ):
            break
        details.append(s)
    return details


def _collect_messages(
    completed: subprocess.CompletedProcess, log_hint: Path | None = None
) -> list[str]:
    """Reduce dbt's output to actionable one-liners for the envelope.

    Keeps the first line of each error/warn message (redacted, length-capped,
    deduplicated) -- except a generic header (see _GENERIC_HEADER), which says
    nothing about why the node or run failed on its own, so the nearest
    following line that isn't itself another generic header rides along with
    it. Deprecation notices sink below real errors so they cannot poison the
    errors[0] slot, and dbt's own structured summaries of what actually
    failed -- MainEncounteredError for a run-level fatal, RunResultError for a
    per-node one -- always lead over an uninformative progress line or bare
    failure header that merely logged first. When anything was cut, the last
    entry points at the full log
    instead of letting a raw traceback cross the envelope boundary.
    """

    entries: list[tuple[str, str]] = []
    seen: set[str] = set()
    trimmed = False
    for line in (completed.stdout or "").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        info = event.get("info", {})
        if info.get("level") not in {"error", "warn"} or not info.get("msg"):
            continue
        # A model that fails on a cast fails in the warehouse's words, which
        # can quote the row's value; masked whole, before the message is split
        # into lines (a value can span one, #1412) or capped (a cut could strand
        # a value without its closing quote, #1070).
        raw = redact(_ANSI_ESCAPE.sub("", str(info["msg"])))
        msg = mask_values(raw)
        msg_lines = msg.splitlines()
        # A unit test's failure opens with blank lines before its diff, so the
        # first line with something on it is the one that names the failure.
        first_line = next((ln.strip() for ln in msg_lines if ln.strip()), msg.strip())
        if _VALIDATION_HEADER.match(first_line):
            details = _detail_lines(msg_lines[1:])
            if details:
                first_line = f"{first_line}: {': '.join(details)}"
        elif _GENERIC_HEADER.match(first_line):
            idx = None
            for i, candidate in enumerate(msg_lines[1:], start=1):
                stripped = candidate.strip()
                if stripped and not _GENERIC_HEADER.match(stripped):
                    idx = i
                    break
            if idx is not None:
                cause = msg_lines[idx].strip()
                details = _detail_lines(msg_lines[idx + 1 :])
                if _VALIDATION_HEADER.match(cause):
                    if details:
                        cause = f"{cause}: {': '.join(details)}"
                elif details:
                    # The cause can go on: a duplicate schema.yml entry names
                    # the files to fix on the lines after "in one of these
                    # files:", and the first line alone sends the reader
                    # looking for them (#1160).
                    cause = " ".join([cause, *details])
                sep = "" if first_line.endswith(":") else ":"
                first_line = f"{first_line}{sep} {cause}"
        if len(first_line) > _MESSAGE_MAX_CHARS:
            first_line = first_line[:_MESSAGE_MAX_CHARS] + _MESSAGE_CUT_NOTE
            trimmed = True
        if first_line != raw:
            trimmed = True
        if first_line in seen:
            trimmed = True
            continue
        seen.add(first_line)
        entries.append((str(info.get("name") or ""), first_line))

    primary = [m for _, m in entries if _DEPRECATION_MARKER not in m]
    deprecations = [m for _, m in entries if _DEPRECATION_MARKER in m]
    main_error = next(
        (m for name, m in entries if name == _MAIN_ENCOUNTERED_ERROR), None
    )
    # Per-node cause(s), in case a build fails several models at once; a
    # run-level MainEncounteredError (when present) still leads them, since it
    # is the reason none of them, or nothing after them, ran at all.
    node_causes = [
        m for name, m in entries if name == _RUN_RESULT_ERROR and m != main_error
    ]
    promoted = ([main_error] if main_error is not None else []) + node_causes
    if promoted:
        primary = promoted + [m for m in primary if m not in promoted]
    messages = primary + deprecations

    if not messages and completed.stderr:
        last = mask_values(completed.stderr.strip()).splitlines()[-1]
        messages.append(redact(last))
    if len(messages) > _MESSAGE_CAP:
        messages = messages[:_MESSAGE_CAP]
        trimmed = True
    if trimmed and log_hint is not None:
        messages.append(f"full output: {log_hint}")
    return messages


def _show_preview(
    completed: subprocess.CompletedProcess,
) -> list[dict[str, Any]] | None:
    """The rows ``dbt show --output json`` printed, from its ``ShowNode`` event.

    ``None`` when no such event was logged or its preview is not a JSON list of
    objects. The caller decides what a row may contain; this only finds it.
    """

    for line in (completed.stdout or "").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if (event.get("info") or {}).get("name") != "ShowNode":
            continue
        try:
            rows = json.loads((event.get("data") or {}).get("preview") or "")
        except (TypeError, json.JSONDecodeError):
            return None
        if isinstance(rows, list) and all(isinstance(row, dict) for row in rows):
            return rows
        return None
    return None


def _logged_invocation_id(completed: subprocess.CompletedProcess) -> str | None:
    """The invocation id dbt's ``--log-format json`` stamps on its log lines."""

    for line in (completed.stdout or "").splitlines():
        if not line.startswith("{"):
            continue
        with contextlib.suppress(ValueError, TypeError, AttributeError):
            found = (json.loads(line).get("info") or {}).get("invocation_id")
            if found:
                return str(found)
    return None


def _summarize(
    project: Path,
    target: str,
    completed: subprocess.CompletedProcess,
    *,
    artifact_directory: Path | None = None,
    read_from: Path | None = None,
    log_file: Path | None = None,
    label_root: Path | None = None,
) -> dict[str, Any]:
    """Reduce a dbt run to a sanitized summary; raw log text stays behind.

    Each node carries both its ``unique_id`` and its readable ``name``, the
    label the manifest gives it. The id is the only unambiguous identifier (it
    names the resource type and the package, and it is what `run_results.json`
    can be cross-referenced on); the name is what a reader scans.

    ``artifact_directory``, when passed, is the directory this build resolved.
    The summary then carries that directory's publishable label and
    ``artifact_directory_relative_to`` naming its base: ``dbt_project`` when
    the label is relative to the dbt project directory (``label_root`` or
    ``project``), or ``directory_name`` when only the final path component is
    published because the path sits outside that directory.
    A caller that omits it reads ``read_from`` when given (a shadow copy's
    own directory, which no environment variable may redirect) and otherwise
    the newest artifacts on disk
    (:func:`~.artifact_runtime.readable_artifact_dir`), and gets no label.

    Results another invocation wrote are never reported as this one's (issue
    #1014). dbt's JSON log names the invocation on every line. When the
    ``run_results.json`` on disk names a different one, its nodes are dropped
    and the run is a failure that says so, rather than a success borrowed from
    an earlier or a foreign run.
    """

    nodes: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    bytes_billed = 0.0
    saw_billing = False
    elapsed_seconds: float | None = None
    paths = artifact_paths(
        artifact_directory or read_from or readable_artifact_dir(project)
    )
    run_results = paths.run_results
    foreign: str | None = None
    if run_results.is_file():
        document = json.loads(run_results.read_text(encoding="utf-8"))
        results = document.get("results", [])
        written_by = (document.get("metadata") or {}).get("invocation_id")
        logged = _logged_invocation_id(completed)
        if written_by and logged and str(written_by) != logged:
            foreign = str(written_by)
            results = []
        # dbt writes this at the top of run_results, not inside `metadata`.
        if isinstance(elapsed := document.get("elapsed_time"), (int, float)):
            elapsed_seconds = float(elapsed)
        # The manifest names each node the way a reader knows it; without one
        # (a build that died before writing it) the label falls back to the id.
        manifest_nodes: dict[str, Any] = {}
        with contextlib.suppress(OSError, json.JSONDecodeError, AttributeError):
            manifest_nodes = (
                json.loads(paths.manifest.read_text(encoding="utf-8")).get("nodes")
                or {}
            )
        for result in results:
            status = str(result.get("status", "unknown"))
            unique_id = str(result.get("unique_id", ""))
            entry = {
                "name": manifest_node_label(unique_id, manifest_nodes.get(unique_id)),
                "unique_id": unique_id,
                "status": status,
                "execution_time": result.get("execution_time"),
            }
            nodes.append(entry)
            counts[status] = counts.get(status, 0) + 1
            # dbt-bigquery stamps per-node billing into adapter_response; free
            # adapters do not, so the key's absence means nothing to report.
            response = result.get("adapter_response") or {}
            # What reconciling this build with the warehouse starts from (#585).
            operation = provider_operation_id(response)
            if operation is not None:
                entry["provider_operation_id"] = operation
            if "bytes_billed" in response:
                saw_billing = True
                bytes_billed += float(response.get("bytes_billed") or 0)

    messages: list[str] = []
    if completed.returncode != 0:
        messages = _collect_messages(
            completed, log_hint=log_file or project / "logs" / "dbt.log"
        )
    if foreign is not None:
        label = sanitize_artifact_directory(
            paths.directory, project_root=label_root or project
        )
        messages = [
            f"the run results in {label} "
            f"belong to another dbt invocation ({foreign}), not this run's; none "
            "of its nodes are reported, and the build is not a success",
            *messages,
        ]

    summary = {
        "target": target,
        "success": completed.returncode == 0 and foreign is None,
        "returncode": completed.returncode,
        "nodes": nodes,
        "counts": counts,
        "messages": messages,
    }
    if run_results.is_file():
        select_arg = (document.get("args") or {}).get("select")
        if select_arg:
            summary["selection"] = (
                " ".join(select_arg)
                if isinstance(select_arg, list)
                else str(select_arg)
            )
    # Internal hand-offs, not envelope shape: `_shape_build_result` pops these to
    # ledger the build and report it under `data.spend`, the one key every billed
    # command reports spend under (issue #276). `bytes_billed` is present only
    # when dbt actually reported a figure, so the shaper can tell "billed
    # nothing" from "billed an amount dbt never told us". `elapsed_seconds` is
    # the wall time the run's statements were spread over, which a warehouse
    # that bills uptime rather than statement time charges for in full.
    if saw_billing:
        summary["bytes_billed"] = bytes_billed
    if elapsed_seconds is not None:
        summary["elapsed_seconds"] = elapsed_seconds
    if artifact_directory is not None:
        label, relative_to = artifact_directory_label(
            paths.directory, project_root=label_root or project
        )
        summary["artifact_directory"] = label
        summary["artifact_directory_relative_to"] = relative_to
    # An internal hand-off like `bytes_billed`, popped by the command layer
    # before shaping: the evidence read is held to the invocation this run
    # logged, so a foreign run_results never yields evidence either.
    logged_id = _logged_invocation_id(completed)
    if artifact_directory is not None and logged_id is not None:
        summary["logged_invocation_id"] = logged_id
    return summary
