"""The Dagster code an eject copies into the orchestration project (#1751).

``dex transform orchestration eject`` replaces the Dex component's ``defs.yaml``
with a Python module the team owns: the text between the two ``ejected`` markers
below, copied verbatim, then a wiring section the eject writes for that one
component (its dbt project, target, schedule file and selection), which builds
``@dbt_assets`` with :class:`ScheduleTranslator`. Kept here as a real module so
the code a team receives is the code this repository lints, type-checks and
tests: :mod:`exmergo_dex_core.orchestration_eject` reads this file's text and
never imports it.

What the copy applies is what :class:`~.component.DexDbtProjectComponent`
applies, read from the same ``dex_schedule.yml`` through the same reader
(:func:`exmergo_dex_core.orchestration_schedule.read_schedule`): the conditions,
the freshness policies, the blocking checks, the owners and groups
(:class:`Ownership`, #1752), the commit stamp and the run named to dbt, and the
scheduled-checks split (#1725): the held-out tests excluded from a run that
materializes, and each ``jobs:`` entry as a job of checks with its schedule.
The schedule file stays Dex's, so the copy imports its reader, the error its
refusals are, and the rule that says where a test runs and whether its check
blocks (:mod:`exmergo_dex_core.check_cadence`), and nothing else from Dex.

The component imports :class:`Ownership` and the scheduled-checks split from
here, so the two apply one rule.

**The scheduled-checks split** (#1725). A run that materializes any asset runs
dbt with the held-out tests (``dex_scheduled``, monitors) excluded by
``tag:dex_scheduled tag:dex_monitor`` (#1886), beside whatever the run
selected; dagster-dbt folds a runtime ``--exclude`` into the run's own
selection, and for a run over 200 resources into a generated YAML selector,
where only a comma-free item keeps its meaning. Where a node the tag would drop
carries a held-out tag, each test is excluded by a selector that reaches it
alone (:func:`selector_for_test`) instead, and :func:`placement` records the
cases for the plan and logs them. A held-out check such a run
selected anyway (a launch from the UI selects every check of an asset) gets no
result in it. Each ``jobs:`` entry is a Dagster job of checks only and a
schedule running it on the entry's cron in its zone, running by default. Its
checks are the held-out ones its ``select`` reaches, read with dbt's own
selection over the manifest: a model, seed or snapshot it reaches, and a test
the materialization runs, are left out and counted, so a job never
materializes anything. A job that reaches no check is not built, nor its
schedule, and the load says so. dagster-dbt selects each check's test by its
name, which dbt reads as a prefix, eagerly: the other tests that selection
reaches beyond the job's checks (a test of the same name, a test in a folder
of that name, a test of a model it reaches) are read once per job and op with
dbt's own selection (:func:`job_reach`), recorded for the plan, and logged
(#1887). Dagster's name for an entry's job carries the
dbt project and a digest of the entry's name and the project together
(:func:`job_name`), so two components in one code location never build two
jobs of one name.
"""

# ejected: begins
import hashlib
import json
import logging
import os
import re
import subprocess
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

import dagster as dg
import yaml
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
)
from dagster_dbt.asset_utils import (
    DAGSTER_DBT_EXCLUDE_METADATA_KEY,
    DAGSTER_DBT_UNIQUE_ID_METADATA_KEY,
    get_dbt_test_names_for_check_keys,
    get_manifest_and_translator_from_dbt_assets,
)
from pydantic import Field

from exmergo_dex_core.check_cadence import (
    TAG_EXCLUDE,
    blocks,
    exclude_by_tag,
    fires,
    held_out,
    held_out_cases,
    is_monitor,
    tag_reaches,
)
from exmergo_dex_core.errors import DexError
from exmergo_dex_core.orchestration_schedule import (
    RELATIONS_MACRO,
    SCHEDULE_FILE,
    Job,
    ScheduleEntry,
    ScheduleFile,
)
from exmergo_dex_core.orchestration_source_keys import SourceKeyError, resolve

#: The run tag the commit is stamped under, which `dex maintain incidents`
#: reads beside Dagster+'s own `dagster/git-sha`.
COMMIT_TAG = "dex/git-sha"


class ScheduleRefusedError(DexError):
    """`dex_schedule.yml` names something this dbt project cannot apply."""


#: What a folder names a group for: what dbt builds. A source keeps its own.
_FOLDER_GROUPED = ("model", "seed", "snapshot")

_LOG = logging.getLogger(__name__)


class Ownership:
    """Owners from each dbt node's `meta.owner`, and with `group_by_folder` its
    group from its folder under the model paths (`staging`, `marts`, ...).

    `meta.owner` is an email or `team:<name>`, or a list of them. Dagster's own
    `meta.dagster.owners` wins over it. An owner Dagster cannot take is left out
    and logged, so the code location still loads; with none left the node keeps
    dagster-dbt's owners (its dbt group's owner, if any).

    The folder is the first one under the paths dbt reads the node from, as
    dagster-dbt's own directory fallback reads it. An explicit
    `meta.dagster.group` or dbt `group` wins, a node at the top of its paths has
    no folder, and a folder Dagster cannot take as a group name is logged and
    left out.
    """

    def __init__(self, *, group_by_folder: bool = False) -> None:
        self.group_by_folder = group_by_folder
        self._logged: set[str] = set()

    def apply(self, spec: dg.AssetSpec, props: Mapping[str, Any]) -> dg.AssetSpec:
        changes: dict[str, Any] = {}
        owners = self.owners(props)
        if owners is not None:
            changes["owners"] = owners
        group = self.group(props)
        if group is not None:
            changes["group_name"] = group
        return spec.replace_attributes(**changes) if changes else spec

    def owners(self, props: Mapping[str, Any]) -> list[str] | None:
        """The owners `meta.owner` declares, or None to keep dagster-dbt's."""

        meta = _meta(props)
        if (meta.get("dagster") or {}).get("owners"):
            return None
        declared = meta.get("owner")
        if declared is None:
            return None
        values = [declared] if isinstance(declared, str) else declared
        if not isinstance(values, list):
            self._log(props, "meta.owner is not an owner or a list of owners")
            return None
        owners: list[str] = []
        for value in values:
            if isinstance(value, str) and _takes(owners=[value]):
                owners.append(value)
            else:
                self._log(
                    props,
                    f"meta.owner {value!r} is not an email or team:<name>, so "
                    "Dagster cannot take it as an owner",
                )
        return owners or None

    def group(self, props: Mapping[str, Any]) -> str | None:
        """The folder's group, or None to keep dagster-dbt's."""

        if not self.group_by_folder:
            return None
        if props.get("resource_type") not in _FOLDER_GROUPED:
            return None
        if (_meta(props).get("dagster") or {}).get("group") or (
            props.get("config") or {}
        ).get("group"):
            return None
        # The fqn is the project, the folders, the name and, on a versioned
        # model, the version (`v2`): only a folder names a group.
        fqn = list(props.get("fqn") or [])
        if props.get("version") is not None and fqn:
            fqn = fqn[:-1]
        if len(fqn) < 3:
            return None
        folder = str(fqn[1])
        if not _takes(group_name=folder):
            self._log(
                props,
                f"folder {folder!r} is not a Dagster group name (letters, digits "
                "and underscores), so it names no group",
            )
            return None
        return folder

    def _log(self, props: Mapping[str, Any], problem: str) -> None:
        message = f"{props.get('unique_id') or props.get('name')}: {problem}"
        if message not in self._logged:
            self._logged.add(message)
            _LOG.warning(message)


def _meta(props: Mapping[str, Any]) -> Mapping[str, Any]:
    meta = props.get("meta") or (props.get("config") or {}).get("meta") or {}
    return meta if isinstance(meta, Mapping) else {}


def _takes(**attributes: Any) -> bool:
    """Whether Dagster takes these spec attributes, by its own validation."""

    try:
        dg.AssetSpec(key="dex_ownership_check", **attributes)
    except dg.DagsterInvalidDefinitionError:
        return False
    return True


class ScheduleTranslator(DagsterDbtTranslator):
    """The dbt assets, with `dex_schedule.yml` applied.

    - `on_cron`: `on_cron(cron, cron_timezone=tz) &
      all_deps_blocking_checks_passed()`, ignoring every dbt source no
      `observation` entry names and every seed (:func:`never_updated`). An
      observed source, and a parent on another cron that waits on one, are read
      against the model's own last build, so a load that lands before the tick
      is built at the tick; a parent on another cron that waits on none has to
      be built since its own latest tick (:func:`cron_inputs`, #1957).
    - `downstream`: `any_downstream_conditions()`. `none`: no condition.
    - `freshness`: `FreshnessPolicy.cron` for `materialized_by`, in the entry's
      zone, and `FreshnessPolicy.time_window` for `materialized_within`.
    - every dbt test's check the materialization runs blocks exactly when
      the test's severity is `error`; a held-out test's never does.

    - owners from `meta.owner`, and groups from folders with
      `group_by_folder` (:class:`Ownership`).
    - `source_keys`: each mapped dbt source takes the key of the asset that
      loads it (`orchestration.source_keys` when ejected), so lineage runs from
      that asset into the dbt assets; one disagreeing with the source's own
      `meta.dagster.asset_key` is refused.

    A model no entry names keeps dagster-dbt's own spec, with its owners and
    group, and so does a seed. A snapshot runs with the models that read it
    (:func:`snapshot_condition`, #2257).
    """

    def __init__(
        self,
        schedule: ScheduleFile,
        *,
        group_by_folder: bool = False,
        code_references: bool = True,
        source_keys: Mapping[str, Any] | None = None,
        selected: "set[str] | None" = None,
    ) -> None:
        # Code references on unless turned off, as the Dex component (a dbt
        # component) has them: each names the model's file in the repository.
        super().__init__(
            DagsterDbtTranslatorSettings(enable_code_references=code_references)
        )
        self.schedule = schedule
        self.ownership = Ownership(group_by_folder=group_by_folder)
        self.source_keys = dict(source_keys or {})
        #: The nodes the dbt selection reaches, every one where it is None: a
        #: condition names no other model.
        self.selected = selected
        self._applied: dict[str, tuple[Any, Any]] | None = None
        self._mapped: dict[str, dg.AssetKey] | None = None

    def mapped(self, manifest: Mapping[str, Any]) -> dict[str, dg.AssetKey]:
        """Each mapped source's key, by the source it maps."""

        if self._mapped is None:
            try:
                resolved = resolve(manifest, self.source_keys)
            except SourceKeyError as error:
                raise ScheduleRefusedError(str(error)) from error
            self._mapped = {
                uid: dg.AssetKey(list(parts)) for uid, parts in resolved.items()
            }
        return self._mapped

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        """A mapped source's key where dagster-dbt asks for a key alone, as it
        does for the observations on a test's parents when the test ran
        outside the check selection."""

        key = (self._mapped or {}).get(str(dbt_resource_props.get("unique_id")))
        return key if key is not None else super().get_asset_key(dbt_resource_props)

    def get_asset_spec(
        self,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: DbtProject | None,
    ) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        props = (manifest.get("nodes") or {}).get(unique_id) or (
            manifest.get("sources") or {}
        ).get(unique_id)
        if props is not None:
            spec = self.ownership.apply(spec, props)
        if unique_id in manifest.get("sources", {}):
            key = self.mapped(manifest).get(unique_id)
            return spec if key is None else spec.replace_attributes(key=key)
        if props is not None and props.get("resource_type") != "model":
            return snapshot_condition(spec, props)
        found = self.applied(manifest, project).get(unique_id)
        if found is None:
            return spec
        condition, policy = found
        return spec.replace_attributes(
            automation_condition=condition, freshness_policy=policy
        )

    def get_asset_check_spec(
        self,
        asset_spec: dg.AssetSpec,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: DbtProject | None,
    ) -> dg.AssetCheckSpec | None:
        spec = super().get_asset_check_spec(asset_spec, manifest, unique_id, project)
        if spec is None:
            return None
        test = manifest.get("nodes", {}).get(unique_id, {})
        # A held-out test (a monitor or a dex_scheduled test) never blocks; any
        # other test blocks at error severity (#1725).
        return spec._replace(blocking=blocks(test))

    def applied(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> dict[str, tuple[Any, Any]]:
        """Each model entry's condition and policy, by the node it names."""

        if self._applied is None:
            self._applied = self._apply(manifest, project)
        return self._applied

    def _apply(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> dict[str, tuple[Any, Any]]:
        models, sources = _index(manifest)
        # Every source entry is resolved, whatever its trigger, so one naming a
        # source this project lacks is refused, as the component refuses it.
        observed: set[str] = set()
        for entry in self.schedule.sources():
            unique_id = _source_id(sources, entry)
            if entry.trigger == "observation":
                observed.add(unique_id)
        unobserved = sorted(
            (
                self.get_asset_spec(manifest, unique_id, project).key
                for unique_id in never_updated(manifest, observed)
            ),
            key=lambda key: key.to_user_string(),
        )
        selection = dg.AssetSelection.assets(*unobserved) if unobserved else None
        named: dict[str, ScheduleEntry] = {}
        for entry in self.schedule.models():
            unique_id = _model_id(models, entry)
            if unique_id in named:
                first = named[unique_id]
                raise ScheduleRefusedError(
                    f"{SCHEDULE_FILE}: {first.label} (line {first.line}) and "
                    f"{entry.label} (line {entry.line}) name the same model "
                    f"({unique_id}); one entry per model"
                )
            named[unique_id] = entry
        # A key is read through this translator, whose specs read what is
        # applied: nothing is, while the keys are read.
        self._applied = {}
        try:
            inputs = cron_inputs(
                manifest,
                named,
                observed=observed,
                selected=self.selected,
                key=lambda unique_id: (
                    self.get_asset_spec(manifest, unique_id, project).key
                ),
            )
        finally:
            self._applied = None
        return {
            unique_id: (
                _condition(entry, selection, inputs.get(unique_id)),
                _policy(entry),
            )
            for unique_id, entry in named.items()
        }


def _index(
    manifest: Mapping[str, Any],
) -> tuple[dict[str, list[tuple[str, Any]]], dict[tuple[str, str], list[str]]]:
    models: dict[str, list[tuple[str, Any]]] = {}
    for unique_id, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") == "model":
            models.setdefault(node.get("name"), []).append((unique_id, node))
    sources: dict[tuple[str, str], list[str]] = {}
    for unique_id, node in manifest.get("sources", {}).items():
        sources.setdefault((node.get("source_name"), node.get("name")), []).append(
            unique_id
        )
    return models, sources


def _model_id(models: Mapping[str, list[tuple[str, Any]]], entry: ScheduleEntry) -> str:
    """The node an entry names: a model by name, one version by its label
    (`dim_customers.v2`), and a versioned model's bare name as the version an
    unversioned `ref()` resolves to."""

    base, dot, rest = entry.name.partition(".")
    label = rest[1:] if dot and rest.startswith("v") and len(rest) > 1 else None
    found = list(models.get(base if label else entry.name, []))
    if label:
        found = [(u, n) for u, n in found if str(n.get("version")) == label]
    elif any(n.get("version") is not None for _, n in found):
        found = [
            (u, n)
            for u, n in found
            if n.get("version") is not None
            and str(n.get("version")) == str(n.get("latest_version"))
        ]
    if len(found) != 1:
        raise ScheduleRefusedError(
            f"{SCHEDULE_FILE}: {entry.label} (line {entry.line}) names "
            + (
                "a model the dbt project's manifest does not have"
                if not found
                else f"more than one model ({', '.join(sorted(u for u, _ in found))})"
            )
        )
    return found[0][0]


def _source_id(
    sources: Mapping[tuple[str, str], list[str]], entry: ScheduleEntry
) -> str:
    source_name, _, table = entry.name.partition(".")
    found = sources.get((source_name, table), [])
    if len(found) != 1:
        raise ScheduleRefusedError(
            f"{SCHEDULE_FILE}: {entry.label} (line {entry.line}) names a source the "
            "dbt project's manifest "
            + ("does not have" if not found else "holds more than once")
        )
    return found[0]


def never_updated(manifest: Mapping[str, Any], observed: "set[str]") -> list[str]:
    """What an `on_cron` model never waits for, by `unique_id`: each source no
    `observation` entry names, and each seed (#2257). No schedule materializes
    or observes either, so neither is newly updated. Every one in the project,
    not only a model's own parents: a `downstream` parent evaluates the model's
    condition against its own parents."""

    nodes = manifest.get("nodes") or {}
    return [
        *(s for s in manifest.get("sources") or {} if s not in observed),
        *(n for n, node in nodes.items() if node.get("resource_type") == "seed"),
    ]


def snapshot_condition(spec: dg.AssetSpec, props: Mapping[str, Any]) -> dg.AssetSpec:
    """A snapshot runs with the models that read it, as a `downstream` model
    does: no entry can name one, and without a condition nothing updates it, so
    an `on_cron` model below it waits for ever (#2257). A condition the
    snapshot's own `meta` gives it stands."""

    if props.get("resource_type") != "snapshot":
        return spec
    if spec.automation_condition is not None:
        return spec
    return spec.replace_attributes(
        automation_condition=dg.AutomationCondition.any_downstream_conditions()
    )


@dataclass(frozen=True)
class CronParent:
    """A model on a cron of its own that another `on_cron` model reads.

    `waits` says whether an observed source decides when it is built, read
    directly or above it: such a parent may rightly skip its own ticks."""

    key: dg.AssetKey
    cron: str
    tz: str
    waits: bool


@dataclass(frozen=True)
class CronInputs:
    """What an `on_cron` model's condition reads on its own terms (#1957)."""

    model: dg.AssetKey
    sources: tuple[dg.AssetKey, ...] = ()
    parents: tuple[CronParent, ...] = ()


def cron_inputs(
    manifest: Mapping[str, Any],
    entries: Mapping[str, ScheduleEntry],
    *,
    observed: "set[str]",
    selected: "set[str] | None",
    key: Callable[[str], dg.AssetKey],
) -> dict[str, CronInputs]:
    """The observed sources and the parents on another cron each `on_cron` model
    reads, directly or through `downstream` models and snapshots, by the model's
    `unique_id`.

    `entries` is each model entry by the node it names. An ephemeral model is
    no asset, so it is read through. The walk stops at an `on_cron` model, whose
    own condition answers for what it reads, and at a model no trigger runs or a
    node the component leaves out (`selected`), which has no condition here. A
    model with neither has no item, and keeps Dagster's own `on_cron`."""

    nodes = manifest.get("nodes") or {}
    direct: dict[str, tuple[set[str], set[str]]] = {}

    def reads(unique_id: str) -> tuple[set[str], set[str]]:
        """The observed sources, and every `on_cron` parent."""

        if unique_id in direct:
            return direct[unique_id]
        sources: set[str] = set()
        parents: set[str] = set()
        seen = {unique_id}
        stack = [unique_id]
        while stack:
            depends_on = (nodes.get(stack.pop()) or {}).get("depends_on") or {}
            for parent in depends_on.get("nodes") or ():
                if parent in seen:
                    continue
                seen.add(parent)
                if parent in observed:
                    sources.add(parent)
                    continue
                node = nodes.get(parent) or {}
                kind = node.get("resource_type")
                if kind not in ("model", "snapshot"):
                    continue
                if (node.get("config") or {}).get("materialized") == "ephemeral":
                    stack.append(parent)
                    continue
                if selected is not None and parent not in selected:
                    continue
                entry = entries.get(parent)
                trigger = None if entry is None else entry.trigger
                if kind == "snapshot" or trigger == "downstream":
                    stack.append(parent)
                elif trigger == "on_cron":
                    parents.add(parent)
        direct[unique_id] = sources, parents
        return direct[unique_id]

    def waits(unique_id: str) -> bool:
        seen = {unique_id}
        stack = [unique_id]
        while stack:
            sources, parents = reads(stack.pop())
            if sources:
                return True
            stack.extend(parents - seen)
            seen |= parents
        return False

    found: dict[str, CronInputs] = {}
    for unique_id, entry in entries.items():
        if entry.trigger != "on_cron":
            continue
        if selected is not None and unique_id not in selected:
            continue
        sources, parents = reads(unique_id)
        others = [p for p in parents if _tick(entries[p]) != _tick(entry)]
        if not sources and not others:
            continue
        found[unique_id] = CronInputs(
            model=key(unique_id),
            sources=tuple(
                sorted({key(s) for s in sources}, key=lambda k: k.to_user_string())
            ),
            parents=tuple(
                sorted(
                    (
                        CronParent(key(p), *_tick(entries[p]), waits=waits(p))
                        for p in others
                    ),
                    key=lambda parent: parent.key.to_user_string(),
                )
            ),
        )
    return found


def _tick(entry: ScheduleEntry) -> tuple[str, str]:
    return entry.cron or "", entry.tz or "UTC"


def _changed_since_built(
    model: dg.AssetKey, changed: dg.AssetKey
) -> dg.AutomationCondition:
    """Whether `changed` holds an update `model`'s last build has not read,
    evaluated on `changed`. Built from Dagster's own conditions alone, so its
    default automation sensor evaluates it.

    Two states, either of them enough:

    - updated since `model` was last materialized. A failed build materializes
      nothing, so it uses up no change.
    - updated by another run while `model` was requested or running, since it
      was last requested: that build may have read it or not, and its
      materialization clears the first state.

    Dagster keeps one state per target and names of a `since`'s two children,
    not of what is nested in them or their labels. `model` is named by a direct
    child of both, so two models reading one source never share a state, and the
    two pairs of names differ, so neither do the two states."""

    on_model = dg.AutomationCondition.asset_matches
    updated = dg.AutomationCondition.newly_updated()
    requested = dg.AutomationCondition.newly_requested()
    elsewhere = on_model(changed, _updated_elsewhere())
    # An update and a build seen in one evaluation carry no order Dagster keeps
    # through these operators: the update stands, at the cost of one more build.
    built = updated & dg.AutomationCondition.in_latest_time_window() & ~elsewhere
    running = requested | dg.AutomationCondition.in_progress()
    return updated.since(on_model(model, built)) | on_model(
        model, running & elsewhere
    ).since(on_model(model, requested & ~elsewhere))


def _updated_elsewhere() -> dg.AutomationCondition:
    """Updated by a run the model was not in: a parent built in the model's own
    run was read by it."""

    return (
        dg.AutomationCondition.newly_updated()
        & ~dg.AutomationCondition.executed_with_root_target()
    )


def _late_again(
    entry: ScheduleEntry, inputs: CronInputs
) -> dg.AutomationCondition | None:
    """Whether an input changed after the tick and before the deadline, where
    the model was already requested at that tick (#1957).

    A change from before the tick (a weekend's loads under a weekday cron) is
    enough to build the model at the tick, and the day's own load may still be
    on its way. Its arrival builds the model once more. Only a declared deadline
    tells that load from the next day's early one, so past the deadline, and for
    a model with none, a change waits for the next tick.

    Each input counts once per tick, so a source that loads all day costs one
    more build, not one per load."""

    freshness = entry.freshness
    if freshness is None or freshness.kind != "materialized_by":
        return None
    changing = [*inputs.sources, *(p.key for p in inputs.parents if p.waits)]
    if not changing:
        return None
    on_model = dg.AutomationCondition.asset_matches
    zone = entry.tz or "UTC"
    tick = dg.AutomationCondition.cron_tick_passed(entry.cron or "", zone)
    deadline = dg.AutomationCondition.cron_tick_passed(
        freshness.deadline_cron or "", zone
    )
    requested = dg.AutomationCondition.newly_requested()
    running = requested | dg.AutomationCondition.in_progress()
    late: dg.AutomationCondition | None = None
    for key in changing:
        # The first update since the tick by a run the model was not in: one in
        # its own run was read by it, and must not use up the one edge a tick
        # gives, which a later update by a run of its own still needs.
        first = _updated_elsewhere().since(tick).newly_true()
        # The model is named by a direct child, as in _changed_since_built.
        pending = first.since(
            on_model(
                inputs.model,
                tick | (requested & ~on_model(key, _updated_elsewhere())),
            )
        )
        arrived = on_model(key, pending)
        late = arrived if late is None else late | arrived
    assert late is not None  # noqa: S101 (changing is not empty)
    return (
        tick.since(deadline)
        & on_model(inputs.model, requested.since(tick))
        & ~on_model(inputs.model, running)
        & late
    ).with_label(f"an input of {inputs.model.to_user_string()} landed late")


def _condition(
    entry: ScheduleEntry,
    unobserved: dg.AssetSelection | None,
    inputs: CronInputs | None = None,
) -> dg.AutomationCondition | None:
    """The entry's condition. Dagster's `on_cron` waits for every dependency to
    update after the tick, so it never reads what landed before it. Each of
    `inputs` is read against the model's own last build instead (#1957), and one
    that lands late builds the model again (:func:`_late_again`)."""

    if entry.trigger == "on_cron":
        condition = dg.AutomationCondition.on_cron(
            entry.cron or "", cron_timezone=entry.tz or "UTC"
        )
        if inputs is not None:
            own = [*inputs.sources, *(parent.key for parent in inputs.parents)]
            condition = condition.ignore(dg.AssetSelection.assets(*own))
            for source in inputs.sources:
                condition &= dg.AutomationCondition.asset_matches(
                    source, _changed_since_built(inputs.model, source)
                ).with_label(
                    f"{source.to_user_string()} changed since "
                    f"{inputs.model.to_user_string()} was built"
                )
            for parent in inputs.parents:
                ready = (
                    _changed_since_built(inputs.model, parent.key)
                    if parent.waits
                    else dg.AutomationCondition.newly_updated().since(
                        dg.AutomationCondition.cron_tick_passed(parent.cron, parent.tz)
                    )
                )
                condition &= (
                    dg.AutomationCondition.all_deps_match(
                        ready | dg.AutomationCondition.will_be_requested()
                    )
                    .allow(dg.AssetSelection.assets(parent.key))
                    .with_label(f"{parent.key.to_user_string()} is built")
                )
            again = _late_again(entry, inputs)
            if again is not None:
                # What `on_cron` holds beside the tick, which was used up.
                condition = condition | (
                    dg.AutomationCondition.in_latest_time_window()
                    & dg.AutomationCondition.all_deps_updated_since_cron(
                        entry.cron or "", entry.tz or "UTC"
                    ).ignore(dg.AssetSelection.assets(*own))
                    & again
                )
        # on_cron alone waits only for the parents to update, and a parent
        # whose error-severity test failed has updated: the blocking-checks
        # condition is what stops the child.
        condition &= dg.AutomationCondition.all_deps_blocking_checks_passed()
        return condition if unobserved is None else condition.ignore(unobserved)
    if entry.trigger == "downstream":
        return dg.AutomationCondition.any_downstream_conditions()
    return None


def _policy(entry: ScheduleEntry) -> Any:
    freshness = entry.freshness
    if freshness is None:
        return None
    try:
        if freshness.kind == "materialized_by":
            return dg.FreshnessPolicy.cron(
                deadline_cron=freshness.deadline_cron or "",
                lower_bound_delta=timedelta(seconds=freshness.lower_bound_delta or 0),
                timezone=entry.tz or "UTC",
            )
        return dg.FreshnessPolicy.time_window(
            fail_window=timedelta(seconds=freshness.fail_window or 0),
            warn_window=(
                None
                if freshness.warn_window is None
                else timedelta(seconds=freshness.warn_window)
            ),
        )
    except Exception as error:  # Dagster's CheckError, among others
        raise ScheduleRefusedError(
            f"{SCHEDULE_FILE}: {entry.label} (line {entry.line}): Dagster refuses "
            f"its freshness policy: {error}"
        ) from None


def refuse_dev_target(target: str | None, dev_targets: frozenset[str]) -> str:
    """The target a deployment runs on, never the dev target Dex builds into,
    and never left to the profile's default (which may be that dev target)."""

    if not target:
        raise ValueError(
            "no dbt target is named; set it (a deployment usually reads DBT_TARGET), "
            "since a target left to the profile's default may be the dev target"
        )
    if target.lower() in dev_targets:
        raise ValueError(
            f"the dbt target '{target}' is the dev target Dex builds into; a "
            "deployment loads on its own target"
        )
    return target


def dev_targets_of(project_dir: Path, ejected: frozenset[str]) -> frozenset[str]:
    """The targets Dex builds into as the repository says now: ``dev`` and the
    ``dbt_target`` of the nearest ``.dex/config.yml`` at or above the dbt
    project, beside the ones the eject read. Where no config is there (an image
    built without ``.dex/``), the ones the eject read."""

    from exmergo_dex_core.config import CONFIG_FILE, DEX_DIR, load_config

    folder = project_dir.resolve()
    for candidate in (folder, *folder.parents):
        if (candidate / DEX_DIR / CONFIG_FILE).is_file():
            config = load_config(candidate)
            named = config.dbt_target if config is not None else None
            return ejected | {"dev", *([named.lower()] if named else [])}
    return ejected


def commit_of(repository: Path) -> str | None:
    """The commit this deployment runs: Dagster+'s `DAGSTER_CLOUD_GIT_SHA`,
    else `git rev-parse HEAD` in the repository, as a hexadecimal object name."""

    commit = _hexadecimal(os.environ.get("DAGSTER_CLOUD_GIT_SHA"))
    if commit is not None:
        return commit
    try:
        done = subprocess.run(  # noqa: S603 (a fixed git argv)
            ["git", "-C", str(repository), "rev-parse", "HEAD"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return _hexadecimal(done.stdout) if done.returncode == 0 else None


def _hexadecimal(value: str | None) -> str | None:
    text = (value or "").strip().lower()
    if 4 <= len(text) <= 64 and all(c in "0123456789abcdef" for c in text):
        return text
    return None


def stamp_commit(context: dg.AssetExecutionContext, commit: str | None) -> None:
    """Tag the run with its commit, where it carries none already. A refused tag
    leaves the run going."""

    if commit is None or COMMIT_TAG in context.run.tags:
        return
    try:
        context.instance.add_run_tags(context.run_id, {COMMIT_TAG: commit})
    except Exception as error:
        context.log.warning(f"the run's commit was not tagged ({type(error).__name__})")


@contextmanager
def job_environment(run_id: str) -> Iterator[None]:
    """`ORCHESTRATOR=dagster` and `JOB_RUN_ID=<run id>` for the dbt this step
    starts, so Elementary records the run on the invocation; restored after."""

    names = ("ORCHESTRATOR", "JOB_RUN_ID")
    held = {name: os.environ.get(name) for name in names}
    os.environ["ORCHESTRATOR"] = "dagster"
    os.environ["JOB_RUN_ID"] = run_id
    try:
        yield
    finally:
        for name, value in held.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def run_dbt(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
    commit: str | None,
    where: "Placement | None" = None,
) -> Iterator[Any]:
    """`dbt build` for the selected assets, as the Dex component runs it: the
    held-out tests excluded where the run materializes (#1725), a run of checks
    alone restricted to tests (#1887), a partitioned run's window passed as vars
    (#1738), and `--full-refresh` where its run config sets `full_refresh`
    (#1740)."""

    stamp_commit(context, commit)
    args = ["build", *materialization_args(context, where), *refresh_args(context)]
    with job_environment(context.run_id):
        yield from dbt.cli(
            with_window(args, window_vars(context)), context=context
        ).stream()


# --- the scheduled-checks split (#1725) ------------------------------------------


@dataclass(frozen=True)
class Placement:
    """Where each dbt test the component turned into a check runs.

    ``held_out`` maps each held-out test's ``unique_id`` to its check key;
    ``exclude`` is the dbt selection a materialization excludes them by (the
    two tag criteria, or one :func:`selector_for_test` per test, as ``form``
    says); ``not_checks`` lists each test carrying a held-out tag that is not
    a check of this component.
    """

    held_out: Mapping[str, dg.AssetCheckKey]
    exclude: tuple[str, ...]
    not_checks: tuple[str, ...]
    #: Held-out tests no selector can reach apart from a test that is not held
    #: out (two tests of one fully qualified name): left in the
    #: materialization, and logged, never excluded with that test. Only the
    #: per-test form has any.
    inseparable: tuple[str, ...] = ()
    #: How ``exclude`` reaches the held-out tests (#1886): ``tag``
    #: (:data:`~exmergo_dex_core.check_cadence.TAG_EXCLUDE`), or ``per_test``
    #: (one :func:`selector_for_test` per test) where a node the tag would
    #: drop carries a held-out tag.
    form: str = "per_test"
    #: Where dbt's ``tag:`` reading and Dex's held-out rule disagree
    #: (:func:`~exmergo_dex_core.check_cadence.held_out_cases`), for the plan.
    cases: tuple[Mapping[str, Any], ...] = ()
    #: Each dbt op holding a held-out check, as dagster-dbt selects its checks
    #: in a run of checks alone (#1887): what a job reaches beyond its checks
    #: is read from these (:func:`job_reach`).
    ops: tuple["CheckOp", ...] = ()


@dataclass(frozen=True)
class CheckOp:
    """One dbt op's held-out checks, as dagster-dbt selects them in a run that
    selects checks and no asset (#1887): each test by the name it writes for
    the test's check (its fully qualified name joined with dots, or the check's
    name under the translator's ``enable_dbt_selection_by_name``), beside the
    op's own ``--exclude`` (the unpartitioned op's names the partitioned
    models)."""

    name: str
    exclude: str
    #: Each held-out test's ``unique_id``, to the name dagster-dbt selects it by.
    names: Mapping[str, str]


#: The characters dbt's ``fqn`` method reads as wildcards.
_WILDCARDS = "*?[]"


def selector_for_test(fqn: Any, name: Any = None) -> str:
    """The dbt selector reaching the test whose fully qualified name is
    ``fqn``, and nothing it is a prefix of.

    dbt-core's ``fqn`` method matches when the selector's parts begin the
    node's (or the node's without its project), so a bare ``shop.staging.audit``
    also reaches a model at ``models/staging/audit/customers.sql``. From the
    first part holding a wildcard, dbt compares the rest of the name with
    ``fnmatch``, which matches the whole string, so the leaf's last character is
    written as a one-character class (``audi[t]``): no longer name matches.
    Each wildcard character of a part is written as its own class, and a space
    or a comma, which dbt reads as a union or an intersection before any
    value, as ``?``. ``resource_type:test`` keeps every node but a data test
    out."""

    parts = [str(part) for part in fqn or ()] or [str(name)]
    written = []
    for part in parts:
        out = ""
        for char in part:
            if char in _WILDCARDS:
                out += f"[{char}]"
            elif char in " ,":
                out += "?"
            else:
                out += char
        written.append(out)
    leaf = written[-1]
    if leaf and not leaf.endswith(("]", "?")):
        written[-1] = f"{leaf[:-1]}[{leaf[-1]}]"
    return f"fqn:{'.'.join(written)},resource_type:test"


# --- time partitions (#1738) ------------------------------------------------------

#: The vars a partitioned run passes to dbt: the window's first instant, and the
#: first instant after it, in UTC (`[min_date, max_date)`).
WINDOW_VARS = ("min_date", "max_date")


@dataclass(frozen=True)
class PartitionGroup:
    """The models one partitions definition covers: every `partitions` entry
    of one grain and start. Each group is its own dbt assets, partitioned, and
    backfilled in a single run."""

    grain: str
    start: str
    unique_ids: tuple[str, ...]
    #: The dbt selection reaching these models and nothing else.
    select: str

    @property
    def suffix(self) -> str:
        """What the group's op name ends with: `day_20260101`."""

        return f"{self.grain}_{self.start.replace('-', '')}"

    def definition(self) -> dg.PartitionsDefinition:
        """One partition per UTC day or hour, from `start`'s midnight."""

        if self.grain == "day":
            return dg.DailyPartitionsDefinition(start_date=self.start, timezone="UTC")
        return dg.HourlyPartitionsDefinition(
            start_date=f"{self.start}-00:00", timezone="UTC"
        )


def selector_for_model(fqn: Any, name: Any = None) -> str:
    """The dbt selector reaching the model whose fully qualified name is
    `fqn` alone, written as :func:`selector_for_test` writes a test's."""

    # A seed can share a model's fully qualified name: the resource type keeps
    # the selection to the model.
    return selector_for_test(fqn, name).rsplit(",", 1)[0] + ",resource_type:model"


def partition_groups(
    schedule: ScheduleFile,
    manifest: Mapping[str, Any],
    selected: "set[str] | None" = None,
) -> tuple[PartitionGroup, ...]:
    """The `partitions` entries of `schedule`, grouped by grain and start.

    An entry naming a model dbt does not materialize `incremental` refuses
    the load, naming the entry: a table or a view is rebuilt whole by every
    run, so a run of one partition would leave only that partition. A model
    outside `selected` (the component's own selection) is left out."""

    models, _ = _index(manifest)
    nodes = manifest.get("nodes") or {}
    found: dict[tuple[str, str], list[str]] = {}
    for entry in schedule.models():
        if entry.partitions is None:
            continue
        unique_id = _model_id(models, entry)
        config = nodes.get(unique_id, {}).get("config") or {}
        materialized = config.get("materialized")
        if materialized != "incremental":
            raise ScheduleRefusedError(
                f"{SCHEDULE_FILE}: {entry.label} (line {entry.line}) has "
                f"partitions, and dbt materializes it as `{materialized}`; "
                "partitions belong on an incremental model"
            )
        if selected is not None and unique_id not in selected:
            continue
        key = (entry.partitions.grain, entry.partitions.start)
        found.setdefault(key, []).append(unique_id)
    return tuple(
        PartitionGroup(
            grain=grain,
            start=start,
            unique_ids=tuple(sorted(ids)),
            select=" ".join(
                selector_for_model(nodes[u].get("fqn"), nodes[u].get("name"))
                for u in sorted(ids)
            ),
        )
        for (grain, start), ids in sorted(found.items())
    )


def selected_ids(
    selection: Mapping[str, Any], project: Any, manifest: Mapping[str, Any]
) -> set[str]:
    """The unique ids the component's dbt selection attributes reach."""

    from dagster_dbt.utils import select_unique_ids

    return set(
        select_unique_ids(
            selection.get("select") or "fqn:*",
            selection.get("exclude") or "",
            selection.get("selector") or "",
            project,
            manifest,
        )
    )


def refuse_partitions_with_selector(
    selector: str | None, groups: tuple[PartitionGroup, ...]
) -> None:
    """A named dbt `selector` takes no `exclude` beside it, so the models a
    `partitions` entry names cannot be taken out of it: refused, naming both."""

    if selector and groups:
        names = ", ".join(u.rsplit(".", 1)[-1] for g in groups for u in g.unique_ids)
        raise ScheduleRefusedError(
            f"{SCHEDULE_FILE}: partitions on {names} need the dbt selection written "
            f"as `select` and `exclude`; the component names the selector "
            f"'{selector}', which dbt takes no exclude beside"
        )


def without_partitioned(exclude: str | None, groups: tuple[PartitionGroup, ...]) -> str:
    """`exclude` with every partitioned model added, for the assets that are
    not partitioned."""

    parts = [exclude] if exclude else []
    parts.extend(group.select for group in groups)
    return " ".join(parts)


def window_vars(context: Any) -> dict[str, str] | None:
    """The window a partitioned run builds, as dbt vars: `min_date` and
    `max_date`, half-open, in UTC; `YYYY-MM-DD` at a day grain, `YYYY-MM-DD
    HH:MM:SS` at an hour grain. `None` for a run with no partition."""

    assets_def = getattr(context, "assets_def", None)
    definition = getattr(assets_def, "partitions_def", None)
    if not isinstance(definition, dg.TimeWindowPartitionsDefinition):
        return None
    if not (context.has_partition_key or context.has_partition_key_range):
        return None
    window = context.partition_time_window
    fmt = "%Y-%m-%d" if definition.fmt == "%Y-%m-%d" else "%Y-%m-%d %H:%M:%S"
    start = window.start.astimezone(UTC)
    end = window.end.astimezone(UTC)
    return {WINDOW_VARS[0]: start.strftime(fmt), WINDOW_VARS[1]: end.strftime(fmt)}


def with_window(args: list[str], window: Mapping[str, str] | None) -> list[str]:
    """dbt's arguments with the window's vars: merged into the last `--vars`
    the arguments pass, which is the one dbt reads (the window's own keys
    win), else added as one."""

    if not window:
        return list(args)
    out = list(args)
    for index in range(len(out) - 1, -1, -1):
        arg = out[index]
        if arg == "--vars" and index + 1 < len(out):
            out[index + 1] = _merged_vars(out[index + 1], window)
            return out
        if arg.startswith("--vars="):
            out[index] = "--vars=" + _merged_vars(arg[len("--vars=") :], window)
            return out
    return [*out, "--vars", json.dumps(dict(window), sort_keys=True)]


def _merged_vars(text: str, window: Mapping[str, str]) -> str:
    try:
        existing = yaml.safe_load(text)
    except yaml.YAMLError:
        existing = None
    if not isinstance(existing, dict):
        raise ScheduleRefusedError(
            "the dbt arguments pass --vars that are not a mapping, so the "
            "partition window cannot be added to them"
        )
    clash = sorted(str(k) for k in window if k in existing and existing[k] != window[k])
    if clash:
        _LOG.warning(
            "the dbt arguments set %s, which a partitioned run sets to its window",
            ", ".join(clash),
        )
    merged = {**existing, **window}
    if _text_keys(merged):
        return json.dumps(merged, sort_keys=True, default=str)
    # A key that is not text (`{1: one}`): JSON would turn it into text and
    # sorting cannot order it, so it is written back as the YAML dbt reads.
    return yaml.safe_dump(
        merged, default_flow_style=True, sort_keys=False, width=1 << 30
    ).strip()


def _text_keys(value: Any) -> bool:
    if isinstance(value, dict):
        return all(isinstance(k, str) and _text_keys(v) for k, v in value.items())
    if isinstance(value, list):
        return all(_text_keys(v) for v in value)
    return True


# --- the first full refresh (#1740) -----------------------------------------------

#: What the macro's one answer line starts with: a JSON object holding a
#: boolean for each unique id it was asked about.
RELATIONS_MARKER = "DEX_RELATIONS_EXIST"

#: The answer line, as a JSON log event's message carries it, or as a text
#: log line does, after its colour codes and timestamp.
_ANSWER = re.compile(
    r"^(?:\x1b\[[0-9;]*m)*(?:\d\d:\d\d:\d\d(?:\.\d+)?\s+)?"
    rf"{RELATIONS_MARKER} (\{{.*\}})\s*$"
)


class PartitionedRunRefusedError(DexError):
    """A partitioned run refused before dbt runs: it would build what Dagster
    does not record, or its models' relations could not be read."""


class PartitionedRunConfig(dg.Config):
    """The run config of a partitioned model's dbt assets (#1740)."""

    full_refresh: bool = Field(
        default=False,
        description=(
            "Run dbt with --full-refresh. Honoured only on a run whose partition "
            "range is the definition's first through latest partition, since a "
            "full refresh rebuilds the model's whole history."
        ),
    )


def full_range(
    definition: dg.PartitionsDefinition, at: datetime | None = None
) -> tuple[str, str] | None:
    """The definition's first and latest partition, the latest read at `at`
    (the run's start; now where it is None), or None where it has none yet."""

    with dg.partition_loading_context(effective_dt=at):
        first = definition.get_first_partition_key()
        last = definition.get_last_partition_key()
    if first is None or last is None:
        return None
    return first, last


def range_text(keys: tuple[str, str]) -> str:
    """A partition range as Dagster's launch dialog writes one: `first...last`."""

    return f"{keys[0]}...{keys[1]}"


def full_refresh_refusal(
    selected: tuple[str, str], whole: tuple[str, str] | None
) -> str | None:
    """Why a run of `selected` with `full_refresh` is refused, or None where
    the range is the whole definition (`whole`)."""

    if whole is not None and selected == whole:
        return None
    wanted = (
        f"the partition range {range_text(whole)}, the definition's first "
        "through latest partition"
        if whole is not None
        else "the definition's whole range"
    )
    return (
        f"full_refresh rebuilds the model's whole history, and this run selects "
        f"the partitions {range_text(selected)}, so Dagster would record only "
        f"those: launch it over {wanted}, or without full_refresh"
    )


def relations_macro_defined(manifest: Mapping[str, Any]) -> bool:
    """Whether the manifest holds a macro named :data:`RELATIONS_MACRO`, in
    whatever file it is written."""

    return any(
        isinstance(node, Mapping) and node.get("name") == RELATIONS_MACRO
        for node in (manifest.get("macros") or {}).values()
    )


def read_relations(messages: Any, asked: list[str]) -> dict[str, bool | str | None]:
    """The macro's answer among dbt's log `messages`: exactly one line
    :data:`RELATIONS_MARKER` starts, holding for each unique id in `asked`
    (and nothing else) either a v2 relation type (a lowercase plain type name
    matching ``[a-z_]+``, or None) or a v1 boolean. Any other answer or mixed
    shape refuses the run, and no line is repeated, since it is the macro's text
    rather than Dex's."""

    found: list[str] = []
    for message in messages:
        if not isinstance(message, str):
            continue
        for line in message.splitlines():
            matched = _ANSWER.match(line.strip())
            if matched:
                found.append(matched.group(1))
    problem: str | None = None
    answer: Any = None
    if len(found) != 1:
        problem = "logged no answer" if not found else f"logged {len(found)} answers"
    else:
        try:
            answer = json.loads(found[0])
        except ValueError:
            problem = "logged an answer that is not JSON"
    valid_keys = isinstance(answer, dict) and set(answer) == set(asked)
    values = list(answer.values()) if valid_keys else []
    is_v1 = bool(values) and all(isinstance(value, bool) for value in values)
    is_v2 = bool(values) and all(
        value is None
        or (isinstance(value, str) and re.fullmatch(r"[a-z_]+", value) is not None)
        for value in values
    )
    if problem is None and not (valid_keys and (not values or is_v1 or is_v2)):
        problem = (
            f"did not answer a relation type, null, or true/false for each of "
            f"the {len(asked)} model(s) it was asked about, and nothing else"
        )
    if problem is not None:
        raise PartitionedRunRefusedError(
            f"the macro {RELATIONS_MACRO} {problem}, so whether the partitioned "
            "models were ever built is unknown, and the run stops before dbt "
            f"builds; the macro Dex ships logs one line, `{RELATIONS_MARKER} "
            "<JSON object>`, and `dex transform macro "
            f"{RELATIONS_MACRO}` shows how a project's copy differs from it"
        )
    return dict(answer)


def _selected_models(context: Any, group: PartitionGroup) -> list[str]:
    """The group's models the run materializes, by unique id."""

    selected = set(context.selected_asset_keys or ())
    ids = {
        unique_id
        for spec in context.assets_def.specs
        if spec.key in selected
        and isinstance(
            unique_id := spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY), str
        )
    }
    return sorted(ids & set(group.unique_ids))


def run_started(context: Any) -> datetime | None:
    """When the run was created, as Dagster recorded it: the moment "latest"
    is read at, so a run queued past a partition boundary is judged on the
    range it was launched over. None where the instance holds no record."""

    try:
        record = context.instance.get_run_record_by_id(context.run.run_id)
    except Exception:  # a context with no instance or run record
        return None
    created = getattr(record, "create_timestamp", None)
    if not isinstance(created, datetime):
        return None
    return created if created.tzinfo is not None else created.replace(tzinfo=UTC)


def model_label(manifest: Mapping[str, Any], unique_id: str) -> str:
    """A model as a person names it: `name`, or `name.v2` for one version."""

    node = (manifest.get("nodes") or {}).get(unique_id) or {}
    name = node.get("name") or unique_id.rsplit(".", 1)[-1]
    version = node.get("version")
    return f"{name}.v{version}" if version is not None else str(name)


def full_refresh_disabled(manifest: Mapping[str, Any], unique_id: str) -> bool:
    """Whether the model's effective dbt config sets ``full_refresh: false``,
    which makes dbt ignore ``--full-refresh`` (#1913)."""

    node = (manifest.get("nodes") or {}).get(unique_id)
    if not isinstance(node, Mapping):
        return False
    config = node.get("config")
    return isinstance(config, Mapping) and config.get("full_refresh") is False


def _read_invocation(invocation: Any) -> tuple[list[str], bool]:
    """Collect dbt's JSON log messages from ``invocation`` without writing them
    to the step's stdout (#1913).

    ``DbtCliInvocation.stream_raw_events()`` echoes every parsed event and
    every unparsed line to ``sys.stdout`` before yielding, which carries the
    macro's log lines and dbt's errors into Dagster's compute log. Reading
    ``invocation.process.stdout`` directly keeps the pipe silent without
    mutating process-global ``sys.stdout``, then ``invocation.is_successful()``
    waits for the process and cleans up any temporary project copy. Stand-in
    invocations with no subprocess pipe fall back to ``stream_raw_events()``.
    """

    process = getattr(invocation, "process", None)
    stdout = getattr(process, "stdout", None)
    if stdout is None:
        messages = [
            msg
            for event in invocation.stream_raw_events()
            if isinstance(
                msg := (
                    (getattr(event, "raw_event", None) or {}).get("info") or {}
                ).get("msg"),
                str,
            )
        ]
        return messages, bool(invocation.is_successful())

    messages = []
    had_error = False
    try:
        with stdout:
            for raw_line in stdout:
                line = (
                    raw_line.decode("utf-8", errors="replace")
                    if isinstance(raw_line, (bytes, bytearray))
                    else str(raw_line)
                ).strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(event, Mapping):
                    continue
                info = event.get("info")
                if not isinstance(info, Mapping):
                    continue
                if info.get("level") == "error":
                    had_error = True
                msg = info.get("msg")
                if isinstance(msg, str):
                    messages.append(msg)
    except BaseException:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        invocation.is_successful()
        raise
    return messages, bool(invocation.is_successful()) and not had_error


#: The flags of a build's arguments the relation read passes too, so it reads
#: where the build writes (#1740): the vars a `generate_schema_name` may read,
#: and the profile, target and profiles folder dbt connects with.
READ_FLAGS = ("--vars", "--profile", "--target", "--profiles-dir")
#: dbt's short spelling of a flag in :data:`READ_FLAGS`.
_SHORT_FLAGS = {"-t": "--target"}


def read_args(args: list[str]) -> list[str]:
    """Each flag of :data:`READ_FLAGS` the dbt arguments `args` pass, at its
    last value (the one dbt reads), as `[flag, value, ...]` in that order;
    a flag they do not pass is left out."""

    found: dict[str, str] = {}
    index = 0
    while index < len(args):
        name, value = args[index], None
        if name.startswith("--") and "=" in name:
            name, value = name.split("=", 1)
        name = _SHORT_FLAGS.get(name, name)
        if name in READ_FLAGS:
            if value is None:
                if index + 1 >= len(args):
                    break
                index += 1
                value = args[index]
            found[name] = value
        index += 1
    return [
        part for flag in READ_FLAGS if flag in found for part in (flag, found[flag])
    ]


def _run_config(context: Any) -> Mapping[str, Any]:
    """The run config of the step, as Dagster processed it."""

    try:
        config = context.op_execution_context.op_config
    except Exception:  # a context with no op config
        return {}
    return config if isinstance(config, Mapping) else {}


def refresh_args(context: Any) -> list[str]:
    """`--full-refresh` for a partitioned run whose run config sets
    `full_refresh` (:class:`PartitionedRunConfig`), and nothing for any other
    run: the flag is no setting of the unpartitioned assets."""

    if window_vars(context) is None:
        return []
    return ["--full-refresh"] if _run_config(context).get("full_refresh") else []


def check_first_build(
    context: Any,
    group: PartitionGroup,
    *,
    full_refresh: bool,
    manifest: Mapping[str, Any],
    dbt: Any,
    build_flags: list[str] | None = None,
) -> None:
    """Refuse, before dbt builds, a partitioned run that would build history
    Dagster does not record (#1740).

    A run with no partition (a job of checks) or materializing nothing is left
    alone. Otherwise:

    - with `full_refresh`, a range other than the definition's first through
      latest partition (the latest read at the run's start) is refused, naming
      the range to select;
    - the project must define :data:`RELATIONS_MACRO`, which `dbt
      run-operation` runs over the selected models: it reads whether each
      model's relation exists (`adapter.get_relation`, metadata only), with
      the build's own `--vars`, `--profile`, `--target` and `--profiles-dir`
      (`build_flags`, :func:`read_args`) and under the build's job
      environment (:func:`job_environment`, #1921), so it reads where the
      build writes and a var or an `env_var()` a project's profile or
      `generate_schema_name` reads resolves as the build's does, at info log
      level whatever the environment sets, without echoing dbt's output to
      stdout (#1913); a failure inside it refuses the run;
    - a model whose relation does not exist or is not a table refuses a run
      without `full_refresh`, naming the flag and the whole range: dbt's first
      run of an incremental model loads its whole history, while Dagster would
      record only the partitions selected;
    - with `full_refresh`, any selected already-built model whose manifest
      config sets `full_refresh: false` is logged as a warning, since dbt
      ignores `--full-refresh` for it and runs it incrementally instead (#1913).
    """

    definition = getattr(context.assets_def, "partitions_def", None)
    if window_vars(context) is None or definition is None:
        return
    models = _selected_models(context, group)
    if not models:
        return
    whole = full_range(definition, run_started(context))
    if full_refresh:
        keys = context.partition_key_range
        refused = full_refresh_refusal((keys.start, keys.end), whole)
        if refused is not None:
            raise PartitionedRunRefusedError(refused)
    if not relations_macro_defined(manifest):
        raise PartitionedRunRefusedError(
            f"the dbt project defines no macro {RELATIONS_MACRO}, which a "
            "partitioned run reads its models' relations through before dbt "
            "builds: the `dex transform plan` that writes a `partitions` entry "
            f"writes it, and `dex transform macro {RELATIONS_MACRO}` writes it "
            "alone"
        )
    # The read runs under the build's job environment (#1921): a profile or
    # `generate_schema_name` reading `env_var('ORCHESTRATOR')` resolves the
    # schema the build writes to, not the one an unset variable names. The
    # variables are restored after the read, as they are after the build.
    with job_environment(context.run_id):
        invocation = dbt.cli(
            [
                "run-operation",
                RELATIONS_MACRO,
                "--args",
                json.dumps({"unique_ids": models}),
                *(build_flags or []),
                # The answer is an info log line: read at info, whatever
                # DBT_LOG_LEVEL or DBT_QUIET the deployment sets.
                "--log-format",
                "json",
                "--log-level",
                "info",
                "--no-quiet",
            ],
            raise_on_error=False,
        )
        messages, successful = _read_invocation(invocation)
    if not successful:
        raise PartitionedRunRefusedError(
            f"dbt failed inside `dbt run-operation {RELATIONS_MACRO}`, so whether "
            "the partitioned models were ever built is unknown, and the run stops "
            "before dbt builds; dbt's own error is not repeated here, so run "
            f"`dbt run-operation {RELATIONS_MACRO} --args "
            f"'{json.dumps({'unique_ids': models})}'` on this target to read it"
        )
    relations = read_relations(messages, models)
    is_v1 = all(isinstance(relations[m], bool) for m in models)
    if is_v1:
        context.log.warning(
            f"the macro {RELATIONS_MACRO} answered booleans (v1), so each "
            "model's relation type was not read; run "
            f"`dex transform macro {RELATIONS_MACRO}` to update it"
        )
        missing = sorted(m for m in models if not relations[m])
    else:
        missing = sorted(m for m in models if relations[m] != "table")
    if missing and not full_refresh:
        was = "was" if len(missing) == 1 else "were"
        wanted = range_text(whole) if whole is not None else "the whole range"
        if is_v1 or all(relations[m] is None for m in missing):
            names = ", ".join(model_label(manifest, m) for m in missing)
            reason = f"{names} {was} never built (no relation on this target)"
        else:
            parts = [
                f"{model_label(manifest, m)} "
                + (
                    "(no relation on this target)"
                    if relations[m] is None
                    else f"(is a {relations[m]})"
                )
                for m in missing
            ]
            reason = f"{', '.join(parts)} {was} never built as a table"
        raise PartitionedRunRefusedError(
            f"{reason}: dbt's first run of an incremental model loads its whole "
            "history, while Dagster would record only the partitions this run "
            "selects. Launch it once with the run config `full_refresh: true` "
            f"over the partition range {wanted}, the definition's first through "
            "latest partition"
        )
    if missing:
        context.log.info(
            f"{len(missing)} partitioned model(s) never built: full_refresh over "
            "the whole range builds them"
        )
    if full_refresh:
        not_refreshed = sorted(
            model_label(manifest, m)
            for m in models
            if m not in missing and full_refresh_disabled(manifest, m)
        )
        if not_refreshed:
            names = ", ".join(not_refreshed)
            verb = "is" if len(not_refreshed) == 1 else "are"
            context.log.warning(
                f"{names} {verb} configured full_refresh: false and already "
                "built: dbt ignores --full-refresh and will run incrementally "
                "over the range rather than rebuilding from scratch"
            )


def partitioned_dbt_assets(
    group: PartitionGroup,
    *,
    manifest: Any,
    project: Any,
    translator: DagsterDbtTranslator,
    name: str,
    exclude: str | None,
    run: Any,
    dbt: Any,
    build_args: Any = None,
    pool: str | None = None,
    op_tags: Mapping[str, Any] | None = None,
) -> dg.AssetsDefinition:
    """`group`'s models as their own dbt assets: partitioned by its
    definition, backfilled in a single run (one dbt invocation for the whole
    window), each run through `run(context)`, with the component's `pool` and
    `op_tags`.

    Each run takes :class:`PartitionedRunConfig` as its run config and passes
    :func:`check_first_build` first, which runs `dbt run-operation` through the
    resource `dbt()` returns, with the flags of :func:`read_args` among the
    arguments `build_args(context)` gives the run's `dbt build` (#1740)."""

    from dagster_dbt import dbt_assets

    read = manifest if isinstance(manifest, Mapping) else _manifest_of(manifest)

    @dbt_assets(
        manifest=manifest,
        project=project,
        dagster_dbt_translator=translator,
        select=group.select,
        exclude=exclude or "",
        name=re.sub(r"[^A-Za-z0-9_]+", "_", f"{name}_{group.suffix}"),
        partitions_def=group.definition(),
        backfill_policy=dg.BackfillPolicy.single_run(),
        # The component's own op settings, as the rest of the project has
        # them: its concurrency pool and its tags.
        pool=pool,
        op_tags=dict(op_tags) if op_tags else None,
    )
    def partitioned(
        context: dg.AssetExecutionContext, config: PartitionedRunConfig
    ) -> Iterator[Any]:
        check_first_build(
            context,
            group,
            full_refresh=config.full_refresh,
            manifest=read,
            dbt=dbt(),
            build_flags=read_args(list(build_args(context))) if build_args else None,
        )
        yield from run(context)

    return partitioned


def _manifest_of(path: Any) -> Mapping[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _selects(selector: str, fqn: Any) -> bool:
    """Whether dbt's ``fqn`` part of ``selector`` can reach a node of ``fqn``,
    or of ``fqn`` without its project: ``fnmatch`` over the whole name, which
    matches wherever dbt does (dbt compares the parts before the first wildcard
    exactly, and ``fnmatch`` folds case only where the platform does)."""

    pattern = selector.removeprefix("fqn:").rsplit(",", 1)[0]
    parts = [str(part) for part in fqn or ()]
    return any(
        fnmatch(".".join(p for part in scope for p in part.split(".")), pattern)
        for scope in (parts, parts[1:])
        if scope
    )


def placement(definitions: dg.Definitions, manifest: Mapping[str, Any]) -> Placement:
    """The held-out checks among ``definitions``' dbt checks."""

    nodes = manifest.get("nodes") or {}
    checks: dict[str, dg.AssetCheckKey] = {}
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for spec in assets_def.check_specs:
            test = spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            if isinstance(test, str) and test in nodes:
                checks[test] = spec.key
    held = {
        unique_id: key
        for unique_id, key in sorted(checks.items())
        if held_out(nodes[unique_id])
    }
    # A unit test sits apart from the nodes, under `unit_tests`.
    tests = {**nodes, **(manifest.get("unit_tests") or {})}
    not_checks = tuple(
        sorted(
            unique_id
            for unique_id, node in tests.items()
            if node.get("resource_type") in ("test", "unit_test")
            and unique_id not in checks
            and held_out(node)
        )
    )
    materialized = {
        unique_id
        for assets_def in definitions.assets or ()
        if isinstance(assets_def, dg.AssetsDefinition)
        for spec in assets_def.specs
        if isinstance(
            unique_id := spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY), str
        )
    }
    cases = tuple(held_out_cases(manifest, set(checks), materialized))
    # dbt's `tag:` compares with fnmatch, which folds case where the platform
    # does (Windows): the load runs where its dbt runs.
    fold = os.path.normcase("A") == "a"
    where = replace(
        _placed(nodes, checks, held, not_checks, cases, fold),
        ops=_check_ops(definitions, held),
    )
    # Each case is logged as the exclude this component settled on reads it.
    tag_in_force = where.form == "tag" and bool(where.exclude)
    for case in cases:
        _log_case(case, fold, tag_in_force=tag_in_force)
    return where


def _check_ops(
    definitions: dg.Definitions, held: Mapping[str, dg.AssetCheckKey]
) -> tuple[CheckOp, ...]:
    """Each dbt op holding a held-out check, with the name dagster-dbt selects
    each such check's test by in a run of checks alone, and the op's own
    ``--exclude``, read the way dagster-dbt reads them at run time
    (``get_dbt_test_names_for_check_keys`` over the op's own manifest and
    translator, the exclude from the op's tags)."""

    ops: list[CheckOp] = []
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        keys = {
            test: spec.key
            for spec in assets_def.check_specs
            if isinstance(
                test := spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY), str
            )
            and test in held
        }
        if not keys:
            continue
        dbt_manifest, translator, _ = get_manifest_and_translator_from_dbt_assets(
            [assets_def]
        )
        names = {
            test: get_dbt_test_names_for_check_keys(
                translator, dbt_manifest, assets_def, [key]
            )[0]
            for test, key in sorted(keys.items())
        }
        ops.append(
            CheckOp(
                name=assets_def.op.name,
                exclude=str(
                    assets_def.op.tags.get(DAGSTER_DBT_EXCLUDE_METADATA_KEY) or ""
                ),
                names=names,
            )
        )
    return tuple(sorted(ops, key=lambda op: op.name))


def _placed(
    nodes: Mapping[str, Any],
    checks: Mapping[str, dg.AssetCheckKey],
    held: dict[str, dg.AssetCheckKey],
    not_checks: tuple[str, ...],
    cases: tuple[Mapping[str, Any], ...],
    fold: bool,
) -> Placement:
    if exclude_by_tag(list(cases), fold=fold):
        # Only where one of this component's checks carries the tag: with asset
        # checks off (no test a check, so no job can run one) a tagged test
        # stays where dbt runs it, as before.
        reached = any(tag_reaches(nodes[u], fold=fold) for u in checks)
        return Placement(
            held_out=held,
            exclude=TAG_EXCLUDE if reached else (),
            not_checks=not_checks,
            form="tag",
            cases=cases,
        )
    others = [
        node.get("fqn")
        for unique_id, node in nodes.items()
        if node.get("resource_type") == "test" and unique_id not in held
    ]
    selectors: dict[str, str] = {}
    inseparable: list[str] = []
    for unique_id in held:
        node = nodes[unique_id]
        selector = selector_for_test(node.get("fqn"), node.get("name"))
        if any(_selects(selector, fqn) for fqn in others):
            inseparable.append(unique_id)
            _LOG.warning(
                "%s shares its fully qualified name with a test that is not held "
                "out, so no dbt selector can exclude it alone: it runs in each "
                "materialization of its asset",
                unique_id,
            )
            continue
        selectors[unique_id] = selector
    exclude = tuple(sorted(selectors.values()))
    return Placement(
        held_out=held,
        exclude=exclude,
        not_checks=not_checks,
        inseparable=tuple(inseparable),
        form="per_test",
        cases=cases,
    )


#: What each case of :func:`held_out_cases` does in a run where the tag
#: exclude is in force, for the load's log.
_CASE_LOG = {
    "both_cadences": (
        "carries both dex_scheduled and dex_every_run: tag:dex_scheduled "
        "excludes it from each materialization and no job holds it, so it runs "
        "nowhere; drop one of the two tags"
    ),
    "not_a_check": (
        "is not an asset check and carries a held-out tag: the tag excludes it "
        "from each materialization and no job of checks can reach it; drop the "
        "tag"
    ),
    "marker_without_tag": (
        "carries the meta.dex.monitor marker without the dex_monitor tag: no "
        "dbt criterion reaches the marker, so it runs in each materialization; "
        "add the dex_monitor tag"
    ),
    "tag_in_config_only": (
        "carries a held-out tag in config.tags and not in its node tags, which "
        "dbt's tag: method reads, so it runs in each materialization"
    ),
    "tagged_node": (
        "carries a held-out tag, so tag:dex_scheduled tag:dex_monitor would drop "
        "it and its tests from its own materialization: the held-out tests are "
        "excluded by one selector each instead, which dagster-dbt folds into a "
        "YAML selector above 200 resources, where dbt reads each as matching "
        "nothing; a model's tags never reach its tests, so remove the tag"
    ),
    "tagged_parent": (
        "carries a held-out tag and a test this component runs reads it, so "
        "tag:dex_scheduled tag:dex_monitor would drop that test too: the "
        "held-out tests are excluded by one selector each instead, which fails "
        "above 200 resources; remove the tag"
    ),
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on this platform: it is excluded here though Dex does "
        "not hold it out"
    ),
}


#: The same where no tag exclude is in force: the component kept one selector
#: per held-out test, or excludes nothing (no check carries a held-out tag).
#: The two node kinds only arise there, and read as above.
_CASE_LOG_KEPT = {
    "both_cadences": (
        "carries both dex_scheduled and dex_every_run: dex_every_run keeps it "
        "in each materialization while this component excludes by one selector "
        "per test, but tag:dex_scheduled would leave it running nowhere; drop "
        "one of the two tags"
    ),
    "not_a_check": (
        "is not an asset check and carries a held-out tag: no tag exclude is in "
        "force here, so it runs where dbt runs it, but the tag exclude would "
        "leave it running nowhere; drop the tag"
    ),
    "marker_without_tag": (
        "carries the meta.dex.monitor marker without the dex_monitor tag: its "
        "own selector excludes it while this component excludes by one "
        "selector per test, but no dbt tag criterion reaches the marker; add "
        "the dex_monitor tag"
    ),
    "tag_in_config_only": (
        "carries a held-out tag in config.tags and not in its node tags: its "
        "own selector excludes it while this component excludes by one "
        "selector per test, but dbt's tag: method reads the node tags alone"
    ),
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on this platform: Dex does not hold it out, and no tag "
        "exclude is in force here, so it runs where dbt runs it"
    ),
}


def _log_case(
    case: Mapping[str, Any], fold: bool, *, tag_in_force: bool = True
) -> None:
    """One line at load per case, naming the unique id, as the exclude in
    force reads it (``tag_in_force``: the tag exclude, rather than one
    selector per test or none). A case variant is logged only where dbt
    folds case."""

    kind = str(case.get("kind"))
    if kind == "case_variant" and not fold:
        return
    texts = _CASE_LOG if tag_in_force else {**_CASE_LOG, **_CASE_LOG_KEPT}
    if kind == "case_variant" and case.get("node"):
        # A case-variant node is what keeps the selectors per test.
        texts = _CASE_LOG_NODE
    _LOG.warning("%s %s", case.get("unique_id"), texts.get(kind, kind))


_CASE_LOG_NODE = {
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on this platform, so tag:dex_scheduled tag:dex_monitor "
        "would drop it and its tests: the held-out tests are excluded by one "
        "selector each instead, which fails above 200 resources; remove the tag"
    ),
}


def job_name(job: str, project: str | None) -> str:
    """Dagster's name for the ``jobs:`` entry ``job`` of the dbt project
    ``project``: ``<job>_<project>_<digest>``, the project with each run of
    characters Dagster refuses written as ``_``, and the digest the first eight
    hexadecimal digits of the SHA-256 of ``["<job>","<project>"]`` (compact
    JSON, the names as written). ``<job>_<project>`` alone joins two pairs into
    one name (``audit_daily`` of ``sales`` and ``audit`` of ``daily_sales``),
    and the digest of the pair tells them apart, so two components in one code
    location never build two jobs of one name. No project name leaves the
    entry's name as written."""

    if not project:
        return job
    part = re.sub(r"[^A-Za-z0-9_]+", "_", project)
    pair = json.dumps([job, project], separators=(",", ":"))
    digest = hashlib.sha256(pair.encode("utf-8")).hexdigest()[:8]
    return f"{job}_{part}_{digest}"


def schedule_name(job: str) -> str:
    """The schedule running the Dagster job ``job`` (:func:`job_name`)."""

    return f"{job}_schedule"


@dataclass(frozen=True)
class JobBuilt:
    """One ``jobs:`` entry as the component applied it, for the graph file.

    ``reached`` is each other test the job's ``dbt build`` runs beside its own
    checks (:func:`job_reach`), or ``None`` where dbt could not read the
    selection; the plan names them under the job and prices them (#1887)."""

    job: Job
    checks: tuple[dg.AssetCheckKey, ...]
    tests: tuple[str, ...]
    #: Dagster's name for the job (:func:`job_name`).
    dagster_name: str = ""
    left_out: Mapping[str, int] = field(default_factory=dict)
    definition: Any = None
    schedule: Any = None
    never_fires: bool = False
    reached: tuple[Mapping[str, Any], ...] | None = ()

    @property
    def built(self) -> bool:
        return self.definition is not None

    def record(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.job.name,
            "text": self.job.text,
            "built": self.built,
            "dagster_job": self.dagster_name if self.built else None,
            "schedule": schedule_name(self.dagster_name) if self.built else None,
            "cron": self.job.cron,
            "tz": self.job.tz,
            "tests": list(self.tests),
            "left_out": dict(sorted(self.left_out.items())),
            "never_fires": self.never_fires,
            "reached": (
                None if self.reached is None else [dict(r) for r in self.reached]
            ),
        }
        if not self.built:
            out["reason"] = "reaches_no_check"
        return out


def build_jobs(
    schedule: ScheduleFile,
    manifest: Mapping[str, Any],
    where: Placement,
    *,
    project: Any,
    now: datetime | None = None,
    extra_checks: Mapping[str, Any] | None = None,
) -> list[JobBuilt]:
    """Each ``jobs:`` entry of ``schedule`` as a job of the held-out checks its
    ``select`` reaches, with its schedule. A ``select`` dbt cannot read refuses
    the load, naming the job. ``extra_checks`` adds, by entry name, checks the
    caller defined beside the dbt tests (the Dex component's scheduled verify
    checks, #1728); a job holding only those is built too. Each job also
    carries the other tests its ``dbt build`` runs beside its checks
    (:func:`job_reach`, #1887), logged one line per test."""

    from dagster_dbt.utils import select_unique_ids

    nodes = manifest.get("nodes") or {}
    project_name = (manifest.get("metadata") or {}).get("project_name")
    built: list[JobBuilt] = []
    for job in schedule.jobs:
        name = job_name(job.name, project_name)
        try:
            reached = set(select_unique_ids(job.select, "", "", project, manifest))
        except Exception as error:
            raise ScheduleRefusedError(
                f"{SCHEDULE_FILE}: job {job.name} (line {job.line}): dbt cannot "
                f"read its select ({type(error).__name__})"
            ) from None
        tests = sorted(u for u in reached if u in where.held_out)
        beyond = job_reach(job, tests, where, project, manifest)
        left_out: dict[str, int] = {}
        for unique_id in reached:
            if unique_id in where.held_out:
                continue
            node = (
                nodes.get(unique_id)
                or (manifest.get("unit_tests") or {}).get(unique_id)
                or (manifest.get("sources") or {}).get(unique_id)
            )
            kind = str((node or {}).get("resource_type") or "other")
            if kind in ("test", "unit_test"):
                kind = (
                    "test_not_a_check"
                    if unique_id in where.not_checks
                    else "test_run_by_materialization"
                )
            left_out[kind] = left_out.get(kind, 0) + 1
        never = not fires(job.cron, job.tz, now or datetime.now(UTC))
        if never:
            _LOG.warning(
                "%s: job %s runs on '%s' in %s, which never fires in the coming "
                "year; its schedule is built and never ticks",
                SCHEDULE_FILE,
                job.name,
                job.cron,
                job.tz,
            )
        checks = tuple(where.held_out[u] for u in tests) + tuple(
            (extra_checks or {}).get(job.name) or ()
        )
        if not checks:
            _LOG.warning(
                "%s: job %s reaches no held-out check (select '%s'), so it is not "
                "built: a job of no checks would run nothing on every tick",
                SCHEDULE_FILE,
                job.name,
                job.select,
            )
            built.append(
                JobBuilt(
                    job=job,
                    checks=(),
                    tests=(),
                    dagster_name=name,
                    left_out=left_out,
                    never_fires=never,
                    reached=beyond,
                )
            )
            continue
        try:
            definition = dg.define_asset_job(
                name=name, selection=dg.AssetSelection.checks(*checks)
            )
            trigger = dg.ScheduleDefinition(
                name=schedule_name(name),
                job=definition,
                cron_schedule=job.cron,
                execution_timezone=job.tz,
                default_status=dg.DefaultScheduleStatus.RUNNING,
            )
        except Exception as error:  # Dagster's own name or cron refusal
            raise ScheduleRefusedError(
                f"{SCHEDULE_FILE}: job {job.name} (line {job.line}): Dagster "
                f"refuses it: {error}"
            ) from None
        built.append(
            JobBuilt(
                job=job,
                checks=checks,
                tests=tuple(tests),
                dagster_name=name,
                left_out=left_out,
                definition=definition,
                schedule=trigger,
                never_fires=never,
                reached=beyond,
            )
        )
    return built


def job_reach(
    job: Job,
    tests: list[str],
    where: Placement,
    project: Any,
    manifest: Mapping[str, Any],
) -> tuple[Mapping[str, Any], ...] | None:
    """The other tests the job's ``dbt build`` runs beside its own checks
    (#1887), one record each, logged at load one line per test.

    dagster-dbt runs a job of checks alone as one ``dbt build`` per op, which
    selects each check's test by its name (:class:`CheckOp`) beside the op's
    own ``--exclude``. dbt reads a bare name by its ``fqn`` method, which also
    matches a test or a folder of the same name, and its default eager
    selection adds every test of a model a name reaches. So the selection is
    read once per op with dbt's own ``select_unique_ids``, kept to data tests
    (a unit test is not one), less that op's own checks (#1976): a check of
    the job that another op's build also runs is recorded as that op's, with
    ``own: true``, since each build runs it. ``ops`` names every op whose build
    runs a record, so the plan counts one run for each. ``None`` where dbt
    cannot read it, logged; the plan then reads the reach as unread."""

    from dagster_dbt.utils import select_unique_ids

    own = set(tests)
    nodes = manifest.get("nodes") or {}
    found: dict[str, set[str]] = {}
    for op in where.ops:
        mine = {u for u in tests if u in op.names}
        names = sorted({op.names[u] for u in mine})
        if not names:
            continue
        try:
            selected = select_unique_ids(
                " ".join(names), op.exclude, "", project, manifest
            )
        except Exception as error:
            _LOG.warning(
                "%s: job %s: dbt cannot read the selection its checks run by "
                "(%s), so the other tests it reaches are not recorded",
                SCHEDULE_FILE,
                job.name,
                type(error).__name__,
            )
            return None
        for unique_id in selected:
            node = nodes.get(unique_id) or {}
            if unique_id in mine or node.get("resource_type") != "test":
                continue
            found.setdefault(unique_id, set()).add(op.name)
    records = tuple(
        _reached_record(unique_id, sorted(ops), manifest, own=unique_id in own)
        for unique_id, ops in sorted(found.items())
    )
    for record in records:
        if record.get("own"):
            _LOG.warning(
                "%s: job %s runs its own check %s a second time, in the dbt "
                "build of op(s) %s, whose names reach it as well (dbt matches "
                "a name as a prefix of a test's or a folder's, and adds every "
                "test of a model it reaches); the plan prices each run",
                SCHEDULE_FILE,
                job.name,
                record["unique_id"],
                ", ".join(record["ops"]),
            )
            continue
        _LOG.warning(
            "%s: job %s also runs %s, which the names its checks are selected "
            "by reach (dbt matches a name as a prefix of a test's or a "
            "folder's, and adds every test of a model it reaches), in the dbt "
            "build of op(s) %s; the plan names it and prices each run",
            SCHEDULE_FILE,
            job.name,
            record["unique_id"],
            ", ".join(record["ops"]),
        )
    return records


def _reached_record(
    unique_id: str, ops: list[str], manifest: Mapping[str, Any], *, own: bool = False
) -> dict[str, Any]:
    """A reached test, as the plan reads it: its name, the model it is
    attached to (``<name>.v<N>`` for a version), every relation it reads
    (a node of this project by its label, any other node or source as a
    ``ref()`` or ``source()``), and the ops whose build runs it. ``own`` marks
    one of the job's own checks run again by another op's build (#1976)."""

    nodes = manifest.get("nodes") or {}
    sources = manifest.get("sources") or {}
    project_name = (manifest.get("metadata") or {}).get("project_name")
    node = nodes.get(unique_id) or {}

    def label(parent: Mapping[str, Any]) -> str:
        name = str(parent.get("name"))
        version = parent.get("version")
        return f"{name}.v{version}" if version is not None else name

    reads: list[dict[str, str]] = []
    attached = node.get("attached_node")
    parents = list((node.get("depends_on") or {}).get("nodes") or [])
    if attached in parents:
        parents.remove(attached)
        parents.insert(0, attached)
    for parent_id in parents:
        if parent_id in sources:
            source = sources[parent_id]
            reads.append(
                {
                    "relation": f"source('{source.get('source_name')}', "
                    f"'{source.get('name')}')"
                }
            )
            continue
        parent = nodes.get(parent_id)
        if parent is None or parent.get("resource_type") not in (
            "model",
            "seed",
            "snapshot",
        ):
            continue
        if parent.get("package_name") == project_name:
            reads.append({"model": label(parent)})
        else:
            version = parent.get("version")
            reads.append(
                {
                    "relation": f"ref('{parent.get('package_name')}', "
                    f"'{parent.get('name')}'"
                    + (f", v={version})" if version is not None else ")")
                }
            )
    model = nodes.get(attached) if isinstance(attached, str) else None
    record: dict[str, Any] = {
        "unique_id": unique_id,
        "name": node.get("name"),
        "model": label(model) if model is not None else None,
        "reads": reads,
        "monitor": is_monitor(node),
        "ops": ops,
    }
    if own:
        record["own"] = True
    return record


def materialization_args(context: Any, where: "Placement | None") -> list[str]:
    """The dbt flags a run adds: ``--exclude`` with the held-out tests, where
    the run materializes any asset; ``--resource-type test`` for a run of checks
    alone (a job's), since dagster-dbt selects a test by its bare fully
    qualified name, which dbt also reads as the folder of any model under it
    (#1887)."""

    if not context.selected_asset_keys:
        return ["--resource-type", "test"]
    if where is None or not where.exclude:
        return []
    return ["--exclude", " ".join(where.exclude)]


# ejected: ends
