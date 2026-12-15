"""Dex verify as non-blocking asset checks on each dbt model (#1728).

The component gives each model's asset one check per claim
:func:`~exmergo_dex_core.verify_claims.verify_claims` reads from the manifest,
in two ``multi_asset_check`` definitions:

- ``dex_verify_<dbt project>``, the free classes (the relation exists, the
  column contract against ``schema.yml``, the catalog row count against the
  model's parent). It carries no automation condition, so Dagster runs it in
  every run that materializes its assets, after them.
- ``dex_verify_scheduled_<dbt project>``, the paid classes (declared facts,
  join coverage, the declared grain). It joins the ``dex_scheduled_checks``
  job (#1725) and runs there, on ``orchestration.scheduled_checks_cron``. A
  run that materializes an asset selects it too (a check rides along with its
  asset), and gets no result from it, as a held-out dbt test gets none: a
  busy deployment never has every materializing worker spending at once.

Each check is named ``dex_<kind>[_<column>]_<claim>``, the claim's first eight
hexadecimal digits, and carries the claim id in its spec's metadata, so its
identity is the claim's: moving a model's file or prefixing its asset keeps
it, and changing the declared fact starts a new check. Every check is
non-blocking: a finding never fails a run or stops a child.

A result carries exactly one metadata entry, ``dex_verify``
(:class:`~exmergo_dex_core.maintain.verify_codes.VerifyCheckCodes`): codes,
counts and manifest identifiers, no description and no free text. A claim Dex
could not measure is a failed ``WARN`` result with ``status: unchecked`` and its
reason, never a pass; a ``high`` finding is an ``ERROR``, every other a
``WARN``.

What each check reads is the dbt artifact directory of the run that built the
model: in a materializing run, the directory its own dbt invocation wrote; in
the scheduled job, which runs no dbt, the newest one the component's project
holds, else the manifest the component loaded.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import dagster as dg

from ..verify_claims import Cadence, VerifyClaim

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = [
    "CADENCE_KEY",
    "CLAIM_KEY",
    "KIND_KEY",
    "METADATA_KEY",
    "PlacedClaim",
    "check_name",
    "definition_name",
    "place",
    "verify_checks",
]

#: The metadata key a result's entry is written under.
METADATA_KEY = "dex_verify"
#: The spec's own metadata: the claim it checks, its kind and its cadence.
CLAIM_KEY = "dex/claim"
KIND_KEY = "dex/kind"
CADENCE_KEY = "dex/cadence"

_BASES = {
    Cadence.MATERIALIZATION: "dex_verify",
    Cadence.SCHEDULED: "dex_verify_scheduled",
}
_NOT_NAME = re.compile(r"[^A-Za-z0-9_]+")
#: Every Dex verify check is non-blocking: a finding never fails a run or
#: stops a child. A test flips it to show the rule is what lets the child run.
BLOCKING = False

#: How much of a column a check's name carries; the claim makes it unique.
_COLUMN_CHARS = 40

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class PlacedClaim:
    """A claim and the check key it is checked under."""

    claim: VerifyClaim
    key: dg.AssetCheckKey


def check_name(claim: VerifyClaim) -> str:
    """``dex_<kind>[_<column>]_<claim[:8]>``: Dagster's name characters only,
    the claim always last, so two claims never share a name on one asset."""

    parts = ["dex", claim.kind.value]
    if claim.column:
        column = _NOT_NAME.sub("_", claim.column).strip("_")[:_COLUMN_CHARS]
        if column:
            parts.append(column)
    if claim.side:
        parts.append(claim.side)
    parts.append(claim.claim[:8])
    return "_".join(parts)


def definition_name(cadence: Cadence, project: str | None) -> str:
    """The check definition's name for ``project``, named as the sensors are, so
    two components in one code location never share one."""

    base = _BASES[cadence]
    if not project:
        return base
    if re.fullmatch(r"[A-Za-z0-9_]+", project):
        return f"{base}_{project}"
    part = _NOT_NAME.sub("_", project)
    digest = hashlib.sha256(project.encode("utf-8")).hexdigest()[:8]
    return f"{base}_{part}_{digest}"


def place(
    claims: Sequence[VerifyClaim], keys: Mapping[str, dg.AssetKey]
) -> list[PlacedClaim]:
    """Each claim on its model's asset key; a claim whose model has no asset
    (``keys`` maps a ``unique_id`` to its key) is left out and logged."""

    placed: list[PlacedClaim] = []
    missing: set[str] = set()
    for claim in claims:
        asset = keys.get(claim.unique_id)
        if asset is None:
            missing.add(claim.model)
            continue
        placed.append(
            PlacedClaim(claim=claim, key=dg.AssetCheckKey(asset, check_name(claim)))
        )
    if missing:
        _LOG.warning(
            "%d model(s) with Dex verify claims have no asset, so their claims "
            "get no check: %s",
            len(missing),
            ", ".join(sorted(missing)),
        )
    return placed


#: Where a cadence's checks read their dbt artifacts, for one run: a directory,
#: or ``None`` for the engine's own choice (the project's newest).
ArtifactsFor = Callable[[Any, Cadence], "Path | None"]


def verify_checks(
    placed: Sequence[PlacedClaim],
    engine: Callable[[], DexEngine],
    *,
    project: str | None,
    artifacts: ArtifactsFor,
) -> dict[Cadence, dg.AssetChecksDefinition]:
    """The check definitions, one per cadence that holds a claim."""

    built: dict[Cadence, dg.AssetChecksDefinition] = {}
    for cadence in Cadence:
        mine = [p for p in placed if p.claim.cadence is cadence]
        if mine:
            built[cadence] = _definition(
                mine, engine, cadence, definition_name(cadence, project), artifacts
            )
    return built


def _definition(
    placed: Sequence[PlacedClaim],
    engine: Callable[[], DexEngine],
    cadence: Cadence,
    name: str,
    artifacts: ArtifactsFor,
) -> dg.AssetChecksDefinition:
    specs = [
        dg.AssetCheckSpec(
            p.key.name,
            asset=p.key.asset_key,
            blocking=BLOCKING,
            description=_DESCRIPTIONS[cadence],
            metadata={
                CLAIM_KEY: p.claim.claim,
                KIND_KEY: p.claim.kind.value,
                CADENCE_KEY: cadence.value,
            },
        )
        for p in placed
    ]
    by_key = {p.key: p for p in placed}

    # `context` unannotated: under postponed annotations Dagster would read a
    # string and refuse it.
    def _check(context) -> Iterator[dg.AssetCheckResult]:
        selected = [
            by_key[k]
            for k in sorted(
                (k for k in context.selected_asset_check_keys if k in by_key),
                key=lambda k: (k.asset_key.to_user_string(), k.name),
            )
        ]
        if not selected:
            return
        if cadence is Cadence.SCHEDULED and _materializes(context):
            context.log.info(
                "%d Dex verify check(s) run on a schedule, not in a run that "
                "materializes: no result in this run",
                len(selected),
            )
            return
        directory = artifacts(context, cadence)
        entries = engine().verify_codes(
            [p.claim for p in selected], cadence=cadence, artifacts=directory
        )
        for p, entry in zip(selected, entries, strict=True):
            yield dg.AssetCheckResult(
                asset_key=p.key.asset_key,
                check_name=p.key.name,
                passed=entry.passed,
                severity=(
                    dg.AssetCheckSeverity.ERROR
                    if entry.high
                    else dg.AssetCheckSeverity.WARN
                ),
                metadata={METADATA_KEY: dg.MetadataValue.json(entry.metadata())},
            )

    definition: dg.AssetChecksDefinition = dg.multi_asset_check(
        specs=specs, name=name, can_subset=True
    )(_check)
    return definition


_DESCRIPTIONS = {
    Cadence.MATERIALIZATION: (
        "A Dex verify claim, checked after each materialization from metadata."
    ),
    Cadence.SCHEDULED: (
        "A Dex verify claim, checked in the scheduled-checks job under the "
        "committed budget."
    ),
}


def _materializes(context: Any) -> bool:
    """Whether this run materializes any asset: a check of the scheduled job
    runs in a job of checks alone."""

    try:
        return bool(context.job_def.asset_layer.selected_asset_keys)
    except Exception:
        # Unknown: never spend where the run may be a materialization.
        return True


def invocation_directory(target: Path, run_id: str | None) -> Path | None:
    """The newest dbt artifact directory under ``target`` holding a
    ``run_results.json``: of the run ``run_id`` (dagster-dbt names each
    invocation's ``<op>-<run id's first 7>-<uuid>``) where one is given, else of
    any run."""

    marker = f"-{run_id[:7]}-" if run_id else None
    found: list[tuple[float, Path]] = []
    try:
        if not target.is_dir():
            return None
        children = list(target.iterdir())
    except OSError:
        # A folder the worker cannot list: no directory found, so the check
        # reads the manifest the component loaded, never a raised step.
        return None
    for child in children:
        try:
            if not child.is_dir() or (marker and marker not in child.name):
                continue
            results = child / "run_results.json"
            if results.is_file() and (child / "manifest.json").is_file():
                found.append((results.stat().st_mtime, child))
        except OSError:
            continue
    return max(found)[1] if found else None
