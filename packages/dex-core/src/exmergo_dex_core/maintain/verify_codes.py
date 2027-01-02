"""``maintain verify``, one result per claim, reduced to codes and counts (#1728).

The Dex Dagster component gives each model's asset a check per claim
(:mod:`~exmergo_dex_core.verify_claims`). This module runs ``maintain verify``
for a batch of those claims on the component's values-free engine, and reduces
what it found to one :class:`VerifyCheckCodes` per claim: the ``dex_verify``
entry each check result carries, versioned as ``dex.dagster.verify`` 2 and
published as ``schemas/dagster-verify.v2.json``.

- **Unmeasured never reads as passed.** A claim is ``passed`` only where verify
  measured it (a record, a compared count, a read relation) and found nothing,
  or nothing but findings the config acknowledges (``reason``: ``acknowledged``);
  ``failed`` where a finding maps to it; ``not_applicable`` where verify's own
  record says there was nothing to judge (an empty input, a deadline not yet
  due); otherwise ``unchecked`` with a ``reason`` code.
- **The budget gate.** The ``materialization`` cadence runs the free classes
  only, and declines every count that would be paid for. The ``scheduled``
  cadence runs the paid classes, on a billed connector only under the committed
  ``budget.ceiling``: with none, every claim is ``unchecked`` with
  ``no_committed_budget`` and nothing opens. A gate refusal (an unreadable
  ledger, a spend over the ceiling) is a code on every claim of the batch. The
  store's ``lock_scope`` is recorded, never a reason to block.
- **No free text, by structure.** Every string field is an enum, a literal, a
  :data:`~.diagnosis_codes.Code` or an :data:`~.diagnosis_codes.Identifier`.
  Counts are copied from a finding only under a name :data:`COUNTS` lists, so a
  minimum, a maximum or a sampled value a finding's ``data`` holds never leaves.
  The full report stays with ``maintain verify``.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterable, Mapping, Sequence
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import Field, TypeAdapter, ValidationError

from ..envelope import Paradigm
from ..verify_claims import VERIFY_CLASS, Cadence, ClaimKind, VerifyClaim
from .diagnosis_codes import Code, Identifier, LockScope
from .observations import Value

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = [
    "COUNTS",
    "SCHEMA",
    "SCHEMA_RESOURCE",
    "VERSION",
    "CheckStatus",
    "FindingCodes",
    "Severity",
    "VerifyCheckCodes",
    "json_schema",
    "schema",
    "verify_codes",
]

SCHEMA: Literal["dex.dagster.verify"] = "dex.dagster.verify"
VERSION: Literal[2] = 2

#: The file the schema ships as, in ``exmergo_dex_core.schemas``.
SCHEMA_RESOURCE = "dagster-verify.v2.json"

#: The command the verify statements are gated, admitted and ledgered under.
COMMAND = "maintain verify"

#: A count: a whole number of rows, keys, columns, entities or seconds.
Count = Annotated[int, Field(ge=0)]
#: A share between 0 and 1.
Ratio = Annotated[float, Field(ge=0.0, le=1.0)]
#: A claim id (:func:`~exmergo_dex_core.transform.claims.claim_id`).
ClaimId = Annotated[str, Field(pattern=r"^[0-9a-f]{16}$")]

_LOG = logging.getLogger(__name__)
_CODE = TypeAdapter(Code)
_IDENTIFIER = TypeAdapter(Identifier)

#: The ``data`` keys a finding's counts are copied from, the only ones. Each is
#: a count of rows, keys, columns, entities or seconds that verify computes
#: from aggregates; anything else a finding carries (an observed minimum or
#: maximum, a threshold, a relation, prose) is left with ``maintain verify``.
COUNTS = frozenset(
    {
        # row population
        "row_count",
        "parent_row_count",
        # grain
        "duplicate_count",
        # parent population
        "output_rows",
        "output_keys",
        "output_null_key_rows",
        "parent_keys",
        "eligible_parent_keys",
        "excluded_by_filters",
        "parents_present",
        "missing_parents",
        "unexpected_keys",
        # population filters and units
        "contradicting_rows",
        "null_rows",
        "non_null_count",
        "out_of_range_rows",
        # date formats
        "mismatched_rows",
        # freshness
        "rows",
        "lag_seconds",
        "max_lag_seconds",
        "stale",
        # not in the future
        "future_rows",
        # raw logs
        "loads",
        "complete_loads",
        "complete_loads_ahead",
        # temporal contracts
        "compared",
        "mismatched_entities",
        # additivity
        "observations",
        # join contract
        "null_key_rows",
        "eligible_rows",
        "matched_rows",
        "unmatched_rows",
        "eligible_keys",
        "matched_keys",
        "unmatched_keys",
        "conversion_failed_rows",
        "conversion_failed_keys",
        "group_rows",
    }
)

#: The ``data`` keys copied as shares between 0 and 1.
RATIOS = frozenset({"coverage", "coverage_rows", "coverage_keys", "orphan_fraction"})

#: Each finding code verify reports, and the claim kind it is about.
CODE_KINDS: Mapping[str, ClaimKind] = {
    "no_relation": ClaimKind.RELATION,
    "column_missing": ClaimKind.COLUMNS,
    "column_undeclared": ClaimKind.COLUMNS,
    "column_type_mismatch": ClaimKind.COLUMNS,
    "row_loss": ClaimKind.ROW_POPULATION,
    "row_fanout": ClaimKind.ROW_POPULATION,
    "join_no_match": ClaimKind.JOINS,
    "join_zero_overlap": ClaimKind.JOINS,
    "join_orphans": ClaimKind.JOINS,
    "join_field_all_null": ClaimKind.JOINS,
    "join_field_newly_null": ClaimKind.JOINS,
    "grain_broken": ClaimKind.GRAIN,
    "range_out_of_bounds": ClaimKind.RANGE,
    "unit_out_of_range": ClaimKind.UNIT,
    "date_format_mismatch": ClaimKind.DATE_FORMAT,
    "additivity_contradicted": ClaimKind.ADDITIVITY,
    "population_contradicted": ClaimKind.POPULATION_FILTER,
    "parent_population_missing": ClaimKind.POPULATION_PARENT,
    "parent_population_unexpected": ClaimKind.POPULATION_PARENT,
    "freshness_exceeded": ClaimKind.FRESHNESS,
    "deadline_missed": ClaimKind.DEADLINE,
    "future_values": ClaimKind.NOT_FUTURE,
    "raw_log_column_missing": ClaimKind.RAW_LOG,
    "raw_log_key_null": ClaimKind.RAW_LOG,
    "raw_log_load_stale": ClaimKind.LOAD_FRESHNESS,
    "temporal_transition_count_mismatch": ClaimKind.HISTORY,
    "temporal_latest_transition_mismatch": ClaimKind.HISTORY,
    "temporal_first_attainment_mismatch": ClaimKind.HISTORY,
    "temporal_population_missing": ClaimKind.HISTORY,
    "temporal_population_unexpected": ClaimKind.HISTORY,
    "temporal_provenance_contradicted": ClaimKind.HISTORY,
}


class CheckStatus(str, Enum):
    """What verify established about one claim.

    ``passed``: measured, and nothing found. ``failed``: a finding is about it.
    ``not_applicable``: verify's own record says there was nothing to judge
    (``reason``: ``empty_input``, ``before_deadline``, ``not_scheduled``,
    ``no_equality_join``, ...). ``unchecked``: not measured, and ``reason`` says
    why; never a pass.
    """

    PASSED = "passed"
    FAILED = "failed"
    NOT_APPLICABLE = "not_applicable"
    UNCHECKED = "unchecked"


class Severity(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class FindingCodes(Value):
    """One finding about the claim: its code, severity, the columns it names and
    its counts."""

    code: Code
    severity: Severity
    columns: tuple[Identifier, ...] = ()
    #: A code the finding states, such as a missed deadline's ``not_today``.
    reason: Code | None = None
    counts: dict[Code, Count] = Field(default_factory=dict)
    ratios: dict[Code, Ratio] = Field(default_factory=dict)


class VerifyCheckCodes(Value):
    """One ``dex_verify`` entry: ``dex.dagster.verify``, version 2."""

    model_config = Value.model_config | {"populate_by_name": True}

    schema_: Literal["dex.dagster.verify"] = Field(default=SCHEMA, alias="schema")
    version: Literal[2] = VERSION
    relation: Identifier | None
    model: Identifier
    claim: ClaimId
    kind: ClaimKind
    cadence: Cadence
    column: Identifier | None = None
    status: CheckStatus
    reason: Code | None = None
    ahead_of_clock_count: int | None = None
    findings: tuple[FindingCodes, ...] = ()
    #: ``None`` where no connector was opened (nothing ran).
    paradigm: Paradigm | None = None
    #: How far the store's spend lock reaches, so how far the cumulative
    #: ceiling bound this run (#1727): recorded, never a reason to block.
    lock_scope: LockScope = "unknown"

    @property
    def passed(self) -> bool:
        """What Dagster records: a pass, or nothing to judge. An unchecked claim
        is never one."""

        return self.status in (CheckStatus.PASSED, CheckStatus.NOT_APPLICABLE)

    @property
    def high(self) -> bool:
        """A ``high`` finding: the check's result is an ``ERROR``, every other a
        ``WARN``. A finding never blocks."""

        return any(f.severity is Severity.HIGH for f in self.findings)

    def metadata(self) -> dict[str, Any]:
        return self.model_dump(mode="json", by_alias=True)


def json_schema() -> dict[str, Any]:
    """The JSON schema of one ``dex_verify`` entry, generated from
    :class:`VerifyCheckCodes`; a test holds the published file to it."""

    generated = VerifyCheckCodes.model_json_schema(by_alias=True, mode="serialization")
    # Readers tolerate added fields and claim kinds. The producer's Value
    # models stay closed, including the values-free measurement allowlists.
    for obj in (generated, generated["$defs"]["FindingCodes"]):
        obj.pop("additionalProperties", None)
    kind = generated["$defs"]["ClaimKind"]
    kind.pop("enum")
    kind["pattern"] = "^[a-z][a-z0-9_]*$"
    # `patternProperties` constrains only the keys that match it: closed, so a
    # key that is no code is refused rather than accepted with any value.
    finding = generated["$defs"]["FindingCodes"]["properties"]
    for name in ("counts", "ratios"):
        finding[name]["additionalProperties"] = False
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://github.com/exmergo/dex/schemas/" + SCHEMA_RESOURCE,
        **generated,
        "title": "dex_verify, dex.dagster.verify version 2",
        "description": (
            "One Dex verify check on a dbt model's asset: the claim it checks, "
            "what maintain verify established about it, and the findings' codes "
            "and counts. Codes, counts and manifest identifiers only: no "
            "warehouse value, no free text."
        ),
    }


def schema(version: int = VERSION) -> dict[str, Any]:
    """The published JSON schema of one ``dex_verify`` entry."""

    import json
    from importlib import resources

    if version not in (1, VERSION):
        raise ValueError(f"Unknown verify schema version {version}")
    text = resources.files("exmergo_dex_core.schemas").joinpath(
        f"dagster-verify.v{version}.json"
    )
    return json.loads(text.read_text(encoding="utf-8"))


# --- running verify ---------------------------------------------------------------


def verify_codes(
    engine: DexEngine,
    claims: Sequence[VerifyClaim],
    *,
    cadence: Cadence,
    artifacts: str | Path | None = None,
) -> list[VerifyCheckCodes]:
    """One entry per claim of ``cadence`` in ``claims``, in their order.

    Runs ``maintain verify`` once, on the claims' models and the classes that
    measure them, inside :func:`~exmergo_dex_core.values_free.reduced_scope`.
    ``artifacts`` is the dbt artifact directory to read (a Dagster run's
    invocation directory): its manifest's compiled SQL and relations are the
    ones judged. Never raises for a claim it could not measure: that claim is
    ``unchecked`` with a code. The engine's connection is closed on return.
    """

    from ..orchestration_observe import _catalog_read_billed, _refusal_code
    from ..storage import lock_scope_of
    from ..transform.artifact_runtime import pinned_artifacts
    from ..values_free import reduced_scope, require_allowed
    from .commands import verify

    # A call that returns early billed nothing, and must not answer
    # `engine.settled_spend()` with what the command before it did, held in the
    # figure kept or in the connection's own gate.
    try:
        engine.close()
    except Exception as exc:
        _LOG.warning(
            "verify_codes: settling the earlier command failed (%s)", type(exc).__name__
        )
    engine._last_spend = None
    chosen = [claim for claim in claims if claim.cadence is cadence]
    if not chosen:
        return []
    paradigm = engine.paradigm
    scope = lock_scope_of(engine.store)
    common: dict[str, Any] = {
        "paradigm": paradigm,
        "lock_scope": scope.value if scope is not None else "unknown",
    }
    billed = paradigm is not None and paradigm is not Paradigm.FREE_LOCAL
    committed = engine.config.budget.ceiling

    def all_unchecked(reason: str) -> list[VerifyCheckCodes]:
        return [
            _entry(claim, CheckStatus.UNCHECKED, reason, (), common) for claim in chosen
        ]

    if cadence is Cadence.SCHEDULED and billed and committed is None:
        # Nothing opens: nobody is present to choose a budget, and the
        # committed ceiling is what admits a paid class at all.
        return all_unchecked("no_committed_budget")
    if billed and _catalog_read_billed(engine):
        # Opening and listing wakes a billed workgroup before anything is
        # admitted, so even the free classes are not free there.
        return all_unchecked("metadata_read_billed")

    classes = frozenset(VERIFY_CLASS[claim.kind] for claim in chosen)
    models = sorted({claim.model for claim in chosen})
    by_model: dict[str, set[str]] = {}
    for claim in chosen:
        by_model.setdefault(claim.model.lower(), set()).add(VERIFY_CLASS[claim.kind])
    evidence: dict[str, Any] = {}
    held_budget = engine.budget
    result = None
    failure: str | None = None
    try:
        if cadence is Cadence.SCHEDULED and billed and committed is not None:
            engine.budget = (
                committed if held_budget is None else min(held_budget, committed)
            )
        pin = (
            pinned_artifacts(artifacts)
            if artifacts is not None
            else contextlib.nullcontext()
        )
        with reduced_scope("verify_codes"), pin:
            require_allowed(engine.result_mode, COMMAND)
            result = verify(
                engine,
                models,
                classes=classes,
                evidence=evidence,
                decline_paid=cadence is Cadence.MATERIALIZATION,
                classes_by_model={m: frozenset(c) for m, c in by_model.items()},
            )
            evidence["compiled"] = _compiled_models(engine)
            evidence["claims"] = _current_claims(engine)
    except Exception as exc:
        failure = _refusal_code(exc)
    finally:
        engine.budget = held_budget
        try:
            # Kept past the close, so a caller that bounds its own spend reads what
            # this call billed from `engine.settled_spend()` (#2112).
            try:
                engine._last_spend = engine.settled_spend()
            finally:
                engine.close()
        except Exception as exc:
            _LOG.warning(
                "verify_codes: settling the checks' spend failed (%s); the "
                "results stand",
                type(exc).__name__,
            )
    if failure is not None or result is None:
        return all_unchecked(failure or "unexpected_error")
    evidence["relations"] = {
        **{m.lower(): r for m, r in result.model_relations.items()},
        **{r["log"].lower(): r["relation"] for r in result.declared_logs or ()},
    }
    current = evidence.get("claims")
    entries = [
        _entry(claim, CheckStatus.UNCHECKED, "claim_changed", (), common)
        # The manifest judged no longer states this claim: a newer invocation
        # changed the declaration, so its verdict would be another claim's.
        if current is not None and claim.claim not in current
        else _judge(claim, result, evidence, cadence, common)
        for claim in chosen
    ]
    offered = _offered_reason(result.pending_offer)
    if offered != "scan_offered":
        # The gate asked a question nobody in a run may answer: the scans it
        # priced stayed unread for that reason, not because they cost too much.
        entries = [
            entry.model_copy(update={"reason": offered})
            if entry.status is CheckStatus.UNCHECKED and entry.reason == "scan_offered"
            else entry
            for entry in entries
        ]
    return entries


def _offered_reason(offer: Any) -> str:
    """Why verify offered its scans rather than running them: the one-time
    session-ceiling ask (``session_ceiling_undecided``), which only a person
    answers and an orchestrated run never does, else ``scan_offered``."""

    data = getattr(offer, "data", None)
    if isinstance(data, Mapping) and data.get("suggested_session_ceiling") is not None:
        return "session_ceiling_undecided"
    return "scan_offered"


# --- judging one claim ------------------------------------------------------------


def _judge(
    claim: VerifyClaim,
    result: Any,
    evidence: Mapping[str, Any],
    cadence: Cadence,
    common: Mapping[str, Any],
) -> VerifyCheckCodes:
    relation = evidence["relations"].get(claim.model.lower())
    findings = [f for f in result.findings if _about(f, claim)]
    if findings:
        return _entry(
            claim,
            CheckStatus.FAILED,
            None,
            tuple(_finding_codes(f) for f in findings),
            common,
            relation,
        )
    status, reason = _measured(claim, result, evidence, cadence)
    accepted = [a.finding for a in result.acknowledged if _about(a.finding, claim)]
    if accepted and status is CheckStatus.PASSED:
        # Measured in full, and all it found is acknowledged (#646): a pass that
        # says so and keeps the counts, so it never reads as a clean one.
        return _entry(
            claim,
            status,
            "acknowledged",
            tuple(_finding_codes(f) for f in accepted),
            common,
            relation,
        )
    if status is CheckStatus.PASSED and claim.kind in (
        ClaimKind.FRESHNESS,
        ClaimKind.DEADLINE,
    ):
        check = "deadline" if claim.kind is ClaimKind.DEADLINE else "max_lag"
        future_count = sum(
            int(r.get("ahead_of_clock_count") or 0)
            for r in result.freshness or ()
            if str(r.get("model") or "").lower() == claim.model.lower()
            and str(r.get("column") or "").lower() == (claim.column or "").lower()
            and r.get("check") == check
            and r.get("status") == "satisfied"
        )
        if future_count:
            return _entry(
                claim,
                status,
                "ahead_of_clock",
                (),
                common,
                relation,
                ahead_of_clock_count=future_count,
            )
    return _entry(claim, status, reason, (), common, relation)


def _about(finding: Any, claim: VerifyClaim) -> bool:
    """Whether ``finding`` is about ``claim``: the same model, a code of the
    claim's kind, and for a column-level claim the same column."""

    if CODE_KINDS.get(finding.code) is not claim.kind:
        return False
    if (finding.identifier or "").lower() != claim.model.lower():
        return False
    if claim.column is not None and (finding.column or "").lower() != (
        claim.column.lower()
    ):
        return False
    if claim.side is not None and isinstance(finding.data, Mapping):
        # A filter stating both lists is two claims, and two filters on one
        # column two more: the finding names its list, compared as a digest.
        from ..verify_claims import values_digest

        if values_digest(finding.data.get(claim.side)) != claim.values:
            return False
    return True


def _measured(
    claim: VerifyClaim, result: Any, evidence: Mapping[str, Any], cadence: Cadence
) -> tuple[CheckStatus, str | None]:
    """With no finding about it: whether verify measured the claim, as a status
    and a reason code."""

    model = claim.model.lower()
    column = (claim.column or "").lower()
    kind = claim.kind
    if kind is ClaimKind.RELATION:
        if model in evidence.get("ambiguous", ()):
            return CheckStatus.UNCHECKED, "ambiguous"
        if model not in evidence["relations"]:
            return CheckStatus.UNCHECKED, "no_relation_declared"
        if evidence["relations"][model] is not None:
            return CheckStatus.PASSED, None
        return CheckStatus.UNCHECKED, "outside_allowlist"
    if kind is ClaimKind.COLUMNS:
        checked = {m.lower() for m in evidence.get("columns_checked") or ()}
        if model in checked:
            return CheckStatus.PASSED, None
        unchecked = {
            m.lower(): r for m, r in (evidence.get("columns_unchecked") or {}).items()
        }
        return CheckStatus.UNCHECKED, _code(unchecked.get(model), "not_measured")
    if kind is ClaimKind.ROW_POPULATION:
        statuses = {
            m.lower(): s for m, s in (evidence.get("rows_status") or {}).items()
        }
        skipped = {
            m.lower(): r for m, r in (evidence.get("rows_skipped") or {}).items()
        }
        if model in statuses:
            status, reason = statuses[model]
            if status == "measured":
                return CheckStatus.PASSED, None
            if status == "not_applicable":
                return CheckStatus.NOT_APPLICABLE, reason
            if reason == "scan_offered" and cadence is Cadence.MATERIALIZATION:
                # Declined, not offered: a free check reads catalog counts only.
                reason = "no_catalog_count"
            return CheckStatus.UNCHECKED, _code(reason, "not_measured")
        if skipped.get(model) in ("generated_rows", "anchored_parent"):
            return CheckStatus.NOT_APPLICABLE, skipped[model]
        return CheckStatus.UNCHECKED, _code(skipped.get(model), "not_measured")
    if kind is ClaimKind.JOINS:
        records = [
            r
            for r in result.join_coverage or ()
            if str(r.get("model") or "").lower() == model
        ]
        if result.join_coverage is None:
            return CheckStatus.UNCHECKED, "not_measured"
        compiled = evidence.get("compiled")
        if not records and compiled is not None and model not in compiled:
            # No compiled SQL to read joins from is not a model writing none.
            return CheckStatus.UNCHECKED, "not_compiled"
        if not records:
            return CheckStatus.NOT_APPLICABLE, "no_equality_join"
        return _from_records(records)
    if kind is ClaimKind.GRAIN:
        records = [
            r
            for r in result.grain_coverage or ()
            if str(r.get("model") or "").lower() == model
            and r.get("source") == "declaration"
        ]
        grain_statuses = {r.get("status") for r in records}
        if "proven" in grain_statuses:
            return CheckStatus.PASSED, None
        if "not_applicable" in grain_statuses:
            return CheckStatus.NOT_APPLICABLE, "empty_input"
        reasons = [r.get("reason") for r in records if r.get("reason")]
        return CheckStatus.UNCHECKED, _code(
            reasons[0] if reasons else None, "not_measured"
        )
    if kind in (
        ClaimKind.RANGE,
        ClaimKind.UNIT,
        ClaimKind.DATE_FORMAT,
        ClaimKind.ADDITIVITY,
        ClaimKind.POPULATION_FILTER,
    ):
        fact_class = VERIFY_CLASS[kind]
        measured = {
            (m.lower(), c, col) for m, c, col in evidence.get("facts_measured") or ()
        }
        if (model, fact_class, column) in measured:
            return CheckStatus.PASSED, None
        empty = {m.lower() for m in evidence.get("facts_empty") or ()}
        if model in empty and kind is not ClaimKind.ADDITIVITY:
            return CheckStatus.NOT_APPLICABLE, "empty_input"
        return CheckStatus.UNCHECKED, _suppressed_code(result, fact_class)
    if kind is ClaimKind.POPULATION_PARENT:
        records = [
            r
            for r in result.parent_population or ()
            if str(r.get("model") or "").lower() == model
        ]
        return _from_records(records)
    if kind is ClaimKind.HISTORY:
        records = [
            r
            for r in result.temporal_contracts or ()
            if str(r.get("model") or "").lower() == model
        ]
        return _from_records(records)
    if kind in (ClaimKind.RAW_LOG, ClaimKind.LOAD_FRESHNESS):
        return _from_records(
            r[kind.value]
            for r in result.declared_logs or ()
            if r["log"].lower() == model and kind.value in r
        )
    if kind is ClaimKind.NOT_FUTURE:
        records = [
            r
            for r in result.not_future or ()
            if str(r.get("model") or "").lower() == model
            and str(r.get("column") or "").lower() == column
        ]
        return _from_records(records)
    # freshness and deadline
    check = "deadline" if kind is ClaimKind.DEADLINE else "max_lag"
    records = [
        r
        for r in result.freshness or ()
        if str(r.get("model") or "").lower() == model
        and str(r.get("column") or "").lower() == column
        and r.get("check") == check
    ]
    return _from_records(records)


def _current_claims(engine: DexEngine) -> set[str] | None:
    """The claim ids the judged manifest states, or ``None`` where it cannot
    be read."""

    from ..verify_claims import raw_log_claims, verify_claims
    from .verify import _manifest_document

    try:
        document = _manifest_document(Path(engine.project_dir()))
    except Exception:
        return None
    if document is None:
        return None
    return {
        claim.claim for claim in (*verify_claims(document), *raw_log_claims(document))
    }


def _compiled_models(engine: DexEngine) -> set[str] | None:
    """The lowered labels of the models the judged manifest holds compiled SQL
    for, or ``None`` where it cannot be read."""

    from ..node_ids import manifest_node_label
    from .verify import _manifest_nodes

    try:
        nodes = _manifest_nodes(Path(engine.project_dir())) or {}
    except Exception:
        return None
    return {
        manifest_node_label(unique_id, node).lower()
        for unique_id, node in nodes.items()
        if isinstance(node, dict)
        and isinstance(node.get("compiled_code"), str)
        and node["compiled_code"].strip()
    }


def _from_records(
    records: Iterable[Mapping[str, Any]],
) -> tuple[CheckStatus, str | None]:
    """A claim's status from verify's own records of it: any unchecked one
    leaves it unchecked, a satisfied set passes, and records that judged
    nothing are not applicable."""

    records = list(records)
    if not records:
        return CheckStatus.UNCHECKED, "not_measured"
    statuses = [str(r.get("status") or "") for r in records]
    for record, status in zip(records, statuses, strict=True):
        if status not in (
            "satisfied",
            "acknowledged",
            "not_applicable",
            "contradicted",
        ):
            return CheckStatus.UNCHECKED, _code(
                record.get("reason_code") or record.get("reason"), "not_measured"
            )
    if "contradicted" in statuses:
        # A contradicted record whose finding did not map (a code this module
        # does not know) is still not a pass.
        return CheckStatus.UNCHECKED, "unmapped_finding"
    if all(status == "not_applicable" for status in statuses):
        record = records[0]
        return CheckStatus.NOT_APPLICABLE, _code(
            record.get("reason_code") or record.get("reason"), "empty_input"
        )
    return CheckStatus.PASSED, None


def _suppressed_code(result: Any, finding_class: str) -> str:
    reason = (result.suppressed or {}).get(finding_class)
    if reason == "not_selected":
        return "not_selected"
    if isinstance(reason, str) and "scan" in reason and "offered" in reason:
        return "scan_offered"
    return "not_measured"


def _code(value: Any, default: str) -> str:
    try:
        return _CODE.validate_python(value)
    except ValidationError:
        return default


def _identifier(value: Any) -> str | None:
    try:
        return _IDENTIFIER.validate_python(value)
    except ValidationError:
        return None


def _finding_codes(finding: Any) -> FindingCodes:
    data = finding.data if isinstance(finding.data, Mapping) else {}
    counts: dict[str, int] = {}
    ratios: dict[str, float] = {}
    for key, value in _flatten(data):
        if isinstance(value, bool):
            continue
        if key in COUNTS and isinstance(value, int) and value >= 0:
            counts[key] = value
        elif key in RATIOS and isinstance(value, int | float) and 0 <= value <= 1:
            ratios[key] = float(value)
    columns: list[str] = []
    named = [finding.column, *(data.get("columns") or ())]
    named.extend(
        mismatch.get("column")
        for mismatch in data.get("mismatches") or ()
        if isinstance(mismatch, Mapping)
    )
    for name in named:
        identifier = _identifier(name) if isinstance(name, str) else None
        if identifier is not None and identifier not in columns:
            columns.append(identifier)
    severity = (
        finding.severity if finding.severity in ("high", "medium", "low") else "medium"
    )
    reason = data.get("reason")
    return FindingCodes(
        code=_code(finding.code, "unmapped"),
        severity=Severity(severity),
        columns=tuple(columns),
        reason=_code(reason, "unmapped") if isinstance(reason, str) else None,
        counts=counts,
        ratios=ratios,
    )


def _flatten(data: Mapping[str, Any]) -> Iterable[tuple[str, Any]]:
    """``data``'s top-level items, and one level of a nested mapping (a join's
    ``coverage``), by their own keys."""

    for key, value in data.items():
        if isinstance(value, Mapping):
            for inner_key, inner in value.items():
                yield str(inner_key), inner
        else:
            yield str(key), value


def _entry(
    claim: VerifyClaim,
    status: CheckStatus,
    reason: str | None,
    findings: tuple[FindingCodes, ...],
    common: Mapping[str, Any],
    relation: str | None = None,
    ahead_of_clock_count: int | None = None,
) -> VerifyCheckCodes:
    if status in (CheckStatus.UNCHECKED, CheckStatus.NOT_APPLICABLE):
        relation = None
    elif relation is None:
        reason = reason or "no_relation"
    elif _identifier(relation) is None:
        relation = None
        reason = "invalid_identifier"
    if status is CheckStatus.PASSED and relation is None:
        status = CheckStatus.UNCHECKED
    return VerifyCheckCodes(
        relation=relation,
        model=_identifier(claim.model) or "unmapped",
        claim=claim.claim,
        kind=claim.kind,
        cadence=claim.cadence,
        column=_identifier(claim.column) if claim.column else None,
        status=status,
        reason=reason,
        ahead_of_clock_count=ahead_of_clock_count,
        findings=findings,
        **common,
    )
