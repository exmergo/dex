"""A diagnosis reduced to codes, counts and manifest identifiers (#1730).

``maintain diagnose`` answers in prose: each candidate's ``detail``, its
``evidence``, the ``command`` and ``purpose`` of each repair step. That is right
for a person or an agent reading the envelope, and wrong for anything written
where more people can read it than can read the warehouse, such as Dagster's
asset metadata. This module is the one projection from a :class:`DiagnoseResult`
to :class:`DiagnosisCodes`, the ``dex_diagnosis`` entry the Dagster diagnosis
sensor writes, versioned as ``dex.dagster.diagnosis`` 1 and published as
``schemas/dagster-diagnosis.v1.json``.

**No free text, by structure.** Every string field is an enum, a literal, a
:data:`Code` (a lower-case token) or an :data:`Identifier` (a dbt ``unique_id``,
a relation, a column, a package or a run id, in a charset that admits no space
and no quote). A value the projection cannot place in one of those is dropped:
a candidate whose kind, finding or reason is not a code keeps its place with
``reason: unmapped``; a relation or column that is not an identifier is left
out and counted. The full answer stays with ``maintain diagnose``, which
rebuilds it on demand.

What is dropped, always: ``detail``, ``evidence``, every step's ``command`` and
``purpose``, notes, warnings, the snapshot bounds, the unseen windows and
``semantic_readers``.

Pure: no Dagster import, no connection, no file read.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from enum import Enum
from typing import Annotated, Any, Literal

from pydantic import Field, TypeAdapter, ValidationError

from ..envelope import Paradigm
from ..errors import DexError
from .observations import Value

SCHEMA: Literal["dex.dagster.diagnosis"] = "dex.dagster.diagnosis"
VERSION: Literal[1] = 1

#: A code: a lower-case token, as every Dex reason, finding and kind is spelled.
CODE_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"

#: An identifier: a dbt ``unique_id`` (``test.shop.unique_x.3249b83c15``), a
#: relation (``dex_demo.main.order_items``), a column, a package
#: (``dbt-labs/dbt_utils``) or a run id. No space, no quote, no comma, no
#: bracket: a charset a sentence or a sampled value does not fit in.
IDENTIFIER_PATTERN = r"^[A-Za-z0-9_][A-Za-z0-9_.$/@:\-]{0,511}$"

Code = Annotated[str, Field(pattern=CODE_PATTERN)]
Identifier = Annotated[str, Field(pattern=IDENTIFIER_PATTERN)]

_CODE = TypeAdapter(Code)
_IDENTIFIER = TypeAdapter(Identifier)

#: Written where a code the projection reads is not a code.
UNMAPPED = "unmapped"


class Owner(str, Enum):
    """Who owns a cause, as :data:`~.diagnosis.Owner` names it."""

    LOADER = "loader"
    SEED = "seed"
    PROJECT = "project"
    PACKAGE = "package"
    SCHEDULE = "schedule"


class CandidateStatus(str, Enum):
    CONFIRMED = "confirmed"
    RULED_OUT = "ruled_out"
    NOT_CHECKED = "not_checked"


class Verdict(str, Enum):
    CAUSE = "cause"
    SEVERAL = "several"
    NO_CAUSE = "no_cause"


class CheckCode(str, Enum):
    """The existing check that answered a candidate, as a code.

    ``maintain diagnose`` names each check in words (``maintain check: grain
    axis``); :data:`CHECKS` maps each spelling to one of these.
    """

    GRAIN_AXIS = "grain_axis"
    SCHEMA_AXIS = "schema_axis"
    VERIFY = "verify"
    PACKAGE_LOCK = "package_lock"
    SEED_HASH = "seed_hash"
    BUILD_ORDER = "build_order"
    CAPTURE_TIME = "capture_time"
    ONSET_COMMITS = "onset_commits"


class Status(str, Enum):
    """Whether the entry carries a diagnosis.

    ``diagnosed``: the incident was diagnosed (its ``verdict`` says how far).
    ``unchecked``: nothing was diagnosed, and ``reason`` says why (no committed
    budget, an unreadable ledger). ``not_diagnosed``: the incident read found
    nothing to diagnose for this failure (``reason``: ``not_open``,
    ``no_onset``, ``not_found``). ``refused``: the diagnosis was refused
    (``reason``: a cost or a configuration refusal, as a code).
    """

    DIAGNOSED = "diagnosed"
    UNCHECKED = "unchecked"
    NOT_DIAGNOSED = "not_diagnosed"
    REFUSED = "refused"


LockScope = Literal["none", "process", "host", "shared", "unknown"]

#: Each check ``maintain diagnose`` names, by its words, as a code.
CHECKS: Mapping[str, CheckCode] = {
    "maintain check: grain axis": CheckCode.GRAIN_AXIS,
    "maintain check: schema axis": CheckCode.SCHEMA_AXIS,
    "maintain verify": CheckCode.VERIFY,
    "package-lock.yml at the bounding commits": CheckCode.PACKAGE_LOCK,
    "seed file hash at the bounding commits": CheckCode.SEED_HASH,
    "dbt_run_results: build order at the bounding runs": CheckCode.BUILD_ORDER,
    "source capture time against the bounding runs' starts": CheckCode.CAPTURE_TIME,
    "onset.commits": CheckCode.ONSET_COMMITS,
}


class CandidateCodes(Value):
    """One candidate cause: who owns it, what it is, and what its check said."""

    owner: Owner
    kind: Code
    status: CandidateStatus
    check: CheckCode | None = None
    finding: Code | None = None
    reason: Code | None = None
    relation: Identifier | None = None
    columns: tuple[Identifier, ...] = ()


class StepCodes(Value):
    """One repair step, as a code and the identifiers it names. The command a
    person would run is rebuilt by ``maintain diagnose``."""

    code: Code
    relation: Identifier | None = None
    model: Identifier | None = None
    parent: Identifier | None = None
    models: tuple[Identifier, ...] = ()
    packages: tuple[Identifier, ...] = ()


class SpendCodes(Value):
    """How the diagnosis ran against the cost guard.

    ``offered`` is true where some checks did not fit the per-command ceiling
    and were left as the offer (their candidates read ``scan_offered``).
    ``lock_scope`` is how far the store's spend lock reaches, so how far the
    cumulative ceiling bound this run (#1727); recorded, never a reason to
    block.
    """

    #: ``None`` where no connector was opened (nothing ran).
    paradigm: Paradigm | None = None
    offered: bool = False
    lock_scope: LockScope = "unknown"


class IncidentRef(Value):
    """Which incident the entry is about.

    ``id`` is stable for one incident: a hash of the subject (the test's claim,
    else its ``unique_id``) and the first run that observed it failing, so a
    later run where the test still fails is the same incident and a failure
    after a pass is a new one.
    """

    id: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    subject_kind: Literal["claim", "unique_id"]
    subject: Identifier
    tests: tuple[Identifier, ...] = ()
    first_run: Identifier


class DiagnosisCodes(Value):
    """One ``dex_diagnosis`` entry: ``dex.dagster.diagnosis``, version 1."""

    model_config = Value.model_config | {"populate_by_name": True}

    schema_: Literal["dex.dagster.diagnosis"] = Field(default=SCHEMA, alias="schema")
    version: Literal[1] = VERSION
    incident: IncidentRef
    status: Status
    reason: Code | None = None
    verdict: Verdict | None = None
    causes: tuple[CandidateCodes, ...] = ()
    ruled_out: tuple[CandidateCodes, ...] = ()
    not_checked: tuple[CandidateCodes, ...] = ()
    next_steps: tuple[StepCodes, ...] = ()
    #: The last run that observed the test passing, ``unknown`` where none
    #: precedes the failure, and the first that observed it failing.
    after_run: Identifier | Literal["unknown"] | None = None
    through_run: Identifier | None = None
    unobserved_runs: int = Field(default=0, ge=0)
    missed_runs: int = Field(default=0, ge=0)
    #: Relations, columns and step identifiers left out because they are not
    #: identifiers (a quoted name with a space).
    elided: int = Field(default=0, ge=0)
    spend: SpendCodes

    def metadata(self) -> dict[str, Any]:
        """The entry as JSON, keyed as the published schema keys it."""

        return self.model_dump(mode="json", by_alias=True)


class Undiagnosed(Value):
    """An incident the read found and did not diagnose, and why
    (``not_open``, ``no_onset``)."""

    subject: Identifier
    reason: Code


class DiagnoseCodesResult(Value):
    """What :func:`~.diagnose.diagnose_codes` returns: each diagnosis as codes,
    and the incidents it did not diagnose."""

    diagnoses: tuple[DiagnosisCodes, ...] = ()
    not_diagnosed: tuple[Undiagnosed, ...] = ()


class DiagnoseCodesError(DexError):
    """The reduced diagnosis did not run, as a code and nothing else.

    Raised outside any handler, so no exception it was translated from rides
    along as its context: a warehouse's words, a cast's failing value, never
    reach a caller that writes the code somewhere. A :class:`DexError`, so a
    library consumer catches it with every other refusal.
    """

    def __init__(self, code: str) -> None:
        self.code = as_code(code) or UNMAPPED
        super().__init__(self.code)


def incident_id(subject_kind: str, subject: str, first_run: str) -> str:
    """The stable id of one incident: its subject and its first failing run."""

    text = "\x1f".join((SCHEMA, subject_kind, subject, first_run))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def subject_ref(subject: str) -> str:
    """The subject as the entry carries it: itself where it is an identifier,
    else a digest of it (``sha256:<hex>``), so a claim written with a space
    still has an entry. The incident id is always computed from the subject
    itself, so both spellings name one incident."""

    found = as_identifier(subject)
    if found is not None:
        return found
    return "sha256:" + hashlib.sha256(subject.encode("utf-8")).hexdigest()


def as_code(value: object) -> str | None:
    """``value`` where it is a code, else ``None``."""

    if not isinstance(value, str):
        return None
    try:
        return _CODE.validate_python(value)
    except ValidationError:
        return None


def as_identifier(value: object) -> str | None:
    """``value`` where it is an identifier, else ``None``."""

    if not isinstance(value, str):
        return None
    try:
        return _IDENTIFIER.validate_python(value)
    except ValidationError:
        return None


class _Counter:
    def __init__(self) -> None:
        self.elided = 0

    def one(self, value: object) -> str | None:
        if value is None or value == "":
            return None
        found = as_identifier(value)
        if found is None:
            self.elided += 1
        return found

    def many(self, values: Iterable[object]) -> tuple[str, ...]:
        kept: list[str] = []
        for value in values:
            found = self.one(value)
            if found is not None:
                kept.append(found)
        return tuple(kept)


def _candidate(raw: Mapping[str, Any], counter: _Counter) -> CandidateCodes:
    kind = as_code(raw.get("kind"))
    finding = as_code(raw.get("finding"))
    reason = as_code(raw.get("reason"))
    check_text = raw.get("check")
    check = CHECKS.get(check_text) if isinstance(check_text, str) else None
    unmapped = (
        kind is None
        or (raw.get("finding") is not None and finding is None)
        or (raw.get("reason") is not None and reason is None)
        or (check_text is not None and check is None)
    )
    return CandidateCodes(
        owner=Owner(raw["owner"]),
        kind=kind or UNMAPPED,
        status=CandidateStatus(raw["status"]),
        check=check,
        finding=finding,
        reason=UNMAPPED if unmapped else reason,
        relation=counter.one(raw.get("relation")),
        columns=counter.many(raw.get("columns") or ()),
    )


def _step(raw: Mapping[str, Any], counter: _Counter) -> StepCodes | None:
    code = as_code(raw.get("code"))
    if code is None:
        return None
    return StepCodes(
        code=code,
        relation=counter.one(raw.get("relation")),
        model=counter.one(raw.get("model")),
        parent=counter.one(raw.get("parent")),
        models=counter.many(str(raw.get("models") or "").split()),
        packages=counter.many(str(raw.get("packages") or "").split()),
    )


def _run(point: object) -> str | None:
    if isinstance(point, Mapping):
        return as_identifier(point.get("run"))
    return None


def reduce(
    diagnosis: Mapping[str, Any],
    *,
    subject_kind: Literal["claim", "unique_id"],
    spend: SpendCodes,
) -> DiagnosisCodes:
    """One diagnosis from ``maintain diagnose``'s ``data.diagnoses``, as codes.

    ``subject_kind`` comes from the incident the diagnosis is of: the
    diagnosis carries the subject's key alone.
    """

    counter = _Counter()
    span = diagnosis.get("range") or {}
    through = _run(span.get("through"))
    after_raw = span.get("after")
    after = "unknown" if after_raw == "unknown" else _run(after_raw)
    subject = diagnosis.get("subject")
    if not isinstance(subject, str) or not subject or through is None:
        raise ValueError("the diagnosis names no subject or first run Dex can carry")
    causes = tuple(_candidate(c, counter) for c in diagnosis.get("causes") or ())
    ruled = tuple(_candidate(c, counter) for c in diagnosis.get("ruled_out") or ())
    unchecked = tuple(
        _candidate(c, counter) for c in diagnosis.get("not_checked") or ()
    )
    steps = tuple(
        step
        for raw in diagnosis.get("next_steps") or ()
        if (step := _step(raw, counter)) is not None
    )
    return DiagnosisCodes(
        incident=IncidentRef(
            id=incident_id(subject_kind, subject, through),
            subject_kind=subject_kind,
            subject=subject_ref(subject),
            tests=counter.many(diagnosis.get("tests") or ()),
            first_run=through,
        ),
        status=Status.DIAGNOSED,
        verdict=Verdict(diagnosis["verdict"]),
        causes=causes,
        ruled_out=ruled,
        not_checked=unchecked,
        next_steps=steps,
        after_run=after,
        through_run=through,
        unobserved_runs=int(span.get("unobserved_runs") or 0),
        missed_runs=int(span.get("missed_runs") or 0),
        elided=counter.elided,
        spend=spend,
    )


def undiagnosed(
    *,
    subject_kind: Literal["claim", "unique_id"],
    subject: str,
    test: str,
    first_run: str,
    status: Status,
    reason: str,
    spend: SpendCodes,
) -> DiagnosisCodes:
    """The entry for a failure that carries no diagnosis, and why."""

    if status is Status.DIAGNOSED:
        raise ValueError("an undiagnosed entry cannot read diagnosed")
    kept_run = as_identifier(first_run)
    if not subject or kept_run is None:
        raise ValueError("the failure names no subject or run Dex can carry")
    kept_test = as_identifier(test)
    return DiagnosisCodes(
        incident=IncidentRef(
            id=incident_id(subject_kind, subject, kept_run),
            subject_kind=subject_kind,
            subject=subject_ref(subject),
            tests=(kept_test,) if kept_test else (),
            first_run=kept_run,
        ),
        status=status,
        reason=as_code(reason) or UNMAPPED,
        through_run=kept_run,
        spend=spend,
    )


#: The file the schema ships as, in ``exmergo_dex_core.schemas``.
SCHEMA_RESOURCE = "dagster-diagnosis.v1.json"


def json_schema() -> dict[str, Any]:
    """The JSON schema of one ``dex_diagnosis`` entry, generated from
    :class:`DiagnosisCodes`; a test holds the published file to it."""

    generated = DiagnosisCodes.model_json_schema(by_alias=True, mode="serialization")
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://github.com/exmergo/dex/schemas/" + SCHEMA_RESOURCE,
        **generated,
        "title": "dex_diagnosis, dex.dagster.diagnosis version 1",
        "description": (
            "One diagnosis the Dagster diagnosis sensor writes onto a failing "
            "dbt test's asset. Codes, counts and manifest identifiers only: no "
            "warehouse value, no free text."
        ),
    }


def schema() -> dict[str, Any]:
    """The published JSON schema of one ``dex_diagnosis`` entry."""

    import json
    from importlib import resources

    text = resources.files("exmergo_dex_core.schemas").joinpath(SCHEMA_RESOURCE)
    return json.loads(text.read_text(encoding="utf-8"))


__all__ = [
    "CHECKS",
    "CODE_PATTERN",
    "IDENTIFIER_PATTERN",
    "SCHEMA",
    "SCHEMA_RESOURCE",
    "UNMAPPED",
    "VERSION",
    "CandidateCodes",
    "CandidateStatus",
    "CheckCode",
    "Code",
    "DiagnoseCodesError",
    "DiagnoseCodesResult",
    "DiagnosisCodes",
    "Identifier",
    "IncidentRef",
    "Owner",
    "Paradigm",
    "SpendCodes",
    "Status",
    "StepCodes",
    "Undiagnosed",
    "Verdict",
    "as_code",
    "as_identifier",
    "incident_id",
    "json_schema",
    "reduce",
    "schema",
    "subject_ref",
    "undiagnosed",
]
