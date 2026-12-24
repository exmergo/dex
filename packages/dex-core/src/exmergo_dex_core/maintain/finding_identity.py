"""What makes one finding the same finding on the next run (#2046).

A host that runs drift checks repeatedly has to recognise a finding it has
already reported. ``finding_id`` is that identity: a digest of the finding's
axis, its code and the fields its code names in :attr:`.DriftCode.identity`,
which say *what* diverged. How far it diverged (``detail``, ``severity``, a
count, a before or after value) is never part of it, so a finding keeps its
identity while it grows, shrinks or moves again against the same baseline.

Changing what an identity is computed from makes every host lose track of its
open findings, so it is a breaking change under the rule the codes follow: see
"Finding identity" in the command contract.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from .drift_codes import DriftCode

if TYPE_CHECKING:
    from .drift import DriftFinding

#: A code Dex does not publish (a third-party semantic provider's, a check only
#: a build runs) is identified by where it fired.
DEFAULT_IDENTITY = ("identifier", "column")

#: Build-only codes that need more than :data:`DEFAULT_IDENTITY`: one consumer
#: can misread two versioned models, or one of them through two refs.
_BUILD_ONLY_IDENTITY: dict[str, tuple[str, ...]] = {
    "version_ref_misresolved": ("identifier", "data.base", "data.ref"),
    "consumer_missing": ("identifier", "data.base"),
}

_POSITION = re.compile(r"\[\d+\]$")


def _names(value: Any) -> Any:
    """A list of names as a set would compare it: the order a project writes
    its columns in is its spelling, not what the finding is about."""

    if isinstance(value, (list, tuple)):
        return sorted(value, key=lambda item: json.dumps(item, default=str))
    return value


def _key(column: str | None, data: Mapping[str, Any]) -> Any:
    """The columns of the key the finding is about, one or several."""

    columns = data.get("columns")
    return _names(columns) if columns else [column]


def _join(column: str | None, data: Mapping[str, Any]) -> Any:
    """Both ends of the join and its column pairs. The pairs stay paired."""

    return {
        "from": data.get("from_relation"),
        "to": data.get("to_relation") or data.get("to_dataset"),
        "on": sorted(
            [left, right]
            for left, right in zip(
                data.get("from_columns") or [],
                data.get("to_columns") or [],
                strict=False,
            )
        ),
    }


def _join_input(column: str | None, data: Mapping[str, Any]) -> Any:
    """The rows each side of the join reads, where a filter or a grouping makes
    them other than the relation's."""

    sides = data.get("effective_input") or {}
    return {
        side: [_names(read.get("filters")), _names(read.get("grouped_by"))]
        for side, read in sides.items()
    } or None


def _element(column: str | None, data: Mapping[str, Any]) -> Any:
    """The declared element, without its position in a list: adding an entry
    above it does not make it another one."""

    element = data.get("element")
    return _POSITION.sub("", element) if isinstance(element, str) else element


#: Identity fields that are read rather than copied.
_DERIVED: dict[str, Callable[[str | None, Mapping[str, Any]], Any]] = {
    "key": _key,
    "join": _join,
    "join_input": _join_input,
    "element": _element,
}


def identity_fields(code: str) -> tuple[str, ...]:
    """The fields ``code``'s identity is computed from, beside axis and code."""

    try:
        return DriftCode(code).identity
    except ValueError:
        return _BUILD_ONLY_IDENTITY.get(code, DEFAULT_IDENTITY)


def finding_id(
    *,
    axis: str,
    code: str,
    identifier: str | None,
    column: str | None,
    data: Mapping[str, Any],
) -> str:
    """The identity of one finding. Never its detail, severity or measurements."""

    subject: dict[str, Any] = {}
    for field in identity_fields(code):
        if field in _DERIVED:
            value = _DERIVED[field](column, data)
        elif field == "identifier":
            value = identifier
        elif field == "column":
            value = column
        else:
            value = _names(data.get(field.removeprefix("data.")))
        if value is not None:
            subject[field] = value
    document = json.dumps(
        [axis, str(code), subject], sort_keys=True, separators=(",", ":"), default=str
    )
    return hashlib.sha256(document.encode("utf-8")).hexdigest()[:32]


def distinct(findings: Iterable[DriftFinding]) -> list[DriftFinding]:
    """``findings`` with no two sharing an identity.

    A finding repeated word for word is reported once. Two that differ and still
    share an identity are numbered in the order they were detected: a published
    code's identity is meant to tell its findings apart, so this is for codes
    Dex does not know, whose provider can also set ``finding_id`` itself.
    """

    held: dict[str, list[DriftFinding]] = {}
    taken: set[str] = set()
    out: list[DriftFinding] = []
    for finding in findings:
        same = held.setdefault(finding.finding_id, [])
        if finding in same:
            continue
        same.append(finding)
        unique, number = finding.finding_id, len(same)
        while unique in taken:
            number = max(number, 2)
            unique = f"{finding.finding_id}-{number}"
            number += 1
        taken.add(unique)
        out.append(
            finding
            if unique == finding.finding_id
            else finding.model_copy(update={"finding_id": unique})
        )
    return out
