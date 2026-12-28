"""A column declared to hold a JSON payload whose shape is watched for drift (#2111).

Stated on the column, of a source table or of a model, under ``meta.dex.payload``::

    columns:
      - name: payload
        meta:
          dex:
            payload: true          # or {depth: 8, max_paths: 1000, map_keys: 50}

The mapping sets the limits its shape is read with, as ``explore shape`` takes them.
A source table declared as a raw log already names its payload (``raw_log.payload``),
so that column is watched with no second statement; one on the column itself then only
sets limits.

A declaration Dex cannot read is refused when a plan writes it. One already on disk is
kept with why, and never stops a read. It authorizes no spend: a billed read of the
column still asks.

A leaf, as :mod:`.raw_log` is, so the YAML reader and the plan's validation can both
read it.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import Any, Literal

from pydantic import BaseModel, Field

from .errors import DexError
from .raw_log import DeclaredRawLog

__all__ = [
    "DeclaredPayload",
    "PayloadDeclarationError",
    "check_document",
    "document_payloads",
    "node_payloads",
    "with_raw_logs",
]

FIELD = "payload"
WHERE = f"meta.dex.{FIELD}"
LIMITS = ("depth", "max_paths", "map_keys")


class PayloadDeclarationError(DexError, ValueError):
    """A payload declaration dex refuses, naming the key and the fix."""

    reason_code = "invalid_declaration"


class DeclaredPayload(BaseModel):
    """One watched column as the project states it.

    ``problem`` says why a declaration could not be read. ``relation`` is the physical
    relation where the project resolves one, and for a model no manifest resolves the
    bare name it builds under. ``append_only`` is what a raw log states
    about its table, and changes how much growth the check needs before it judges the
    rows added since the baseline.
    """

    #: ``source.table`` or the model's label.
    declared_on: str
    kind: Literal["source", "model"] = "source"
    #: ``payload`` or ``raw_log``: the declaration that names the column.
    declared_by: str = FIELD
    column: str
    relation: str | None = None
    limits: dict[str, int] = Field(default_factory=dict)
    append_only: bool = False
    problem: str | None = None


def _parse(value: Any, at: str) -> dict[str, int]:
    """The limits ``value`` sets, or a refusal naming the key."""

    if value is True:
        return {}
    if not isinstance(value, Mapping):
        raise PayloadDeclarationError(
            f"{at} takes true, or a mapping of {', '.join(LIMITS)}"
        )
    unknown = sorted(str(key) for key in value if key not in LIMITS)
    if unknown:
        raise PayloadDeclarationError(
            f"{at}.{unknown[0]} is not a payload field; it takes {', '.join(LIMITS)}"
        )
    for key, given in value.items():
        if isinstance(given, bool) or not isinstance(given, int):
            raise PayloadDeclarationError(f"{at}.{key} takes a whole number")
    from .errors import RequestError
    from .explore.json_shape import ShapeLimits

    try:
        ShapeLimits(**value)
    except RequestError as exc:
        # Said of the command's flags; the declaration spells them as keys.
        flag, _, said = str(exc).partition(" ")
        key = flag.removeprefix("--").replace("-", "_")
        raise PayloadDeclarationError(f"{at}.{key} {said}") from None
    return dict(value)


def _stated(entry: Any) -> Any:
    """What an entry's ``meta.dex.payload`` states. ``None`` and ``false`` are no
    declaration."""

    from .guards.pii_meta import entry_meta

    dex = entry_meta(entry).get("dex")
    value = dex.get(FIELD) if isinstance(dex, Mapping) else None
    return None if value is False else value


def _entries(parent: Any, key: str) -> Iterator[dict[str, Any]]:
    listed = parent.get(key) if isinstance(parent, Mapping) else None
    if isinstance(listed, Mapping):  # a manifest keys columns by name
        listed = list(listed.values())
    for entry in listed if isinstance(listed, list) else ():
        if isinstance(entry, dict):
            yield entry


def node_payloads(
    entry: Any,
    label: str,
    relation: str | None = None,
    kind: Literal["source", "model"] = "source",
) -> Iterator[DeclaredPayload]:
    """The payload columns one table or model declares, from its YAML entry or its
    manifest node."""

    for column in _entries(entry, "columns"):
        value, name = _stated(column), column.get("name")
        if value is None or not isinstance(name, str):
            continue
        found = DeclaredPayload(
            declared_on=label, kind=kind, column=name, relation=relation
        )
        try:
            found.limits = _parse(value, f"{label}.{name}: {WHERE}")
        except PayloadDeclarationError as exc:
            found.problem = str(exc)
        yield found


def _built_as(entry: Mapping[str, Any], label: str) -> str:
    """The name dbt builds a model under, read from its YAML alone: its configured
    ``alias``, else its name, or ``<name>_v<v>`` for a version. Only a manifest says
    its schema, or what an overridden ``generate_alias_name`` makes of it."""

    config = entry.get("config")
    alias = config.get("alias") if isinstance(config, Mapping) else None
    if isinstance(alias, str) and alias:
        return alias
    version = entry.get("version")
    return label if version is None else f"{entry.get('name')}_v{version}"


def document_payloads(
    parsed: Any, source_relations: Mapping[str, str], model_relations: Mapping[str, str]
) -> Iterator[DeclaredPayload]:
    """Every payload column one YAML document declares."""

    from .model_versions import entry_variants

    for source in _entries(parsed, "sources"):
        for table in _entries(source, "tables"):
            if isinstance(source.get("name"), str) and isinstance(
                table.get("name"), str
            ):
                label = f"{source['name']}.{table['name']}"
                yield from node_payloads(table, label, source_relations.get(label))
    for raw in _entries(parsed, "models"):
        for label, entry in entry_variants(raw):
            relation = model_relations.get(label) or _built_as(entry, label)
            yield from node_payloads(entry, label, relation, "model")


def with_raw_logs(
    declared: Iterable[DeclaredPayload], raw_logs: Iterable[DeclaredRawLog]
) -> list[DeclaredPayload]:
    """``declared`` and the payload each raw log names, one entry per column. A
    statement on the column keeps its limits."""

    out: dict[tuple[str, str], DeclaredPayload] = {}
    for entry in declared:
        out.setdefault((entry.declared_on.lower(), entry.column.lower()), entry)
    for log in raw_logs:
        if log.raw_log is None or log.raw_log.payload is None:
            continue
        key = (log.label.lower(), log.raw_log.payload.lower())
        held = out.get(key)
        if held is not None:
            held.append_only = True
            continue
        out[key] = DeclaredPayload(
            declared_on=log.label,
            declared_by="raw_log",
            column=log.raw_log.payload,
            relation=log.relation,
            append_only=True,
        )
    return [out[key] for key in sorted(out)]


def check_document(path: str, parsed: Any) -> None:
    """Refuse a YAML file whose payload declarations dex cannot read, or that states
    one where nothing reads it."""

    def misplaced(where: str) -> None:
        raise PayloadDeclarationError(
            f"{path}: {where} states {WHERE}, which is read on a column of a source "
            "table or of a model"
        )

    def columns(entry: dict[str, Any], label: str) -> None:
        if _stated(entry) is not None:
            misplaced(label)
        for column in _entries(entry, "columns"):
            value = _stated(column)
            if value is not None:
                _parse(value, f"{path}: {label}.{column.get('name')}: {WHERE}")

    for source in _entries(parsed, "sources"):
        if _stated(source) is not None:
            misplaced(f"source {source.get('name')}")
        for table in _entries(source, "tables"):
            columns(table, f"{source.get('name')}.{table.get('name')}")
    for entry in _entries(parsed, "models"):
        columns(entry, str(entry.get("name")))
        for version in _entries(entry, "versions"):
            columns(version, f"{entry.get('name')}.v{version.get('v')}")
    for kind in ("seeds", "snapshots"):
        for entry in _entries(parsed, kind):
            if any(
                _stated(item) is not None
                for item in (entry, *_entries(entry, "columns"))
            ):
                misplaced(f"{kind.removesuffix('s')} {entry.get('name')}")
