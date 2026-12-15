"""A dbt source's Dagster asset key, aligned with the asset that loads it (#1747).

In Dagster, lineage stops at a dbt source unless the source's key is the key
of the asset that loads it: a Fivetran, Airbyte, dlt or Sling asset shows as
disconnected otherwise. Two places name that key:

- ``meta.dagster.asset_key`` on the dbt source, which dagster-dbt's own
  translator already reads;
- ``orchestration.source_keys`` in ``.dex/config.yml``, which maps a source,
  written ``source_name.table`` as ``dex_schedule.yml`` names it, to a key,
  written ``a/b/c`` or as a list of its parts.

Both may name one source only where they agree: two answers to one question
are refused, naming both, so the key is never chosen by precedence. A mapping
naming a source the manifest does not have is refused, naming it, as a
schedule entry naming one is. A source neither names keeps its default key.

Pure: no Dagster import, so the config validates and the component, the
ejected module and their tests read one rule.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from .errors import DexError

__all__ = [
    "KEY_PART",
    "SOURCE_NAME",
    "SourceKeyError",
    "parse_key",
    "parse_mapping",
    "resolve",
]

#: How a source is named: ``source_name.table``, as ``dex_schedule.yml`` names it.
SOURCE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*")

#: One part of an asset key. Dagster writes a key as its parts joined by ``/``
#: and reads a string key by splitting on anything outside these characters,
#: so a part holding any other character would not read back as itself.
KEY_PART = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_\-]*")

_SETTING = "orchestration.source_keys"


class SourceKeyError(DexError, ValueError):
    """A mapping the component cannot apply, with the reason in its message
    and the mapped source's name as ``source``."""

    def __init__(self, message: str, *, source: str) -> None:
        super().__init__(message)
        self.source = source


def parse_key(value: Any, *, where: str) -> tuple[str, ...]:
    """A key written ``a/b/c`` or as a list of parts, as its parts."""

    if isinstance(value, str):
        parts: list[Any] = value.split("/")
    elif isinstance(value, (list, tuple)):
        parts = list(value)
    else:
        raise ValueError(
            f"{where} is an asset key, written as text (`fivetran/shop/orders`) "
            "or as a list of its parts"
        )
    if not parts:
        raise ValueError(f"{where} is an empty asset key")
    for part in parts:
        if not isinstance(part, str) or not KEY_PART.fullmatch(part):
            raise ValueError(
                f"{where}: each part of an asset key is letters, digits, `_` and "
                "`-`, starting with a letter, a digit or `_`, since Dagster reads "
                "a key's parts back by those characters"
            )
    return tuple(parts)


def parse_mapping(value: Any) -> dict[str, tuple[str, ...]]:
    """``orchestration.source_keys`` as written, checked: each source named
    ``source_name.table``, each key valid, and no key given to two sources."""

    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError(
            f"{_SETTING} maps a dbt source (`shop.orders`) to the asset key of "
            "what loads it (`fivetran/shop/orders`)"
        )
    parsed: dict[str, tuple[str, ...]] = {}
    owners: dict[tuple[str, ...], str] = {}
    for name, key in value.items():
        if not isinstance(name, str) or not SOURCE_NAME.fullmatch(name):
            raise ValueError(
                f"{_SETTING}: a source is named `source_name.table`, as "
                "dex_schedule.yml names it"
            )
        parts = parse_key(key, where=f"{_SETTING}.{name}")
        if parts in owners:
            raise ValueError(
                f"{_SETTING}: {owners[parts]} and {name} are both mapped to "
                f"{'/'.join(parts)}; one asset loads one source, and Dagster "
                "refuses a key two assets depend on as different sources"
            )
        owners[parts] = name
        parsed[name] = parts
    return parsed


def _meta_key(node: Mapping[str, Any]) -> tuple[str, ...] | None:
    """The source's own ``meta.dagster.asset_key``, read where dagster-dbt
    reads it (``config.meta`` first, then ``meta``)."""

    meta = (node.get("config") or {}).get("meta") or node.get("meta") or {}
    dagster = meta.get("dagster") if isinstance(meta, Mapping) else None
    key = dagster.get("asset_key") if isinstance(dagster, Mapping) else None
    if not key:
        return None
    if isinstance(key, str):
        return (key,)
    if isinstance(key, (list, tuple)):
        return tuple(str(part) for part in key)
    return None


def resolve(
    manifest: Mapping[str, Any], mapping: Mapping[str, str | Sequence[str]]
) -> dict[str, tuple[str, ...]]:
    """Each mapped source's ``unique_id`` with its key. Refuses a source the
    manifest does not have, one two manifest sources answer to, and one whose
    ``meta.dagster.asset_key`` names another key. A key may be written as
    ``parse_key`` reads it, ``a/b/c`` or a list of parts."""

    by_name: dict[str, list[str]] = {}
    sources = manifest.get("sources") or {}
    for unique_id, node in sources.items():
        name = f"{node.get('source_name')}.{node.get('name')}"
        by_name.setdefault(name, []).append(unique_id)
    resolved: dict[str, tuple[str, ...]] = {}
    for name, key in sorted(mapping.items()):
        try:
            parts = parse_key(key, where=f"{_SETTING}.{name}")
        except ValueError as error:
            raise SourceKeyError(str(error), source=name) from error
        found = by_name.get(name) or []
        if not found:
            raise SourceKeyError(
                f"{_SETTING} maps {name}, which the dbt project does not define; "
                "remove the entry, or correct its name",
                source=name,
            )
        if len(found) > 1:
            raise SourceKeyError(
                f"{_SETTING} maps {name}, which {len(found)} sources of the "
                f"manifest are named ({', '.join(sorted(found))}); set "
                "meta.dagster.asset_key on the one it means instead",
                source=name,
            )
        [unique_id] = found
        own = _meta_key(sources[unique_id])
        if own is not None and own != parts:
            raise SourceKeyError(
                f"{name} has two asset keys: meta.dagster.asset_key on the source "
                f"names {'/'.join(own)}, and {_SETTING} names {'/'.join(parts)}; "
                "keep the one that names the asset that loads it, and remove the "
                "other",
                source=name,
            )
        resolved[unique_id] = parts
    return resolved
