"""How a model's config reads in the project a plan leaves, without dbt.

dbt reads a model's config with a precedence: the model's own
``{{ config(...) }}`` call, else its YAML entry's ``config``, else the folder
config of ``dbt_project.yml`` (the deepest folder that sets the key, under the
project's own name or the ``models:`` block itself). A plan is not yet applied
and may not parse, so this reads the files as the plan leaves them, statically:
comments hold no config, and the last call that states a key wins.

Shared by the schedule derivation (#1723), which reads whether a model is
disabled or ephemeral, and the ``partitions`` declaration (#1738), which is
refused on a model that is not incremental.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

import yaml

__all__ = ["config_value", "effective_yaml_config", "materialized"]

#: A model's ``{{ config(...) }}`` call, its arguments in group 1.
CONFIG_CALL = re.compile(r"\{\{-?\s*config\s*\((.*?)\)\s*-?\}\}", re.DOTALL)
#: Comments, which hold no config dbt reads: Jinja's, and SQL's.
COMMENTS = re.compile(r"\{#.*?#\}|/\*.*?\*/|--[^\n]*", re.DOTALL)
#: A quoted string or a bare word, the value of ``key=`` in a config call, or
#: of ``'key':`` in the dictionary form, ``config({'materialized': ...})``.
_ARGUMENT = (
    r"(?:\b{key}\s*=|['\"]{key}['\"]\s*:)\s*"
    r"(?:['\"]([^'\"]*)['\"]|([A-Za-z_][A-Za-z0-9_]*))"
)


def config_calls(content: str) -> list[str]:
    """The arguments of each ``{{ config(...) }}`` call in ``content``, comments
    read as nothing."""

    return [m.group(1) for m in CONFIG_CALL.finditer(COMMENTS.sub("", content or ""))]


def yaml_configs(files: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """Each model's YAML ``config``, by model name (the first entry wins)."""

    out: dict[str, dict[str, Any]] = {}
    for path, text in sorted(files.items()):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(text)
        except yaml.YAMLError:
            continue
        listed = parsed.get("models") if isinstance(parsed, dict) else None
        for entry in listed if isinstance(listed, list) else []:
            if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
                continue
            config = entry.get("config")
            if isinstance(config, dict):
                out.setdefault(entry["name"], dict(config))
    return out


def project_configs(files: Mapping[str, str]) -> Callable[[str, str], Any]:
    """A reader of ``dbt_project.yml``'s ``models:`` folder config: for a model
    file's path, the value of ``key`` its deepest folder sets (``+key`` or
    ``key``), under the project's own name or the block itself."""

    try:
        project = yaml.safe_load(files.get("dbt_project.yml") or "") or {}
    except yaml.YAMLError:
        project = {}
    project = project if isinstance(project, dict) else {}
    models = project.get("models") if isinstance(project.get("models"), dict) else {}
    paths = project.get("model-paths") or ["models"]
    paths = [p.strip("/") for p in paths if isinstance(p, str)]
    name = project.get("name")

    def setting(block: Mapping[str, Any], key: str) -> Any:
        for spelled in (f"+{key}", key):
            if spelled in block and not isinstance(block[spelled], dict):
                return block[spelled]
        return None

    def read(path: str, key: str) -> Any:
        folders = path.split("/")[:-1]
        for root in paths:
            if folders[: len(root.split("/"))] == root.split("/"):
                folders = folders[len(root.split("/")) :]
                break
        value = setting(models, key)
        block = models.get(name) if isinstance(models.get(name), dict) else None
        for part in [None, *folders]:
            if block is None:
                break
            if part is not None:
                block = block.get(part) if isinstance(block.get(part), dict) else None
                if block is None:
                    break
            found = setting(block, key)
            if found is not None:
                value = found
        return value

    return read


def config_value(files: Mapping[str, str], path: str, model: str, key: str) -> Any:
    """The value of ``key`` dbt reads for the model ``model`` built from the
    SQL file ``path``, with dbt's precedence, or ``None`` where nothing sets it.
    A config call's value is its text (``'incremental'`` reads ``incremental``,
    ``False`` reads ``False``)."""

    pattern = re.compile(_ARGUMENT.format(key=re.escape(key)))
    stated = [
        found
        for call in config_calls(files.get(path, ""))
        for found in pattern.finditer(call)
    ]
    if stated:
        last = stated[-1]
        return last.group(1) if last.group(1) is not None else last.group(2)
    entry = effective_yaml_config(files, path, model)
    if key in entry:
        return entry[key]
    return project_configs(files)(path, key)


def effective_yaml_config(
    files: Mapping[str, str], path: str, model: str
) -> dict[str, Any]:
    """The YAML ``config`` dbt reads for the model built from ``path``: for a
    native version's file, the shared entry's config merged with the
    version's own (``versions[].config`` wins), as dbt merges them; else the
    entry named ``model``."""

    from .. import model_versions as mv

    vmap = mv.cached_version_map(files)
    label = mv.label_for_file(path, vmap)
    if label is not None:
        base, version = mv.split_label(label)
        versioned = mv.lookup(vmap, base)
        item = versioned.version(version) if versioned and version else None
        if versioned is not None and item is not None:
            config = mv.effective_entry(versioned.entry, item.item).get("config")
            return dict(config) if isinstance(config, dict) else {}
    return yaml_configs(files).get(model, {})


def materialized(files: Mapping[str, str], path: str, model: str) -> str:
    """How dbt materializes the model ``model`` built from ``path``: its
    ``materialized`` config, lowered, or ``view`` (dbt's default) where nothing
    sets it, or the text of a value that is not a name."""

    value = config_value(files, path, model, "materialized")
    if value is None:
        return "view"
    return str(value).strip().lower()
