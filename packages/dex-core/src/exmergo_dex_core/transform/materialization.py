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

__all__ = [
    "call_value",
    "config_value",
    "effective_yaml_config",
    "materialized",
    "strip_comments",
]

#: A model's ``{{ config(...) }}`` or ``{% do config(...) %}`` call, its
#: arguments in group 1 (with any filter after the call, which
#: :func:`call_value` sets aside).
CONFIG_CALL = re.compile(
    r"\{(?:\{-?|%-?\s*do)\s*config\s*\((.*?)\)\s*-?(?:\}\}|%\})", re.DOTALL
)
#: Comments, which hold no config dbt reads: Jinja's, and SQL's. Kept for
#: callers that strip whole files; :func:`strip_comments` reads quotes.
COMMENTS = re.compile(r"\{#.*?#\}|/\*.*?\*/|--[^\n]*", re.DOTALL)


#: A quoted string or a bare word, the value of ``key=`` in a config call, or
#: of ``'key':`` in the dictionary form: the fallback for arguments that do
#: not read as Python literal syntax.
_ARGUMENT = (
    r"(?:\b{key}\s*=|['\"]{key}['\"]\s*:)\s*"
    r"(?:['\"]([^'\"]*)['\"]|([A-Za-z_][A-Za-z0-9_]*))"
)


def strip_comments(content: str) -> str:
    """``content`` with its Jinja and SQL comments read as nothing, but a
    comment marker inside a quoted string (``sql_header='-- header'``) kept as
    the text it is."""

    out: list[str] = []
    i, n = 0, len(content)
    quote: str | None = None
    while i < n:
        char = content[i]
        if quote is not None:
            out.append(char)
            if char == "\\" and i + 1 < n:
                out.append(content[i + 1])
                i += 2
                continue
            if char == quote:
                quote = None
            i += 1
            continue
        if char in "'\"":
            quote = char
            out.append(char)
            i += 1
            continue
        pair = content[i : i + 2]
        if pair in ("{#", "/*"):
            close = "#}" if pair == "{#" else "*/"
            end = content.find(close, i + 2)
            i = n if end < 0 else end + 2
            continue
        if pair == "--":
            end = content.find("\n", i)
            i = n if end < 0 else end
            continue
        out.append(char)
        i += 1
    return "".join(out)


def config_calls(content: str) -> list[str]:
    """The arguments of each ``{{ config(...) }}`` call in ``content``, comments
    read as nothing."""

    return [m.group(1) for m in CONFIG_CALL.finditer(strip_comments(content or ""))]


def call_value(arguments: str, key: str) -> tuple[bool, Any]:
    """Whether one call's arguments state ``key`` at the top level, and its
    value as text: ``key=...`` or a dictionary argument's ``'key': ...``, never
    a key nested in another value (``meta={'materialized': ...}``). Read as
    the Python literal syntax dbt's Jinja shares; arguments that do not read so
    fall back to the first top-level match of the text."""

    import ast

    try:
        parsed = ast.parse(f"f({arguments})", mode="eval").body
    except SyntaxError:
        parsed = None
    # The wrapper's own call, wherever it sits: a filter after `config(...)`
    # (`| default('')`) makes the whole a binary operation around it.
    call = next(
        (
            node
            for node in (ast.walk(parsed) if parsed is not None else ())
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "f"
        ),
        None,
    )
    if call is None:
        # Only a top-level setting: a keyword outside every bracket, or a key
        # of a dictionary argument, never one nested in another value
        # (`{'meta': {'enabled': false}}`).
        for found in re.finditer(_ARGUMENT.format(key=re.escape(key)), arguments):
            depth = _depth(arguments, found.start())
            keyword = not found.group(0).lstrip().startswith(("'", '"'))
            if depth == (0 if keyword else 1):
                value = found.group(1) if found.group(1) is not None else found.group(2)
                return True, value
        return False, None
    stated: tuple[bool, Any] = (False, None)
    for argument in call.args:
        if isinstance(argument, ast.Dict):
            for name, value in zip(argument.keys, argument.values, strict=True):
                if isinstance(name, ast.Constant) and name.value == key:
                    stated = (True, _literal(value))
    for keyword in call.keywords:
        if keyword.arg == key:
            stated = (True, _literal(keyword.value))
    return stated


def _depth(text: str, end: int) -> int:
    """How many brackets are open at ``end`` in ``text``, quoted text (its
    escaped characters included) read as nothing."""

    depth = 0
    quote: str | None = None
    escaped = False
    for char in text[:end]:
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True  # an escaped quote does not close the string
            elif char == quote:
                quote = None
        elif char in "'\"":
            quote = char
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
    return depth


def _literal(node: Any) -> Any:
    import ast

    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        # Jinja's `true`, `false` and `none`, or a name it resolves at render.
        return node.id
    return ast.unparse(node)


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
        # Each folder, then the model's own name: dbt reads a resource path
        # down to the model (`models: <project>: fct_orders: +materialized`).
        stem = path.rsplit("/", 1)[-1].rsplit(".", 1)[0]
        folders = [*path.split("/")[:-1], stem]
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

    stated = [
        value
        for call in config_calls(files.get(path, ""))
        for found, value in [call_value(call, key)]
        if found
    ]
    if stated:
        return stated[-1]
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
