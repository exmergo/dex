"""What a Dagster component file may hold: the one rule, read without Dagster.

A Dex orchestration project's ``defs.yaml`` is read in two places, and both read
it by this module:

- the Dex dbt component (:mod:`exmergo_dex_core.dagster.component`, #1720)
  refuses to load a file this rule refuses;
- ``transform classify`` (#1721) reads a component file by this allowlist, and
  calls anything it refuses executable.

So the two cannot disagree about which template is safe, and the rule lives
here, with no Dagster import, rather than inside the component, which
``classify`` cannot import.

The rule:

- A component file holds ``type`` and ``attributes``. ``post_processing`` and
  ``template_vars_module`` are refused: Dagster resolves the first itself,
  after the component builds its specs, and imports the second into the
  template scope.
- A template is ``{{ context.project_root }}``, anywhere in the attributes, or
  ``{{ env.NAME }}`` where ``NAME`` is a ``DEX_`` or ``DBT_`` variable that is
  not credential-like, in ``target``, ``project`` or ``schedule`` only, where a
  deployment names its own target and paths. Anything else (a block, a
  comment, a filter, a call, another variable, a variable anywhere else) is
  refused.
- The component types a Dex orchestration project names are Dex's own and
  Dagster's dbt component.

Nothing here repeats the text it refuses: a problem names where it is and
why, never what it holds.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from .config import is_env_name
from .envelope import secret_like
from .errors import DexError

__all__ = [
    "ALLOWED_COMPONENT_TYPES",
    "DEX_COMPONENT_TYPE",
    "ENV_TEMPLATE_ATTRIBUTES",
    "MAX_EXPANDED_VALUES",
    "MAX_NESTING_DEPTH",
    "REFUSED_FILE_KEYS",
    "DexComponentError",
    "DexPoolError",
    "TemplateProblem",
    "attribute_problems",
    "component_file_problems",
    "credential_name",
    "expansion_problem",
    "without_allowed_templates",
]

#: Dex's own component, as ``defs.yaml`` names it.
DEX_COMPONENT_TYPE = "exmergo_dex_core.dagster.DexDbtProjectComponent"

#: The component types a Dex orchestration project names: Dex's, and the dbt
#: component it subclasses.
ALLOWED_COMPONENT_TYPES = (DEX_COMPONENT_TYPE, "dagster_dbt.DbtProjectComponent")

#: The attributes an ``{{ env.NAME }}`` template may stand in: where a
#: deployment names its own target and paths. Anywhere else (a description, a
#: tag, ``translation``) a variable's value would be shown in Dagster's UI.
ENV_TEMPLATE_ATTRIBUTES = ("target", "project", "schedule")

#: What a component file may not hold beside ``type`` and ``attributes``.
#: ``post_processing`` would apply conditions or metadata after the schedule,
#: and ``template_vars_module`` would add code to the template scope.
REFUSED_FILE_KEYS = ("post_processing", "template_vars_module")

#: Parts of a variable's name that read as a credential's, beyond what
#: :func:`~exmergo_dex_core.envelope.secret_like` already reads: a DSN, a URL
#: or a connection string carries one.
_CREDENTIAL_PARTS = frozenset(
    {"AUTH", "CONN", "CONNECTION", "DSN", "KEY", "PASS", "PWD", "URI", "URL"}
)

_TEMPLATE_ENV = re.compile(r"(?:DEX|DBT)_[A-Z0-9_]+")
_TEMPLATE_OPEN = re.compile(r"\{\{|\{%|\{#")
_TEMPLATE_CONTEXT = re.compile(r"\s*context\.project_root\s*")
_TEMPLATE_ENV_READ = re.compile(r"\s*env\.([A-Za-z0-9_]+)\s*")


class DexComponentError(DexError):
    """The Dex dbt component refuses to load, naming what is wrong.

    Defined here, with no Dagster import, so a host can catch it, and import
    it from the package root, on an install without the ``[dagster]`` extra.
    """


class DexPoolError(DexComponentError):
    """A run of the Dex dbt component refused before dbt started, because the
    orchestrator's instance does not hold the concurrency pool's limit the
    connector or ``orchestration.pool.limit`` requires (#1753). The message
    names the pool, the limit and the command that sets it."""


@dataclass(frozen=True)
class TemplateProblem:
    """One thing the rule refuses: ``where`` it is, and ``code``, why.

    ``code`` is one of ``file_key`` (``where`` is the top-level key),
    ``block`` (a ``{%`` or ``{#``), ``unclosed`` (a ``{{`` with no ``}}``),
    ``not_allowed`` (a template that is neither form), ``env_name`` (a variable
    that is not a non-credential ``DEX_`` or ``DBT_`` name) and
    ``env_attribute`` (an allowed variable outside ``target``, ``project`` and
    ``schedule``), ``alias_cycle`` (a value that contains itself through a
    YAML alias), ``too_large`` (values that expand, through aliases, past
    :data:`MAX_EXPANDED_VALUES`) and ``too_deep`` (values nested deeper than
    :data:`MAX_NESTING_DEPTH`, aliases followed). The last three are found
    before any walk.
    """

    where: str
    code: str


def credential_name(name: str) -> bool:
    """Whether a variable's name reads as a credential's."""

    return secret_like(name) or any(
        part in _CREDENTIAL_PARTS for part in name.upper().split("_")
    )


#: The most values a component file's attributes may expand to through YAML
#: aliases. A real ``defs.yaml`` holds dozens. A few doubled aliases nested a
#: few dozen deep expand to billions, so a document past this bound is
#: refused before anything walks it.
MAX_EXPANDED_VALUES = 10_000

#: The deepest a component file's values may nest, counting each mapping and
#: list, with YAML aliases followed. A real ``defs.yaml`` nests a handful deep.
#: A chain of aliases, each holding the last, nests as deep as it is long in
#: few values, and every reader that walks it recurses once per level, so a
#: document past this bound is refused before anything walks it.
MAX_NESTING_DEPTH = 100


def expansion_problem(value: Any, where: str = "") -> TemplateProblem | None:
    """Whether ``value`` contains itself through a YAML alias
    (``alias_cycle``), expands past :data:`MAX_EXPANDED_VALUES`
    (``too_large``) or nests deeper than :data:`MAX_NESTING_DEPTH`
    (``too_deep``); None where it is a tree within both bounds.

    Linear in the distinct values: a value an alias shares is sized once and
    its size and height reused, and the walk stops at either bound, so the
    check costs nothing like the expansion it guards against, and recurses no
    deeper than :data:`MAX_NESTING_DEPTH` itself.
    """

    # A shared value's count of values and its height (the levels of mapping
    # and list it holds, itself included), so a value an alias reaches again,
    # at any level, is neither walked again nor let past the depth bound.
    sizes: dict[int, tuple[int, int]] = {}
    open_: set[int] = set()

    def size(node: Any, level: int) -> tuple[int, int] | str:
        """The values ``node`` expands to and its height, or the code that
        stops the count. ``level`` is the level ``node`` sits at, 1 for
        ``value``."""

        if not isinstance(node, (Mapping, list, tuple)):
            return 1, 0
        key = id(node)
        if key in sizes:
            total, height = sizes[key]
            if level + height - 1 > MAX_NESTING_DEPTH:
                return "too_deep"
            return total, height
        if key in open_:
            return "alias_cycle"
        if level > MAX_NESTING_DEPTH:
            return "too_deep"
        open_.add(key)
        total, height = 1, 1
        for child in node.values() if isinstance(node, Mapping) else node:
            counted = size(child, level + 1)
            if isinstance(counted, str):
                return counted
            total += counted[0]
            height = max(height, counted[1] + 1)
            if total > MAX_EXPANDED_VALUES:
                return "too_large"
        open_.discard(key)
        sizes[key] = (total, height)
        return total, height

    try:
        counted = size(value, 1)
    except RecursionError:
        # Only a caller already near the interpreter's limit gets here: the
        # walk itself stops at MAX_NESTING_DEPTH.
        counted = "too_deep"
    return TemplateProblem(where, counted) if isinstance(counted, str) else None


def _strings(value: Any, path: str) -> Iterator[tuple[str, str]]:
    if isinstance(value, str):
        yield path, value
    elif isinstance(value, Mapping):
        for key, sub in value.items():
            yield from _strings(sub, f"{path}.{key}" if path else str(key))
    elif isinstance(value, (list, tuple)):
        for index, sub in enumerate(value):
            yield from _strings(sub, f"{path}[{index}]")


def _attribute(where: str) -> str:
    """The top-level attribute ``where`` sits under."""

    return where.split(".", 1)[0].split("[", 1)[0]


def _templates(
    where: str, text: str
) -> Iterator[tuple[int, int, TemplateProblem | None]]:
    """Each template in ``text``: its span, and the problem it is, or None."""

    # The next `}}` at or after an opening, found once and reused until an
    # opening passes it: with no `}}` left, every later opening is unclosed
    # without another search, so a string of many `{{` reads in linear time.
    closing = -2
    for opened in _TEMPLATE_OPEN.finditer(text):
        if opened.group() != "{{":
            yield opened.start(), opened.end(), TemplateProblem(where, "block")
            continue
        if closing != -1 and closing < opened.end():
            closing = text.find("}}", opened.end())
        if closing < 0:
            yield opened.start(), len(text), TemplateProblem(where, "unclosed")
            continue
        end = closing + 2
        # Matched in place, between the opening and its `}}`: a slice would
        # copy the rest of the span for every opening that one `}}` closes,
        # and `"{{" * n + "}}"` would read in quadratic time.
        if _TEMPLATE_CONTEXT.fullmatch(text, opened.end(), closing):
            yield opened.start(), end, None
            continue
        read = _TEMPLATE_ENV_READ.fullmatch(text, opened.end(), closing)
        if read is None:
            yield opened.start(), end, TemplateProblem(where, "not_allowed")
            continue
        name = read.group(1)
        if (
            not _TEMPLATE_ENV.fullmatch(name)
            or credential_name(name)
            or not is_env_name(name)
        ):
            yield opened.start(), end, TemplateProblem(where, "env_name")
        elif _attribute(where) not in ENV_TEMPLATE_ATTRIBUTES:
            yield opened.start(), end, TemplateProblem(where, "env_attribute")
        else:
            yield opened.start(), end, None


def attribute_problems(
    attributes: Any, *, first: bool = False
) -> list[TemplateProblem]:
    """Every template in a component's ``attributes`` the rule refuses, in
    document order, or only the first with ``first``. ``where`` is the
    attribute path (``target``, ``translation.description``).

    Attributes that are not a tree within :data:`MAX_EXPANDED_VALUES` and
    :data:`MAX_NESTING_DEPTH` are one problem, found before anything walks
    them.
    """

    unbounded = expansion_problem(attributes, "attributes")
    if unbounded is not None:
        return [unbounded]
    found: list[TemplateProblem] = []
    for where, text in _strings(attributes or {}, ""):
        for _, _, problem in _templates(where, text):
            if problem is not None:
                found.append(problem)
                if first:
                    return found
    return found


def component_file_problems(
    document: Mapping[str, Any], *, first: bool = False
) -> list[TemplateProblem]:
    """What the rule refuses in one document of a component file: a refused
    top-level key, then each refused template in its ``attributes``, or only
    the first with ``first``. A refused key is found before the attributes
    are read at all."""

    found = [
        TemplateProblem(key, "file_key") for key in REFUSED_FILE_KEYS if key in document
    ]
    if found and first:
        return found[:1]
    return found + attribute_problems(document.get("attributes"), first=first)


def without_allowed_templates(attributes: Any, *, placeholder: str = "") -> Any:
    """``attributes`` with every template the rule allows replaced by
    ``placeholder``, and every other template left in place, so a reader that
    treats any template as executable reads only the refused ones.

    Attributes that are not a tree within :data:`MAX_EXPANDED_VALUES` and
    :data:`MAX_NESTING_DEPTH` come back as they are: copying them would
    expand every alias, or recurse once per level of a chain of them.
    """

    if expansion_problem(attributes) is not None:
        return attributes

    def strip(value: Any, path: str) -> Any:
        if isinstance(value, str):
            out, last = [], 0
            for start, end, problem in _templates(path, value):
                if problem is None:
                    out.append(value[last:start] + placeholder)
                    last = end
            out.append(value[last:])
            return "".join(out)
        if isinstance(value, Mapping):
            return {
                key: strip(sub, f"{path}.{key}" if path else str(key))
                for key, sub in value.items()
            }
        if isinstance(value, list):
            return [strip(sub, f"{path}[{i}]") for i, sub in enumerate(value)]
        return value

    return strip(attributes, "")
