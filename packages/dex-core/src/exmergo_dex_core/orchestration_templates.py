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

import yaml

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
    "load_documents",
    "store_backend_problem",
    "store_credential_problem",
    "store_options_problem",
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


def _node_problem(root: Any) -> str | None:
    """:func:`expansion_problem` over a composed YAML node tree, before anything
    is constructed from it.

    A merge key (``<<: [*a, *a]``) is copied pair by pair while PyYAML builds
    the mapping, so a short file of chained merges costs exponential work to
    construct, before the built value can be measured. Counted here on the
    nodes, a merged mapping counts as the nodes it merges, so the count is never
    below what construction would build, and the walk is linear in the distinct
    nodes, as :func:`expansion_problem` is."""

    sizes: dict[int, tuple[int, int]] = {}
    open_: set[int] = set()

    def size(node: Any, level: int) -> tuple[int, int] | str:
        if isinstance(node, yaml.MappingNode):
            children = [value for _key, value in node.value]
        elif isinstance(node, yaml.SequenceNode):
            children = list(node.value)
        else:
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
        for child in children:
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
        counted = size(root, 1)
    except RecursionError:
        counted = "too_deep"
    return counted if isinstance(counted, str) else None


def load_documents(text: str) -> list[tuple[Any, TemplateProblem | None]]:
    """Every YAML document of ``text``, each with the expansion problem that
    stops it, or None.

    A document is constructed only where its node tree is within
    :data:`MAX_EXPANDED_VALUES` and :data:`MAX_NESTING_DEPTH`, so neither a
    chain of merge keys nor a deep nest costs more than the check; a document
    that is not is returned beside its problem as its top-level keys alone (each
    None), or None where it is no mapping. Nesting deep enough to
    exhaust the parser's own stack is ``too_deep`` for the whole text, since no
    document of it could be read. The built value is held to
    :func:`expansion_problem` too. Raises ``yaml.YAMLError`` where ``text`` is
    not YAML."""

    try:
        nodes = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except RecursionError:
        return [(None, TemplateProblem("", "too_deep"))]
    documents: list[tuple[Any, TemplateProblem | None]] = []
    for node in nodes:
        code = _node_problem(node)
        if code is not None:
            # Not built: only its top-level keys stand in for it, every value
            # None, so a reader can still tell a component file by its `type`.
            keys = (
                {
                    key.value: None
                    for key, _value in node.value
                    if isinstance(key, yaml.ScalarNode)
                }
                if isinstance(node, yaml.MappingNode)
                else None
            )
            documents.append((keys, TemplateProblem("", code)))
            continue
        loader = yaml.SafeLoader("")
        try:
            value = loader.construct_document(node)
        finally:
            loader.dispose()
        documents.append((value, expansion_problem(value)))
    return documents


#: Text that reads as a connection string, which carries its credential: a URL
#: with a scheme, or libpq's keyword form.
_CONNECTION_TEXT = re.compile(r"://|\b(?:password|passwd|pwd)\s*=", re.IGNORECASE)


def store_credential_problem(value: Any, where: str) -> str | None:
    """Why a store's options hold a credential, without repeating it, or None:
    nested mappings and lists included. An option ending in ``_env`` holds a
    variable's name; any other option whose name reads as a credential's, or
    whose text reads as a connection string, is a problem. The Dex component
    refuses to load a store this finds a problem in, and a plan refuses to show
    one in a diff (#1721)."""

    if isinstance(value, Mapping):
        for key, sub in value.items():
            name = str(key)
            at = f"{where}.{name}"
            if name.endswith("_env"):
                if not is_env_name(sub):
                    return (
                        f"attribute `{at}` names an environment variable, in upper "
                        "case, digits and underscores; what is written there is "
                        "not one, and may be a credential, so set it in the "
                        "environment and name the variable here"
                    )
                continue
            if credential_name(name):
                return (
                    f"attribute `{at}` reads as a credential; a store's secret is "
                    "read from the environment where it is used: name the variable "
                    "with an option ending in _env"
                )
            found = store_credential_problem(sub, at)
            if found is not None:
                return found
    elif isinstance(value, (list, tuple)):
        for index, sub in enumerate(value):
            found = store_credential_problem(sub, f"{where}[{index}]")
            if found is not None:
                return found
    elif isinstance(value, str) and _CONNECTION_TEXT.search(value):
        return (
            f"attribute `{where}` reads as a connection string, which may carry a "
            "credential; name the variable that holds it with an option ending in "
            "_env"
        )
    return None


#: A backend's name as the store resolver reads one: a shipped or registered
#: name, or ``module:attribute``. A connection string is none of these.
_BACKEND_NAME = re.compile(r"[A-Za-z0-9_.\-]+(?::[A-Za-z_][A-Za-z0-9_.]*)?")


def store_backend_problem(backend: str) -> str | None:
    """Why a store's ``backend`` is not a backend's name, without repeating
    it, or None. What is written there may be a connection string, and with
    it a credential."""

    if _BACKEND_NAME.fullmatch(backend.strip()):
        return None
    return (
        "attribute `store.backend` is a backend's name (a shipped or "
        "registered name, or module:attribute); what is written there is not "
        "one, and may carry a credential, so it is not repeated. Set a "
        "connection string in the environment and name the variable with an "
        "option ending in _env"
    )


def store_options_problem(document: Any) -> str | None:
    """The Dex component's store rule over the store a component file's
    ``attributes`` name, where it names one: its ``backend``
    (:func:`store_backend_problem`), then its options
    (:func:`store_credential_problem`)."""

    if not isinstance(document, Mapping):
        return None
    attributes = document.get("attributes")
    if not isinstance(attributes, Mapping):
        return None
    store = attributes.get("store")
    if not isinstance(store, Mapping):
        return None
    backend = store.get("backend")
    if isinstance(backend, str) and backend.strip():
        problem = store_backend_problem(backend)
        if problem is not None:
            return problem
    options = {str(k): v for k, v in store.items() if k != "backend"}
    return store_credential_problem(options, "store")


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
