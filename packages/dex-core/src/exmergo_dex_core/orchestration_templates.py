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
from string import Template
from typing import Any

import yaml

from .config import POOL_NAME, is_env_name
from .envelope import secret_like
from .errors import DexError

__all__ = [
    "ALLOWED_COMPONENT_TYPES",
    "COMPONENT_REFUSALS",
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
    "decode_refusal",
    "encode_refusal",
    "expansion_problem",
    "load_documents",
    "refusal_from_line",
    "render_refusal",
    "store_backend_problem",
    "store_credential_problem",
    "store_credential_refusal",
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

    Each refusal has a stable ``code`` from :data:`COMPONENT_REFUSALS` and
    the identifiers its message names as ``params`` (#1838). ``str()`` is the
    wire form Dagster prints, ``[dex:<code> <key>=<value> ...] <message>``:
    the plan's load check reads only the bracket and shows Dex's own message
    for the code (:func:`refusal_from_line`), since team code in the same
    ``dg`` process can print any line. ``message`` is the message alone, with
    ``detail`` (free text, such as Dagster's own words) for a reader of the
    exception itself; the bracket never carries it.
    """

    def __init__(self, code: str, *, detail: str | None = None, **params: Any) -> None:
        if code not in COMPONENT_REFUSALS:
            raise ValueError(f"no component refusal has the code {code!r}")
        self.code = code
        self.params = {k: str(v) for k, v in params.items() if v is not None}
        self.detail = detail
        self.message = render_refusal(code, self.params, detail=detail)
        super().__init__(f"{encode_refusal(code, self.params)} {self.message}")

    def __reduce__(self) -> Any:
        return (_rebuild_component_error, (self.code, self.detail, self.params))


def _rebuild_component_error(
    code: str, detail: str | None, params: Mapping[str, str]
) -> DexComponentError:
    return DexComponentError(code, detail=detail, **params)


class DexPoolError(DexComponentError):
    """A run of the Dex dbt component refused because its concurrency pool
    cannot be held to the limit the connector or ``orchestration.pool.limit``
    requires (#1753): before dbt starts, or with the dbt just started stopped
    (``pool_dbt_not_recorded``). The message names the pool and what to do."""

    def __reduce__(self) -> Any:
        return (_rebuild_pool_error, (self.code, self.detail, self.params))


def _rebuild_pool_error(
    code: str, detail: str | None, params: Mapping[str, str]
) -> DexPoolError:
    return DexPoolError(code, detail=detail, **params)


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


def _node_problem(root: Any) -> tuple[str | None, bool]:
    """:func:`expansion_problem` over a composed YAML node tree, before anything
    is constructed from it, and whether the tree reuses a mapping or sequence
    through a YAML alias.

    A merge key (``<<: [*a, *a]``) is copied pair by pair while PyYAML builds
    the mapping, so a short file of chained merges costs exponential work to
    construct, before the built value can be measured. Counted here on the
    nodes, a merged mapping counts as the nodes it merges, so the count is never
    below what construction would build, and the walk is linear in the distinct
    nodes, as :func:`expansion_problem` is.

    The :data:`MAX_EXPANDED_VALUES` bound applies only when a mapping or
    sequence is reused through an alias: a tree without one cannot expand past
    what is written, so a large generated ``dex_schedule.yml`` is admitted while
    aliases and merge chains are still refused."""

    sizes: dict[int, tuple[int, int]] = {}
    open_: set[int] = set()
    has_alias = False

    def size(node: Any, level: int) -> tuple[int, int] | str:
        nonlocal has_alias
        if isinstance(node, yaml.MappingNode):
            # `!!pairs` and `!!omap` build a key that is itself a mapping or list.
            children = [
                child
                for key, value in node.value
                for child in (key, value)
                if child is value or not isinstance(key, yaml.ScalarNode)
            ]
        elif isinstance(node, yaml.SequenceNode):
            children = list(node.value)
        else:
            return 1, 0
        key = id(node)
        if key in sizes:
            has_alias = True
            total, height = sizes[key]
            if level + height - 1 > MAX_NESTING_DEPTH:
                return "too_deep"
            return total, height
        if key in open_:
            has_alias = True
            return "alias_cycle"
        if level > MAX_NESTING_DEPTH:
            return "too_deep"
        open_.add(key)
        total, height = 1, 1
        for child in children:
            counted = size(child, level + 1)
            if isinstance(counted, str):
                return counted
            total = min(total + counted[0], MAX_EXPANDED_VALUES + 1)
            height = max(height, counted[1] + 1)
            if has_alias and total > MAX_EXPANDED_VALUES:
                return "too_large"
        open_.discard(key)
        sizes[key] = (total, height)
        return total, height

    try:
        counted = size(root, 1)
    except RecursionError:
        counted = "too_deep"
    if isinstance(counted, str):
        return counted, has_alias
    if has_alias and counted[0] > MAX_EXPANDED_VALUES:
        return "too_large", True
    return None, has_alias


def load_documents(text: str) -> list[tuple[Any, TemplateProblem | None]]:
    """Every YAML document of ``text``, each with the expansion problem that
    stops it, or None.

    A document is constructed only where its node tree is within
    :data:`MAX_NESTING_DEPTH` and, if it reuses a mapping or sequence through a
    YAML alias, :data:`MAX_EXPANDED_VALUES`, so neither a chain of merge keys
    nor a deep nest costs more than the check; a document that is not is
    returned beside its problem as its top-level keys alone (each None), or
    None where it is no mapping. Nesting deep enough to exhaust the parser's
    own stack is ``too_deep`` for the whole text, since no document of it could
    be read. When a document uses such an alias, the built value is held to
    :func:`expansion_problem` too. Raises ``yaml.YAMLError`` where ``text`` is
    not YAML."""

    try:
        nodes = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except RecursionError:
        return [(None, TemplateProblem("", "too_deep"))]
    documents: list[tuple[Any, TemplateProblem | None]] = []
    for node in nodes:
        code, has_alias = _node_problem(node)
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
        problem = expansion_problem(value) if has_alias else None
        documents.append((value, problem))
    return documents


#: Text that reads as a connection string, which carries its credential: a URL
#: with a scheme, or libpq's keyword form.
_CONNECTION_TEXT = re.compile(r"://|\b(?:password|passwd|pwd)\s*=", re.IGNORECASE)


def store_credential_refusal(
    value: Any, where: str
) -> tuple[str, dict[str, str]] | None:
    """Why a store's options hold a credential, as a refusal's code and the
    attribute path it names, without repeating the value, or None: nested
    mappings and lists included. An option ending in ``_env`` holds a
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
                    return "store_option_env_name", {"where": at}
                continue
            if credential_name(name):
                return "store_option_credential", {"where": at}
            found = store_credential_refusal(sub, at)
            if found is not None:
                return found
    elif isinstance(value, (list, tuple)):
        for index, sub in enumerate(value):
            found = store_credential_refusal(sub, f"{where}[{index}]")
            if found is not None:
                return found
    elif isinstance(value, str) and _CONNECTION_TEXT.search(value):
        return "store_option_connection_string", {"where": where}
    return None


def store_credential_problem(value: Any, where: str) -> str | None:
    """:func:`store_credential_refusal`'s refusal as its message, or None."""

    found = store_credential_refusal(value, where)
    return None if found is None else render_refusal(*found)


#: A backend's name as the store resolver reads one: a shipped or registered
#: name, or ``module:attribute``. A connection string is none of these.
_BACKEND_NAME = re.compile(r"[A-Za-z0-9_.\-]+(?::[A-Za-z_][A-Za-z0-9_.]*)?")


def store_backend_problem(backend: str) -> str | None:
    """Why a store's ``backend`` is not a backend's name, without repeating
    it, or None. What is written there may be a connection string, and with
    it a credential."""

    if _BACKEND_NAME.fullmatch(backend.strip()):
        return None
    return render_refusal("store_backend_not_a_name")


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


# --- refusals ------------------------------------------------------------------------
#
# Every refusal the Dex component raises, by a stable code (#1838). The
# component renders its message from this table, and the plan's load check,
# which reads the component's refusal from `dg check defs`'s output, renders
# the same message from the code it reads there. Team code in the same `dg`
# process can print a line that looks like the component's, so the check
# never shows text from that line: only a code this table defines, and
# parameters that each match their kind's pattern. A spoofed line can pick one
# of these messages; it cannot write one.

#: What a parameter that is missing, or fails its kind's pattern, reads as.
WITHHELD = "<withheld>"

#: Each parameter kind, as the full match its value must be. None holds a
#: space, a `]`, a backslash or a quote, and none but a pool's name a path
#: separator.
_PARAMETER_KINDS: dict[str, re.Pattern[str]] = {
    # A dbt target, a model, a source (`src.table`), a version label.
    "name": re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]{0,127}"),
    # An attribute path in a component file: `store.options[0].dsn`.
    "attribute": re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-\[\]]{0,199}"),
    # A component file's name: `defs.yaml`.
    "file": re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]{0,63}"),
    "line": re.compile(r"[0-9]{1,9}"),
    # An exception's class name.
    "type": re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}"),
    "backend": re.compile(r"[A-Za-z0-9_.\-]{1,96}(?::[A-Za-z_][A-Za-z0-9_.]{0,63})?"),
    # dbt unique ids, comma-separated: `model.shop.orders.v1,model.shop.orders.v2`.
    "ids": re.compile(r"[A-Za-z0-9_.\-]{1,200}(?:,[A-Za-z0-9_.\-]{1,200}){0,9}"),
    "kind": re.compile(r"model|source"),
    # A concurrency pool's name, the one kind that holds a `/`: `dex/duckdb`.
    # The pattern `orchestration.pool.name` is held to, so a refusal prints
    # every name the config takes.
    "pool": POOL_NAME,
    # A pool's limit.
    "count": re.compile(r"[0-9]{1,9}"),
    # Where a pool's limit comes from.
    "basis": re.compile(r"connector|config"),
}

_ALLOWED_TEMPLATES = "{{ context.project_root }} and {{ env.DEX_* }} or {{ env.DBT_* }}"
_SCHEDULE_FILE = "dex_schedule.yml"
_DETAIL_WITHHELD = (
    "; the rest of the message is withheld here: run `dg check defs` in the "
    "code location to read it"
)


@dataclass(frozen=True)
class _Refusal:
    """One refusal: its message, with ``$name`` for each parameter, the kind of
    each parameter, and, where the component adds free text as ``detail``, what
    is said in its place where the detail is not shown."""

    template: str
    params: Mapping[str, str]
    withheld_detail: str | None = None


#: Every refusal the Dex component raises, by its code.
COMPONENT_REFUSALS: dict[str, _Refusal] = {
    # The template rule (`TemplateProblem.code`).
    "block": _Refusal(
        "attribute `$where` holds a template block or comment; this component "
        f"allows only {_ALLOWED_TEMPLATES}",
        {"where": "attribute"},
    ),
    "unclosed": _Refusal(
        "attribute `$where` opens a template it never closes", {"where": "attribute"}
    ),
    "not_allowed": _Refusal(
        "attribute `$where` holds a template this component does not allow; it "
        f"allows only {_ALLOWED_TEMPLATES}",
        {"where": "attribute"},
    ),
    "env_name": _Refusal(
        "attribute `$where` reads an environment variable this component does "
        "not allow: a template reads a DEX_ or DBT_ variable that is not "
        "credential-like, and a credential is read where it is used, never "
        "through $file",
        {"where": "attribute", "file": "file"},
    ),
    "env_attribute": _Refusal(
        "attribute `$where` reads an environment variable; a template may read "
        "one only in $attributes, where a deployment names its own target and "
        "paths",
        {"where": "attribute"},
    ),
    "file_key": _Refusal(
        "$file holds `$where`; the Dex component takes `type` and `attributes` "
        "only, so nothing applies a condition, a policy or a template variable "
        f"beside {_SCHEDULE_FILE}",
        {"file": "file", "where": "attribute"},
    ),
    "alias_cycle": _Refusal(
        "$file has a value that contains itself through a YAML alias; a "
        "component file is a tree",
        {"file": "file"},
    ),
    "too_large": _Refusal(
        "$file expands, through YAML aliases, to more than $max_values values "
        "in `$where`; a component file is far smaller",
        {"file": "file", "where": "attribute"},
    ),
    "too_deep": _Refusal(
        "$file nests deeper than $max_depth levels in `$where`, aliases "
        "followed; a component file is far shallower",
        {"file": "file", "where": "attribute"},
    ),
    # The store.
    "store_not_mapping": _Refusal(
        "attribute `store` is a mapping: {backend: <name>, <option>: ...}", {}
    ),
    "store_backend_unnamed": _Refusal(
        "attribute `store` names its backend: {backend: <name>, ...}", {}
    ),
    "store_backend_not_a_name": _Refusal(
        "attribute `store.backend` is a backend's name (a shipped or registered "
        "name, or module:attribute); what is written there is not one, and may "
        "carry a credential, so it is not repeated. Set a connection string in "
        "the environment and name the variable with an option ending in _env",
        {},
    ),
    "store_option_env_name": _Refusal(
        "attribute `$where` names an environment variable, in upper case, "
        "digits and underscores; what is written there is not one, and may be a "
        "credential, so set it in the environment and name the variable here",
        {"where": "attribute"},
    ),
    "store_option_credential": _Refusal(
        "attribute `$where` reads as a credential; a store's secret is read from "
        "the environment where it is used: name the variable with an option "
        "ending in _env",
        {"where": "attribute"},
    ),
    "store_option_connection_string": _Refusal(
        "attribute `$where` reads as a connection string, which may carry a "
        "credential; name the variable that holds it with an option ending in "
        "_env",
        {"where": "attribute"},
    ),
    "store_backend_unresolved": _Refusal(
        "the store backend is not one this install can select (no shipped or "
        "registered backend, or module:attribute that resolves, has that name; "
        "$type); the name is not repeated, since a credential may be written "
        "there. Check `store.backend`, or the repository's cache.backend where it "
        "is left out",
        {"type": "type"},
    ),
    "store_backend_refused": _Refusal(
        "the store backend '$backend' refused to build ($type); its message is "
        "withheld, since it may repeat an option. Build it with the same options "
        "outside Dagster to read it",
        {"backend": "backend", "type": "type"},
    ),
    # The project and its target.
    "project_not_named": _Refusal(
        "attribute `project` names the dbt project's folder in this repository "
        "(a path, or {project_dir: ...}); a Dex component applies a schedule to "
        "the project Dex authors",
        {},
    ),
    "target_named_twice": _Refusal(
        "the dbt target is named twice, as `target` and as `project.target`, and "
        "they differ; name it once",
        {},
    ),
    "target_unnamed": _Refusal(
        "no dbt target is named; set `target` (a deployment usually sets "
        "{{ env.DBT_TARGET }}), since a target left to the profile's default may "
        "be the dev target",
        {},
    ),
    "target_is_dev": _Refusal(
        "the dbt target '$target' is the dev target Dex builds into (dbt_target: "
        "$dev_target); a deployment loads on its own target, so it cannot write "
        "into Dex's dev namespace. Set `target` (for example "
        "{{ env.DBT_TARGET }}) to the deployment's target",
        {"target": "name", "dev_target": "name"},
    ),
    "config_missing": _Refusal(
        "no .dex/config.yml at or above the dbt project; the component reads the "
        "repository's Dex configuration to know the dev target it must not "
        "deploy to",
        {},
    ),
    "schedule_unnamed": _Refusal(
        f"attribute `schedule` names the {_SCHEDULE_FILE} this component applies",
        {},
    ),
    "dev_build_other_project": _Refusal(
        "attribute `project` names a dbt project other than the one Dex builds "
        "(the dbt project .dex/config.yml resolves); a dev build materializes "
        "the project Dex authors",
        {},
    ),
    "dev_build_not_dev_target": _Refusal(
        "a dev_build load runs on the dev target Dex builds into, and this "
        "target is not it",
        {},
        withheld_detail=_DETAIL_WITHHELD,
    ),
    "unknown_load_mode": _Refusal("unknown load mode '$mode'", {"mode": "name"}),
    # The schedule's entries.
    "schedule_duplicate_model": _Refusal(
        f"{_SCHEDULE_FILE}: model $first_name (line $first_line) and model $name "
        "(line $line) name the same model ($unique_id); one entry per model",
        {
            "first_name": "name",
            "first_line": "line",
            "name": "name",
            "line": "line",
            "unique_id": "ids",
        },
    ),
    "schedule_unknown_model": _Refusal(
        f"{_SCHEDULE_FILE}: model $name (line $line) names a model the dbt "
        "project's manifest does not have",
        {"name": "name", "line": "line"},
    ),
    "schedule_ambiguous_model": _Refusal(
        f"{_SCHEDULE_FILE}: model $name (line $line) names more than one model ($ids)",
        {"name": "name", "line": "line", "ids": "ids"},
    ),
    "schedule_unknown_source": _Refusal(
        f"{_SCHEDULE_FILE}: source $name (line $line) names a source the dbt "
        "project's manifest does not have",
        {"name": "name", "line": "line"},
    ),
    "schedule_ambiguous_source": _Refusal(
        f"{_SCHEDULE_FILE}: source $name (line $line) names a source the dbt "
        "project's manifest holds more than once",
        {"name": "name", "line": "line"},
    ),
    "source_key_refused": _Refusal(
        "orchestration.source_keys: the key mapped for source $name cannot be applied",
        {"name": "name"},
        withheld_detail=_DETAIL_WITHHELD,
    ),
    "freshness_refused": _Refusal(
        f"{_SCHEDULE_FILE}: $kind $name (line $line): Dagster refuses its "
        "freshness policy",
        {"kind": "kind", "name": "name", "line": "line"},
        withheld_detail=_DETAIL_WITHHELD,
    ),
    # The concurrency pool (#1753), refused when a run starts, before dbt.
    "pool_limit_not_held": _Refusal(
        "the Dagster instance does not hold the pool '$pool' to a limit of "
        "$limit, which the $basis requires; dbt was not started. Set it with "
        "`dagster instance concurrency set $pool $limit`",
        {"pool": "pool", "limit": "count", "basis": "basis"},
    ),
    "pool_slot_not_held": _Refusal(
        "this run holds no slot of the pool '$pool', so nothing keeps another "
        "run's dbt from overlapping it; dbt was not started. Run it through a "
        "Dagster instance that claims the pool's slots",
        {"pool": "pool"},
    ),
    "pool_wait_timed_out": _Refusal(
        "the build's timeout passed while it waited for the pool '$pool'; dbt "
        "was not started",
        {"pool": "pool"},
    ),
    "pool_dbt_not_recorded": _Refusal(
        "the dbt this step started in the pool '$pool' could not be recorded in "
        "the Dagster instance's storage folder, so no other step could wait for "
        "it; dbt was stopped. Check that the folder can be written and has space",
        {"pool": "pool"},
    ),
    "pool_name_refused": _Refusal(
        "attribute `op.pool` names a pool no command can set the limit of; "
        "write it as one word of at most 128 characters, letters, digits and "
        "any of _ . : / -, beginning with a letter, a digit or _",
        {},
    ),
    "build_timed_out": _Refusal(
        "the build's timeout passed before dbt started; dbt was not started", {}
    ),
    "pool_limits_differ": _Refusal(
        "the pool '$pool' is held to a limit of $held in this process and this "
        "component requires $limit; dbt was not started. Give the two "
        "components one limit, or pools of their own",
        {"pool": "pool", "held": "count", "limit": "count"},
    ),
}


def _valid(kind: str, value: Any) -> bool:
    return isinstance(value, str) and bool(_PARAMETER_KINDS[kind].fullmatch(value))


def render_refusal(
    code: str, params: Mapping[str, Any] | None = None, *, detail: str | None = None
) -> str:
    """The message for ``code``, its parameters filled in; one that is missing
    or fails its kind's pattern reads :data:`WITHHELD`. ``detail`` is free text
    added after it; where a refusal has detail and none is given, it says the
    detail is withheld."""

    refusal = COMPONENT_REFUSALS[code]
    given = params or {}
    values: dict[str, str] = {
        "attributes": ", ".join(ENV_TEMPLATE_ATTRIBUTES),
        "max_values": str(MAX_EXPANDED_VALUES),
        "max_depth": str(MAX_NESTING_DEPTH),
    }
    for name, kind in refusal.params.items():
        value = given.get(name)
        if not _valid(kind, value):
            values[name] = WITHHELD
        elif kind == "ids":
            values[name] = str(value).replace(",", ", ")
        else:
            values[name] = str(value)
    message = Template(refusal.template).substitute(values)
    if detail:
        return f"{message}: {detail}"
    return message + (refusal.withheld_detail or "")


def encode_refusal(code: str, params: Mapping[str, Any] | None = None) -> str:
    """The bracket the component's exception starts with:
    ``[dex:<code> <key>=<value> ...]``, holding only the parameters ``code``
    declares whose values match their kind."""

    refusal = COMPONENT_REFUSALS[code]
    given = params or {}
    parts = [f"dex:{code}"]
    for name, kind in refusal.params.items():
        value = given.get(name)
        if _valid(kind, value):
            parts.append(f"{name}={value}")
    return "[" + " ".join(parts) + "]"


#: The longest value a parameter of any kind can take (an ``ids`` list).
_LONGEST_VALUE = 10 * 200 + 9

#: The bracket: ``[dex:<code>`` and each ``<key>=<value>``, then the ``]``
#: that a space or the end follows (an attribute path holds ``[0]``). A value
#: is read up to the longest any kind admits, so every parameter
#: :func:`encode_refusal` writes is read back.
_BRACKET = re.compile(
    r"\[dex:([a-z_]{1,64})((?: [a-z_]{1,32}=[^\s\\'\"]{1,"
    + str(_LONGEST_VALUE)
    + r"})*)\](?=\s|$)"
)


def decode_refusal(text: str) -> tuple[str, dict[str, str]] | None:
    """The code and parameters at the start of ``text``, where it starts with
    a bracket naming a code :data:`COMPONENT_REFUSALS` defines; else None. A
    parameter the code does not declare, or whose value fails its kind, is
    left out."""

    found = _BRACKET.match(text)
    if found is None or found.group(1) not in COMPONENT_REFUSALS:
        return None
    code = found.group(1)
    declared = COMPONENT_REFUSALS[code].params
    params: dict[str, str] = {}
    for part in found.group(2).split():
        name, _, value = part.partition("=")
        if name in declared and name not in params and _valid(declared[name], value):
            params[name] = value
    return code, params


def refusal_from_line(text: str) -> str | None:
    """Dex's message for the refusal ``text`` (what follows the exception's
    name on the line Dagster printed) codes, or None where it codes none Dex
    defines. Nothing of ``text`` but the code and identifier-shaped
    parameters reaches the message."""

    decoded = decode_refusal(text)
    return None if decoded is None else render_refusal(*decoded)
