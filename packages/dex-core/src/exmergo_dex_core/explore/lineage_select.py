"""The part of dbt's node selection syntax ``explore lineage`` evaluates itself.

``explore lineage`` is free and connectionless, so it cannot ask dbt to resolve
a selector (``dbt ls`` starts dbt and parses the project). It evaluates the
methods and graph operators it can answer exactly from the manifest, and
refuses every other method by name rather than approximating it: a selection
that differed silently from dbt's would draw a graph of the wrong nodes.

Supported, as dbt spells them:

- a bare name, with ``*`` and ``?`` globs, matching a node's name, its label
  (``dim_customers.v2`` for a version) or, for a source, ``source_name.table``;
- the methods ``source:``, ``metric:``, ``semantic_model:``, ``tag:``,
  ``path:``, ``package:``, ``resource_type:`` and ``fqn:``;
- the graph operators ``+x`` and ``N+x`` (ancestors, unbounded or within N
  hops), ``x+`` and ``x+N`` (descendants), and ``@x`` (descendants and every
  ancestor of each of them);
- a space between selectors is a union, a comma inside one an intersection.

Every other method dbt has (``state:``, ``config:``, ``result:``,
``source_status:``, ``exposure:``, ...) is refused with the method named:
``transform build --select`` hands its selection to dbt, which evaluates them.
"""

from __future__ import annotations

import fnmatch
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ..errors import RequestError

#: The methods evaluated here, by their dbt spelling.
SUPPORTED_METHODS = (
    "source",
    "metric",
    "semantic_model",
    "tag",
    "path",
    "package",
    "resource_type",
    "fqn",
)

#: dbt's other methods, refused by name: each needs state, a run, a config
#: value or a node kind lineage does not carry.
REFUSED_METHODS = (
    "access",
    "config",
    "exposure",
    "file",
    "group",
    "result",
    "saved_query",
    "source_status",
    "state",
    "test_name",
    "test_type",
    "unit_test",
    "version",
    "wildcard",
)

_OPERATORS = re.compile(
    r"^(?P<at>@)?(?:(?P<up>\d*)\+)?(?P<body>.+?)(?:\+(?P<down>\d*))?$"
)


class LineageSelectorError(RequestError):
    """A selector ``explore lineage`` cannot evaluate exactly."""


@dataclass(frozen=True)
class Criterion:
    """One selector part: a method, its value, and the graph operators on it.

    ``up`` and ``down`` are ``None`` with no operator, ``-1`` unbounded, else
    the number of hops.
    """

    text: str
    method: str
    value: str
    up: int | None = None
    down: int | None = None
    at: bool = False


def _depth(raw: str | None) -> int | None:
    if raw is None:
        return None
    return -1 if raw == "" else int(raw)


def parse_part(text: str) -> Criterion:
    """One comma-free selector part, as :class:`Criterion`."""

    match = _OPERATORS.match(text)
    if match is None or not match.group("body"):
        raise LineageSelectorError(
            f"`{text}` is not a selector explore lineage can read"
        )
    body = match.group("body")
    at = bool(match.group("at"))
    up = _depth(match.group("up"))
    down = _depth(match.group("down"))
    if at and (up is not None or down is not None):
        raise LineageSelectorError(
            f"`{text}` combines `@` with `+`, which dbt does not accept either"
        )
    method, value = "name", body
    if ":" in body:
        method, value = body.split(":", 1)
        # dbt spells some methods with an argument after a dot
        # (`config.materialized:`), named here by the method itself.
        if method.split(".", 1)[0] in REFUSED_METHODS:
            method = method.split(".", 1)[0]
            raise LineageSelectorError(
                f"the `{method}` method is not evaluated by explore lineage, which "
                "reads the manifest alone and never starts dbt; pass that selector "
                "to `transform build --select`, which hands it to dbt, or select "
                f"with one of: name, {', '.join(f'{m}:' for m in SUPPORTED_METHODS)}"
            )
        if method not in SUPPORTED_METHODS:
            raise LineageSelectorError(
                f"`{method}:` is not a selection method explore lineage knows; use "
                f"a name or one of: {', '.join(f'{m}:' for m in SUPPORTED_METHODS)}"
            )
        if not value:
            raise LineageSelectorError(f"`{text}` names a method with no value")
    return Criterion(text=text, method=method, value=value, up=up, down=down, at=at)


def parse(selectors: Iterable[str]) -> list[list[Criterion]]:
    """Each ``--select`` value split into a union of intersections."""

    terms: list[list[Criterion]] = []
    for selector in selectors:
        for term in str(selector).split():
            parts = term.split(",")
            # An empty part (`,`, `a,`, `a,,b`) is malformed, never "no
            # selection": read as nothing, it would widen to the whole graph.
            if any(not part for part in parts):
                raise LineageSelectorError(
                    f"`{term}` has an empty part around a comma; a comma joins "
                    "two selectors into an intersection"
                )
            terms.append([parse_part(part) for part in parts])
    return terms


def _glob(pattern: str, candidate: str | None) -> bool:
    return candidate is not None and fnmatch.fnmatchcase(candidate, pattern)


def _path_matches(pattern: str, path: str | None) -> bool:
    if not path:
        return False
    pattern = pattern.rstrip("/")
    if any(ch in pattern for ch in "*?["):
        return fnmatch.fnmatchcase(path, pattern) or fnmatch.fnmatchcase(
            path, f"{pattern}/*"
        )
    return path == pattern or path.startswith(f"{pattern}/")


def _fqn_matches(pattern: str, fqn: Sequence[str]) -> bool:
    if not fqn:
        return False
    wanted = pattern.split(".")
    # A bare name matches the node's own name, the fqn's last part.
    if len(wanted) == 1 and fnmatch.fnmatchcase(fqn[-1], pattern):
        return True
    # dbt's fqn method matches a prefix of the fqn, or the fqn with its
    # package left off, part by part, each part a glob.
    for parts in (list(fqn), list(fqn[1:])):
        if len(wanted) <= len(parts) and all(
            fnmatch.fnmatchcase(part, want)
            for part, want in zip(parts, wanted, strict=False)
        ):
            return True
    return False


def matches(criterion: Criterion, node: Any) -> bool:
    """Whether one node satisfies a criterion's method, operators aside.

    ``node`` carries ``name``, ``label``, ``kind``, ``package``, ``path``,
    ``tags``, ``fqn`` and, for a source, ``source_name``.
    """

    method, value = criterion.method, criterion.value
    if method == "name":
        names = [node.name, node.label]
        if node.kind == "source":
            names.append(f"{node.source_name}.{node.name}")
        return any(_glob(value, candidate) for candidate in names)
    if method == "source":
        if node.kind != "source":
            return False
        # dbt reads `source_name`, `source_name.table`, and either one with
        # the package in front.
        return any(
            _glob(value, candidate)
            for candidate in (
                node.source_name,
                f"{node.source_name}.{node.name}",
                f"{node.package}.{node.source_name}",
                f"{node.package}.{node.source_name}.{node.name}",
            )
        )
    if method in ("metric", "semantic_model"):
        return node.kind == method and (
            _glob(value, node.name) or _glob(value, f"{node.package}.{node.name}")
        )
    if method == "tag":
        return any(_glob(value, tag) for tag in node.tags)
    if method == "path":
        # dbt matches the file a node is defined in and the YAML that
        # documents it.
        return _path_matches(value, node.path) or _path_matches(
            value, getattr(node, "patch_path", None)
        )
    if method == "package":
        return _glob(value, node.package)
    if method == "resource_type":
        return node.kind == value
    if method == "fqn":
        return _fqn_matches(value, node.fqn)
    return False


def walk(
    starts: Iterable[str],
    adjacency: Mapping[str, Sequence[str]],
    depth: int,
) -> set[str]:
    """Every node reachable from ``starts`` within ``depth`` hops (-1 unbounded).

    The starts are included. Breadth first over adjacency built once, so the
    walk is linear in the nodes and edges it visits.
    """

    seen = set(starts)
    frontier = list(seen)
    hops = 0
    while frontier and (depth < 0 or hops < depth):
        hops += 1
        following: list[str] = []
        for current in frontier:
            for other in adjacency.get(current, ()):
                if other not in seen:
                    seen.add(other)
                    following.append(other)
        frontier = following
    return seen


def evaluate(
    terms: Sequence[Sequence[Criterion]],
    nodes: Mapping[str, Any],
    parents: Mapping[str, Sequence[str]],
    children: Mapping[str, Sequence[str]],
) -> tuple[set[str], list[str]]:
    """The node ids the selection names, and each part that matched nothing."""

    unmatched: list[str] = []

    def one(criterion: Criterion) -> set[str]:
        base = {uid for uid, node in nodes.items() if matches(criterion, node)}
        if not base:
            unmatched.append(criterion.text)
            return set()
        found = set(base)
        if criterion.at:
            below = walk(base, children, -1)
            found = below | walk(below, parents, -1)
        if criterion.up is not None:
            found |= walk(base, parents, criterion.up)
        if criterion.down is not None:
            found |= walk(base, children, criterion.down)
        return found

    selected: set[str] = set()
    for term in terms:
        found: set[str] | None = None
        for criterion in term:
            part = one(criterion)
            found = part if found is None else found & part
        selected |= found or set()
    return selected, unmatched


def selector_help() -> str:
    """One line naming what is supported, for ``--help`` and the docs."""

    return (
        "dbt selection: names (with * globs), "
        + ", ".join(f"{m}:" for m in SUPPORTED_METHODS)
        + ", and +x, x+, N+x, x+N, @x; a space is a union, a comma an intersection"
    )


__all__: list[str] = [
    "REFUSED_METHODS",
    "SUPPORTED_METHODS",
    "Criterion",
    "LineageSelectorError",
    "evaluate",
    "matches",
    "parse",
    "parse_part",
    "selector_help",
    "walk",
]
