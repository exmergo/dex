"""Which tests dbt runs for a resource, read from the manifest alone.

Shared by ``transform test --mutate`` (which tests to run against a mutant, and
whether any of them takes an incremental model's ``is_incremental()`` branch),
the build's ``incremental_replay`` obligation, and ``maintain coverage``
(#1280), which inventories the same attachments project-wide. Every function
here is a pure read of a parsed ``manifest.json``: no dbt invocation, no
connection.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Sequence
from typing import Any, NamedTuple


def attached_tests(manifest: dict, node: dict) -> list[str]:
    """Every test dbt would run for this model, generic, singular and unit alike.

    Read from the manifest rather than from a run, because it is the free answer
    and it is what makes "this model has no tests" a refusal instead of N dbt
    invocations that all report a survivor.
    """

    unique_id = node.get("unique_id")
    attached = [
        uid
        for uid, other in manifest.get("nodes", {}).items()
        if other.get("resource_type") == "test"
        and (
            other.get("attached_node") == unique_id
            or unique_id in (other.get("depends_on") or {}).get("nodes", [])
        )
    ]
    attached += [
        uid
        for uid, unit in (manifest.get("unit_tests") or {}).items()
        if unique_id in (unit.get("depends_on") or {}).get("nodes", [])
        or unit.get("model") == node.get("name")
    ]
    return attached


class IncrementalUnitTest(NamedTuple):
    """One unit test that runs the incremental branch, as dbt knows it.

    ``name`` is the test as a run reports it, ``select`` the name dbt's
    ``unit_test:`` selector matches. They differ on a versioned model: dbt
    reports each version's instance as ``<name>_v<version>`` while the
    selector matches the definition's ``<name>`` and so every version of it,
    which is why a run's statuses are read for ``name`` alone.
    """

    unique_id: str
    name: str
    select: str
    #: Which incremental run it pins, read from its ``overrides.vars``
    #: (#1739): ``window`` where it sets both ``min_date`` and ``max_date``
    #: (a partition's run), ``watermark`` where it sets neither (a run with no
    #: partition), ``partial`` where it sets one, which is neither run.
    kind: str = "watermark"


#: The vars a partitioned run passes (#1738), as ``dagster/ejected.py`` names
#: them.
WINDOW_VARS = ("min_date", "max_date")


def window_kind(unit: dict, inherited: Collection[str] = ()) -> str:
    """``window``, ``watermark`` or ``partial``: which of a partitioned
    model's incremental runs this unit test pins (#1739). A var counts as set
    where the override gives it a value, or where the test leaves it out and
    the project sets it (``inherited``: dbt keeps a project var a unit test does
    not override); ``min_date: null`` passes none."""

    overrides = (unit.get("overrides") or {}).get("vars") or {}
    if not isinstance(overrides, dict):
        overrides = {}
    set_vars = {
        name
        for name in WINDOW_VARS
        if (overrides[name] is not None if name in overrides else name in inherited)
    }
    if set_vars == set(WINDOW_VARS):
        return "window"
    return "partial" if set_vars else "watermark"


def covers(unit: dict, node: dict) -> bool:
    """Whether this unit test runs ``node`` rather than another version of it.

    dbt binds each unit test instance to one model through ``depends_on``,
    one instance per version on a versioned model. The model name is a
    fallback only for an unversioned model, where it cannot name another one.
    """

    if node.get("unique_id") in (unit.get("depends_on") or {}).get("nodes", []):
        return True
    return node.get("version") is None and unit.get("model") == node.get("name")


def incremental_unit_tests(
    manifest: dict, node: dict, inherited: Collection[str] = ()
) -> list[IncrementalUnitTest]:
    """The unit tests on this model that run its ``is_incremental()`` branch.

    dbt runs the branch in a unit test only where the test overrides the
    ``is_incremental`` macro to true; every other test runs the full build.
    On a versioned model, only the instances that test this version.
    """

    found = []
    for unique_id, unit in (manifest.get("unit_tests") or {}).items():
        if not covers(unit, node) or not unit.get("name"):
            continue
        value = ((unit.get("overrides") or {}).get("macros") or {}).get(
            "is_incremental"
        )
        if value is not True and str(value).lower() != "true":
            continue
        version = unit.get("version")
        found.append(
            IncrementalUnitTest(
                unique_id=unique_id,
                name=unit["name"] if version is None else f"{unit['name']}_v{version}",
                select=unit["name"],
                kind=window_kind(unit, inherited),
            )
        )
    return sorted(found, key=lambda test: test.name)


def unit_test_overrides(manifest: dict, node: dict) -> dict[str, str]:
    """What each unit test on this model overrides, keyed by its run name.

    A mutant is the model compiled once, with the project's own vars, env vars
    and macros, so a unit test's ``overrides`` cannot reach it and the test can
    fail against an unmutated model that passes it in a build (#1396). The
    value names the overridden keys, e.g. ``"vars gta_6_year, gta_v_year"``.
    ``is_incremental`` is left out: the incremental branch is planted apart.
    """

    found: dict[str, str] = {}
    for unit in (manifest.get("unit_tests") or {}).values():
        if not covers(unit, node) or not unit.get("name"):
            continue
        parts = []
        for kind, values in sorted((unit.get("overrides") or {}).items()):
            keys = sorted(
                str(key)
                for key in (values if isinstance(values, dict) else {})
                if not (kind == "macros" and key == "is_incremental")
            )
            if keys:
                parts.append(f"{kind} {', '.join(keys)}")
        if parts:
            version = unit.get("version")
            name = unit["name"] if version is None else f"{unit['name']}_v{version}"
            found[name] = "; ".join(parts)
    return found


def runs_full_build(
    manifest: dict,
    node: dict,
    incremental: Sequence[IncrementalUnitTest],
    *,
    left_out: Collection[str] = (),
) -> bool:
    """Whether any test of the model's own runs its full build.

    Compared by unique id, which is what tells one version's unit test from
    another's: a unit test that tests another version of the model, or one that
    runs the incremental branch, does not count. Nor does a test in
    ``left_out``, the unique ids a run keeps out of every invocation (#1307).
    """

    branch = {test.unique_id for test in incremental} | set(left_out)
    units = manifest.get("unit_tests") or {}
    return any(
        unique_id not in branch
        and (unique_id not in units or covers(units[unique_id], node))
        for unique_id in attached_tests(manifest, node)
    )


# --- what coverage reads (#1280) -------------------------------------------

#: The kinds a test is counted under, apart: a generic data test (a macro
#: applied in YAML, ``test_metadata`` set), a singular data test (a SELECT file
#: under the test paths), a native unit test, a source's freshness check, and
#: an Elementary history monitor (#1656: a generic test that reaches one of
#: the package's history tests, which judges this run against earlier runs'
#: stored history and so asserts nothing about this run's rows).
TEST_KINDS = ("generic", "singular", "unit", "freshness", "monitor")


def data_test_kind(test: dict[str, Any]) -> str:
    """``generic`` or ``singular`` for a manifest test node."""

    return "generic" if test.get("test_metadata") else "singular"


def generic_test_name(test: dict[str, Any]) -> str:
    """The generic test as its YAML names it: ``not_null``, ``dbt_utils.x``.

    Never the node's own name, which dbt builds from the test's arguments, so an
    ``accepted_values`` test is named after the values it accepts.
    """

    metadata = test.get("test_metadata") or {}
    name = str(metadata.get("name") or "test")
    namespace = metadata.get("namespace")
    return f"{namespace}.{name}" if namespace else name


def test_severity(test: dict[str, Any]) -> str:
    """The configured severity, lowercased: dbt writes ``ERROR`` by default.

    The one rule for a severity (#1725), which the Dex component's checks block
    by too (:func:`~exmergo_dex_core.check_cadence.blocks`, for every test but
    a held-out one, which never blocks): ``warn`` in any
    case, padded or not, is ``warn``; anything else, absent, blank, or a value
    dbt does not know (dbt refuses one at parse, so only a file read before dbt
    renders it holds one), is dbt's own default, ``error``. Read as ``error``
    rather than as not blocking, since a check that wrongly blocks stops a child
    until someone looks, while one that wrongly does not lets it build on rows
    a failed test flagged.
    """

    severity = str((test.get("config") or {}).get("severity") or "error")
    severity = severity.strip().lower()
    return severity if severity in {"error", "warn"} else "error"


def test_enabled(test: dict[str, Any]) -> bool:
    return (test.get("config") or {}).get("enabled") is not False


#: The source a test is declared on, in the ``model`` argument dbt writes:
#: ``{{ get_where_subquery(source('shop', 'orders')) }}``.
_SOURCE_CALL = re.compile(r"""\bsource\(\s*(['"])(.+?)\1\s*,\s*(['"])(.+?)\3\s*\)""")


def generic_test_targets(test: dict[str, Any]) -> list[str]:
    """The resources a generic test is attached to.

    ``attached_node`` names it on a model, a seed or a snapshot. A test on a
    source carries none: it is the source's when the source is its only
    dependency, or the only source among several (a ``relationships`` test on a
    source column also reads the model it points at). Where it reads several
    sources, its ``model`` argument names the one it is declared on.
    """

    attached = test.get("attached_node")
    if attached:
        return [attached]
    reads = list((test.get("depends_on") or {}).get("nodes") or [])
    if len(reads) == 1:
        return reads
    # A source column's `relationships` test reads the source and the model
    # it points at; it is the source's test.
    sources = [uid for uid in reads if str(uid).startswith("source.")]
    if len(sources) > 1:
        kwargs = (test.get("test_metadata") or {}).get("kwargs") or {}
        declared = _SOURCE_CALL.search(str(kwargs.get("model") or ""))
        name = f"{declared[2]}.{declared[4]}" if declared else None
        # `source.<package>.<source>.<table>`
        sources = [uid for uid in sources if uid.split(".", 2)[-1] == name]
    return sources if len(sources) == 1 else []


def test_reads(test: dict[str, Any]) -> list[str]:
    """Every resource a data test reads, by unique id."""

    return list((test.get("depends_on") or {}).get("nodes") or [])


def freshness_policy(source: dict[str, Any]) -> str | None:
    """``error`` or ``warn`` where a source declares a freshness check, else None.

    dbt writes the policy on the source and, from 1.10, under its ``config``
    too; a period with no ``count`` sets nothing.
    """

    config = source.get("config") or {}
    for policy in (source.get("freshness"), config.get("freshness")):
        if not isinstance(policy, dict):
            continue
        if ((policy.get("error_after") or {}).get("count")) is not None:
            return "error"
        if ((policy.get("warn_after") or {}).get("count")) is not None:
            return "warn"
    return None


# --- freshness fingerprints for recorded mutation results (#1281) -----------
#
# `transform test --mutate` compiles the project; `maintain coverage` only
# parses it, and must stay connectionless. So the fingerprint is taken from
# what both manifests carry identically: a model's SQL as written (``raw_code``)
# and each test's definition, never compiled SQL. A change in a macro the model
# calls, or in a parent's SQL, does not change it. What a generic test's macros
# say is a digest of its own (#2145), so the test's definition keeps its digest
# across an upgrade.

#: The test config keys that change which rows a data test fails on.
_TEST_CONFIG_KEYS = ("severity", "where", "limit", "warn_if", "error_if", "fail_calc")


def _digest(payload: Any) -> str:
    import hashlib
    import json

    text = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def model_sql_digest(node: dict[str, Any], *, appended: str | None = None) -> str:
    """The model's SQL as written, and its language.

    ``appended`` is a line the caller added to the file and wants left out:
    ``--mutate`` appends an ephemeral ``config()`` to the model in its copy, so
    the materialization it compiles is never the project's and is not read.
    A ``config()`` the model's own file writes is part of its SQL and counts.
    """

    raw = str(node.get("raw_code") or "").strip()
    if appended and raw.endswith(appended):
        raw = raw[: -len(appended)].strip()
    return _digest({"raw_code": raw, "language": node.get("language")})


def test_digest(test: dict[str, Any]) -> str:
    """One test's definition: what it asserts, not what it is called."""

    if test.get("resource_type") == "unit_test":
        return _digest(
            {
                "model": test.get("model"),
                "version": test.get("version"),
                "given": test.get("given"),
                "expect": test.get("expect"),
                "overrides": test.get("overrides"),
            }
        )
    config = test.get("config") or {}
    metadata = test.get("test_metadata") or {}
    return _digest(
        {
            "test": [metadata.get("namespace"), metadata.get("name")],
            "kwargs": metadata.get("kwargs"),
            "column": test.get("column_name"),
            "raw_code": None if metadata else str(test.get("raw_code") or "").strip(),
            "config": {key: config.get(key) for key in _TEST_CONFIG_KEYS},
        }
    )


def test_macro_digest(manifest: dict, test: dict[str, Any]) -> str | None:
    """The bodies of the macro a generic test resolves to and of all it calls.

    It changes when the project rewrites a generic test, or defines one that
    dbt uses in place of a built-in, neither of which `test_digest` sees
    (#2145). ``None`` for a singular or unit test, which resolves to no macro,
    and where the manifest does not carry a body.

    Only the test's own macro is taken from the node: dbt adds to that list
    what it calls while it runs the test, so a run's manifest names more macros
    there than a parse of the same project.
    """

    name = (test.get("test_metadata") or {}).get("name")
    macros = manifest.get("macros") or {}
    bodies: dict[str, str] = {}
    pending = [
        unique_id
        for unique_id in (test.get("depends_on") or {}).get("macros") or ()
        if name and str(unique_id).endswith(f".test_{name}")
    ]
    while pending:
        unique_id = str(pending.pop())
        if unique_id in bodies:
            continue
        macro = macros.get(unique_id) or {}
        body = macro.get("macro_sql")
        if not body:
            return None
        bodies[unique_id] = str(body).strip()
        pending.extend((macro.get("depends_on") or {}).get("macros") or ())
    return _digest(bodies) if bodies else None


#: The check a coverage test id is derived under, so that it never equals the
#: id of a verify claim (#2138).
_TEST_ID_CHECK = "coverage_test"


def resource_label(unique_id: str, node: dict[str, Any]) -> str:
    """How ``maintain coverage`` labels a resource: a source as
    ``<source_name>.<name>``, since two source groups can each hold a table of
    one name, and any other node by :func:`.dbt_project.manifest_node_label`."""

    from .dbt_project import manifest_node_label

    if node.get("resource_type") == "source":
        return f"{node.get('source_name')}.{node.get('name')}"
    return manifest_node_label(unique_id, node)


def _resource_label(manifest: dict, resource_id: str) -> str:
    node = (manifest.get("nodes") or {}).get(resource_id)
    if node is None:
        node = (manifest.get("sources") or {}).get(resource_id) or {}
    return resource_label(resource_id, node)


def _test_owners(manifest: dict, test: dict[str, Any]) -> list[str]:
    """The resources ``maintain coverage`` lists a test on: a generic test (a
    monitor included) on the resources it is attached to, a singular test on
    each resource it reads, and a unit test on each model it covers."""

    if test.get("resource_type") == "test":
        if data_test_kind(test) == "generic":
            return generic_test_targets(test)
        return sorted(set(test_reads(test)))
    return [
        uid
        for uid, node in (manifest.get("nodes") or {}).items()
        if node.get("resource_type") == "model" and covers(test, node)
    ]


def test_id(
    manifest: dict, test: dict[str, Any], resource_id: str | None = None
) -> str:
    """Which test a ``maintain coverage`` entry is, on one resource (#2138).

    Derived as a verify claim's id is (:func:`.transform.claims.claim_id`),
    under a check name of its own, from the resource's label, the test as the
    YAML names it, its column and :func:`test_digest`. It carries no argument
    value and no node name, so it is allowed in values-free mode. It holds
    across runs, checkouts and a moved YAML file, and changes with what the
    test asserts: an argument, the column, or a configuration key that changes
    which rows fail.

    ``resource_id`` names the resource for a test listed on more than one (a
    singular test is listed on each resource it reads, a unit test on each
    model it covers). Without it, the one resource coverage lists the test on
    is used, and a test listed on several, or on none, is refused.
    """

    from .transform.claims import claim_id

    if resource_id is None:
        owners = _test_owners(manifest, test)
        if len(owners) != 1:
            raise ValueError(
                f"test {test.get('unique_id')!r} is not on exactly one resource; "
                "pass resource_id"
            )
        resource_id = owners[0]
    column = None
    if test.get("resource_type") == "test" and data_test_kind(test) == "generic":
        name = generic_test_name(test)
        column = test.get("column_name")
    else:
        name = str(test.get("name") or "")
    return claim_id(
        _resource_label(manifest, resource_id),
        _TEST_ID_CHECK,
        [str(column)] if column else [],
        {"test": name, "definition": test_digest(test)},
    )


def freshness_test_id(manifest: dict, source_id: str) -> str:
    """A source's freshness check, identified as :func:`test_id` identifies a
    test (#2138): its definition is the freshness policy the source declares
    and the ``loaded_at_field`` or ``loaded_at_query`` it is measured by."""

    from .transform.claims import claim_id

    source = (manifest.get("sources") or {}).get(source_id) or {}
    config = source.get("config") or {}
    definition = _digest(
        {
            "freshness": source.get("freshness"),
            "config_freshness": config.get("freshness"),
            "loaded_at_field": source.get("loaded_at_field"),
            "config_loaded_at_field": config.get("loaded_at_field"),
            "loaded_at_query": source.get("loaded_at_query"),
            "config_loaded_at_query": config.get("loaded_at_query"),
        }
    )
    return claim_id(
        _resource_label(manifest, source_id),
        _TEST_ID_CHECK,
        [],
        {"test": "freshness", "definition": definition},
    )


def test_node(manifest: dict, unique_id: str) -> dict[str, Any] | None:
    """A test or unit test node by unique id, from either manifest table."""

    node = (manifest.get("nodes") or {}).get(unique_id)
    if node is None:
        node = (manifest.get("unit_tests") or {}).get(unique_id)
    return node


def _own_tests(manifest: dict, node: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The enabled tests attached to the model, by unique id."""

    own = {}
    for unique_id in attached_tests(manifest, node):
        test = test_node(manifest, unique_id)
        if test is None or not test_enabled(test):
            continue
        units = manifest.get("unit_tests") or {}
        if unique_id in units and not covers(units[unique_id], node):
            continue
        own[unique_id] = test
    return own


def own_tests_digest(manifest: dict, node: dict[str, Any]) -> str:
    """The set of tests attached to the model, each with its definition.

    Enabled tests only, keyed by unique id: a test added, removed, disabled or
    rewritten changes it.
    """

    own = _own_tests(manifest, node)
    return _digest({unique_id: test_digest(test) for unique_id, test in own.items()})


def own_tests_macro_digest(manifest: dict, node: dict[str, Any]) -> str:
    """The same tests, each with the digest of the macros it resolves to."""

    own = _own_tests(manifest, node)
    return _digest(
        {
            unique_id: test_macro_digest(manifest, test)
            for unique_id, test in own.items()
        }
    )
