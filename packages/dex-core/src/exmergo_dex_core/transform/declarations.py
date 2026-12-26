"""Declarations: what a model means, stated once and rendered into the project.

A model dex helps build used to carry almost nothing about what it means: which
rows are in, what one row is, what each column is, and which decisions the SQL
rests on. Those decisions lived only in an agent's transcript, so the next
agent, the next reviewer and `maintain` all started from nothing, and they are
exactly the decisions agents get wrong (#491).

A declaration is that statement, authored beside the edits in a plan payload:

    {"edits": [...], "declarations": [{"model": ..., "grain": [...], ...}]}

It is rendered into the model's **existing** YAML entry, wherever in the project
that entry lives, by splicing only the keys dex owns: the model and column
``description``, the tests a declaration implies, and ``config.meta.dex``. Every
other byte of the file stays where it was, for the reason every rewrite in this
package gives: re-serialising a ``schema.yml`` reflows it and drops the comments,
and the diff stops showing what changed. A model with no entry gets one where the
scaffold would put it, and never a second one beside an existing entry, which dbt
refuses (``DuplicatePatchPathError``).

Three rules hold throughout:

- **Missing intent warns, it never refuses.** A partial declaration, or none, is a
  warning. A *malformed* one (a column the model does not produce, an unknown
  role, a reference that does not resolve) is refused with the fix named.
- **No values from data.** A declaration is authored text. A population filter on
  a column that looks like personal data is refused the way a PII-shaped seed
  column is, because its values would land in git.
- **The YAML is the record.** ``data.decisions`` is read back out of the rendered
  ``config.meta.dex.assumptions`` rather than out of the payload, so plan, apply
  and build all report the same thing from the same place.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Iterable, Mapping
from enum import Enum
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from .. import generated_tests as gt
from .. import model_versions as mv
from ..date_formats import accepts as holds_text
from ..date_formats import parse_format, read_format
from ..dbt_project import DbtProjectView
from ..guards.pii_meta import entry_meta
from ..ranges import read_bounds

# The declaration model and its parser live in a leaf (#927), so a semantic
# layer's own authoring route can read a declaration without importing the dbt
# rewriter and sqlglot behind it. Re-exported here, where the dbt callers look.
from ..semantic_declarations import Additivity as Additivity
from ..semantic_declarations import Assumption as Assumption
from ..semantic_declarations import ColumnDeclaration as ColumnDeclaration
from ..semantic_declarations import Declaration as Declaration
from ..semantic_declarations import DeclarationError as DeclarationError
from ..semantic_declarations import Evidence as Evidence
from ..semantic_declarations import Population as Population
from ..semantic_declarations import PopulationFilter as PopulationFilter
from ..semantic_declarations import Role as Role
from ..semantic_declarations import parse_declarations as parse_declarations
from . import monitors as monitors_mod
from .claims import CLAIM_KEY, claim_id, claim_of, without_claim
from .history_reading import history_reader
from .join_reading import read_model_joins
from .package_overrides import (
    DocumentedOverride,
    documented_overrides,
    override_refusal,
)
from .package_targets import find_package_target
from .plans import EditKind, EditOp, PlanEdit, select_columns
from .rewrite import (
    NO_STORED_FAILURES,
    RewriteError,
    _mapping,
    _pair_span,
    _scalar_value,
    _sequence,
    _span,
    _unsampled,
    before_trailing_blanks,
    column_anchor,
    generated_spec,
    output_columns,
    prevailing_test_key,
    splice,
    yaml_blocks,
)

#: The namespace under ``config.meta`` that dex owns. Everything a declaration
#: says that dbt has no construct for lands here, and nothing else does.
DEX_META_KEY = "dex"


# --- where a model is declared --------------------------------------------------


def schema_path(files: Mapping[str, str], model: str) -> str | None:
    """The YAML file whose ``models:`` list declares ``model``, if one does.

    The lookup `transform place` and `maintain reconcile` share, so the three
    agree on where a model is declared. Searched by content rather than derived
    from a naming convention, because a project is free to declare every staging
    model in one ``_staging.yml``.
    """

    base, version = mv.split_label(model)
    if version is not None:
        versioned = mv.lookup(mv.cached_version_map(files), base)
        if versioned is not None:
            return versioned.yaml_path
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        for block in yaml_blocks(files[path]):
            if block.form == "yaml_model_entry" and block.name == model:
                return path
    return None


def yaml_entry_paths(files: Mapping[str, str], model: str) -> list[str]:
    """Every YAML file whose ``models:`` list has an entry named ``model``.

    :func:`schema_path` stops at the first; this names them all, for a refusal
    that has to point at every file dbt would read (#1161).
    """

    found: list[str] = []
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        if any(
            block.form == "yaml_model_entry" and block.name == model
            for block in yaml_blocks(files[path])
        ):
            found.append(path)
    return found


def package_documented_overrides(
    view: DbtProjectView, files: Mapping[str, str], models: Iterable[str]
) -> dict[str, DocumentedOverride]:
    """The models in ``models`` that are, after the plan, project overrides of a
    package model the package documents (see :mod:`.package_overrides`).

    A version label is never one: a versioned package model is not overridable.
    """

    root = getattr(view, "root", None)
    if not root:
        return {}
    wanted = {m for m in models if mv.split_label(m)[1] is None}
    paths = _planned_model_paths(view.model_paths, files.get("dbt_project.yml"))
    candidates = {m for m in wanted if model_sql_path(files, paths, m) is not None}
    # A Python model is not on dex's editable surface, but an existing one is an
    # override all the same, and its YAML entry collides just as a SQL one's does.
    candidates |= _python_models(Path(root), paths, wanted - candidates)
    if not candidates:
        return {}
    return documented_overrides(root, candidates, files.get("dbt_project.yml"))


def _planned_model_paths(current: Iterable[str], project_yml: str | None) -> list[str]:
    """The model paths now and as the plan's ``dbt_project.yml`` leaves them."""

    paths = list(current)
    try:
        loaded = yaml.safe_load(project_yml or "") or {}
    except yaml.YAMLError:
        return paths
    planned = loaded.get("model-paths") if isinstance(loaded, dict) else None
    for path in planned if isinstance(planned, list) else []:
        if isinstance(path, str) and path not in paths:
            paths.append(path)
    return paths


def _python_models(root: Path, model_paths: Iterable[str], names: set[str]) -> set[str]:
    """The names in ``names`` a ``.py`` file under the project's model paths defines."""

    found: set[str] = set()
    if not names:
        return found
    for model_path in model_paths:
        base = root / model_path
        if not base.is_dir():
            continue
        found.update(p.stem for p in base.rglob("*.py") if p.stem in names)
    return found


def refuse_package_documented_entries(
    view: DbtProjectView, edits: list[PlanEdit]
) -> None:
    """Refuse a plan that leaves a project YAML entry dbt would apply on top of
    a package's.

    An override of a model its package documents takes the package's entry, so
    any project entry for the same name fails dbt's parse as a duplicate. This
    says so in dex's words, naming both files, before dbt runs (#1161). Only the
    names this plan touches are judged (a model it writes, an entry in a YAML
    file it writes, or every entry once it edits ``dbt_project.yml``), so a plan
    elsewhere in the project is not refused for a conflict it did not make.
    """

    files = post_change_files(view, edits)
    touched_project = any(e.path == "dbt_project.yml" for e in edits)
    touched_yaml = {
        e.path
        for e in edits
        if e.op is EditOp.UPSERT and e.path.endswith((".yml", ".yaml"))
    }
    touched = {
        PurePosixPath(e.path).stem
        for e in edits
        if e.kind is EditKind.MODEL_SQL and e.op is EditOp.UPSERT
    }
    entries: dict[str, list[str]] = {}
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        for block in yaml_blocks(files[path]):
            if block.form != "yaml_model_entry" or not block.name:
                continue
            entries.setdefault(block.name, []).append(path)
            if path in touched_yaml:
                touched.add(block.name)
    judged = set(entries) if touched_project else set(entries) & touched
    overrides = package_documented_overrides(view, files, judged)
    for model in sorted(overrides):
        raise DeclarationError(
            override_refusal(overrides[model], sorted(set(entries[model])))
        )


def model_sql_path(
    files: Mapping[str, str], model_paths: Iterable[str], model: str
) -> str | None:
    """The ``.sql`` file that defines ``model``, if the project has one.

    A version label (``dim_teams.v2``) is that version's file, and the bare name
    of a versioned model is its default version's, the file an unversioned
    ``ref()`` reads (#895).
    """

    versioned_path = _version_sql_path(files, model_paths, model)
    if versioned_path is not None:
        return versioned_path or None
    roots = [PurePosixPath(p) for p in model_paths]
    for path in sorted(files):
        candidate = PurePosixPath(path)
        if candidate.suffix != ".sql" or candidate.stem != model:
            continue
        if any(root == candidate or root in candidate.parents for root in roots):
            return path
    return None


#: The Jinja a model's select list can hold without hiding a column: a
#: ``ref()``, a ``source()`` or a ``config()``. Any other expression or block
#: (a loop, ``dbt_utils.star``) may write columns no static read sees.
_INERT_JINJA = re.compile(
    r"\{\{-?\s*(?:ref|source|config)\s*\(.*?\)\s*-?\}\}"
    r"|\{%-?\s*(?:config|do\s+config)\s*\(.*?\)\s*-?%\}"
    r"|\{#.*?#\}",
    re.DOTALL,
)


def model_outputs(
    files: Mapping[str, str], model_paths: Iterable[str], model: str
) -> frozenset[str] | None:
    """The lowercased columns ``model``'s SQL provably outputs, or ``None``
    when that is not known (no file, a star, a set operation, Jinja that could
    write a column, SQL that does not parse, a CTE that renames its columns).
    ``None`` never means *empty*: a generated column test renders unless its
    column is provably absent (#1453).

    A versioned model's bare name is ``None`` too: its tests go on the shared
    entry every version inherits, and one version's file says nothing about
    another's. A version label (``dim_teams.v2``) reads that version's file.
    """

    _base, version = mv.split_label(model)
    model_paths = list(model_paths)
    if version is None and _version_sql_path(files, model_paths, model) is not None:
        return None
    path = model_sql_path(files, model_paths, model)
    content = files.get(path) if path else None
    if not content:
        return None
    rest = _INERT_JINJA.sub("", content)
    if "{{" in rest or "{%" in rest or _renames_cte_columns(content):
        return None
    try:
        names = output_columns(content, path or "", through_ctes=True)
    except Exception:
        return None
    return frozenset(names) if names is not None else None


def _renames_cte_columns(content: str) -> bool:
    """Whether a CTE names its columns (``with c(status) as (...)``), which a
    projection read through ``select * from c`` would not see. Read from the
    SQL :func:`output_columns` parses (Jinja blanked to placeholders), and
    ``True`` where it does not parse, so the outputs stay unknown."""

    import sqlglot
    from sqlglot import exp

    from ..references import blank_jinja

    try:
        parsed = sqlglot.parse_one(blank_jinja(content), read="duckdb")
    except Exception:
        return True
    if parsed is None:
        return True
    return any(
        cte.args.get("alias") is not None and cte.args["alias"].columns
        for cte in parsed.find_all(exp.CTE)
    )


def _version_sql_path(
    files: Mapping[str, str], model_paths: Iterable[str], model: str
) -> str | None:
    """A versioned model's file for ``model``: ``None`` when ``model`` names no
    versioned model, and ``""`` when it names one no ``.sql`` file builds."""

    vmap = mv.cached_version_map(files, list(model_paths))
    if not vmap:
        return None
    base, version = mv.split_label(model)
    versioned = mv.lookup(vmap, base)
    if versioned is None:
        return None
    item = versioned.version(version if version is not None else versioned.default)
    if item is None or item.file is None or not item.file.endswith(".sql"):
        return ""
    return item.file


_SEMVER_RE = re.compile(
    r"^v?(?P<major>\d+)\.(?P<minor>\d+)(?:\.(?P<patch>\d+))?"
    r"(?:-(?P<prerelease>[0-9A-Za-z.-]+))?"
    r"(?:\+[0-9A-Za-z.-]+)?$"
)


def _is_below_0_20(release: str | None) -> bool | None:
    """Whether Elementary release ``release`` is strictly below 0.20.0.

    Returns ``None`` when ``release`` is absent or cannot be parsed as a
    supported version format.
    """
    if not release:
        return None
    match = _SEMVER_RE.match(release.strip())
    if not match:
        return None
    major = int(match.group("major"))
    minor = int(match.group("minor"))
    patch = int(match.group("patch") or 0)
    prerelease = match.group("prerelease") is not None

    triplet = (major, minor, patch)
    return triplet < (0, 20, 0) or (triplet == (0, 20, 0) and prerelease)


_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
_SQL_LINE_COMMENT = re.compile(r"-{2}.*$", re.MULTILINE)
_SQL_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
_MATERIALIZATION_RE = re.compile(
    r"\{%[-+]?\s*materialization\s+([a-zA-Z0-9_]+)\s*,\s*([a-zA-Z0-9_]+)\s*[-+]?%\}"
    r"(.*?)"
    r"\{%[-+]?\s*endmaterialization\s*[-+]?%\}",
    re.DOTALL,
)
_MACRO_RE = re.compile(
    r"\{%[-+]?\s*macro\s+([a-zA-Z0-9_]+)\s*(?:\([^)]*\))?\s*[-+]?%\}"
    r"(.*?)"
    r"\{%[-+]?\s*endmacro\s*[-+]?%\}",
    re.DOTALL,
)


def _proposed_macros(
    view: DbtProjectView,
    files: Mapping[str, str],
    project_name: str,
) -> dict[str, dict[str, Any]]:
    """Root project macros and materializations parsed from proposed ``files``."""
    from ..dbt_project import jinja_calls
    from . import elementary

    macros: dict[str, dict[str, Any]] = {}
    for path, content in files.items():
        if not path.endswith(".sql"):
            continue
        if not any(path.startswith(mp + "/") for mp in view.macro_paths):
            continue
        clean = _JINJA_COMMENT.sub("", content)
        clean = _SQL_BLOCK_COMMENT.sub("", clean)
        clean = _SQL_LINE_COMMENT.sub("", clean)

        for match in _MATERIALIZATION_RE.finditer(clean):
            mat_type, adapter, body = match.group(1), match.group(2), match.group(3)
            macro_name = f"materialization_{mat_type}_{adapter}"
            uid = f"macro.{project_name}.{macro_name}"
            deps: list[str] = []
            for call in jinja_calls(body):
                callee = call.callee
                if callee.startswith(f"{elementary.PACKAGE}."):
                    suffix = callee[len(elementary.PACKAGE) + 1 :]
                    deps.append(f"macro.{elementary.PACKAGE}.{suffix}")
                elif "." not in callee and callee not in (
                    "return",
                    "config",
                    "adapter",
                ):
                    deps.append(f"macro.{project_name}.{callee}")
            macros[uid] = {
                "unique_id": uid,
                "name": macro_name,
                "package_name": project_name,
                "depends_on": {"macros": deps},
            }

        for match in _MACRO_RE.finditer(clean):
            name, body = match.group(1), match.group(2)
            uid = f"macro.{project_name}.{name}"
            deps = []
            for call in jinja_calls(body):
                callee = call.callee
                if callee.startswith(f"{elementary.PACKAGE}."):
                    suffix = callee[len(elementary.PACKAGE) + 1 :]
                    deps.append(f"macro.{elementary.PACKAGE}.{suffix}")
                elif "." not in callee and callee not in (
                    "return",
                    "config",
                    "adapter",
                ):
                    deps.append(f"macro.{project_name}.{callee}")
            macros[uid] = {
                "unique_id": uid,
                "name": name,
                "package_name": project_name,
                "depends_on": {"macros": deps},
            }
    return macros


def _elementary_sampling_warning(
    view: DbtProjectView,
    files: Mapping[str, str],
) -> str | None:
    """A warning if Elementary's test materialization runs and ignores sampling.

    ``None`` when Elementary is not installed, when dbt's materialization is
    confirmed, or when the installed package is 0.20.0 or later.
    """
    from . import elementary
    from .package_overrides import _installed

    root = Path(view.root)
    installed_packages: set[str] = set()
    release: str | None = None
    with contextlib.suppress(Exception):
        for name, directory, _ in _installed(root):
            installed_packages.add(name)
            if name == elementary.PACKAGE:
                own_yml = directory / "dbt_project.yml"
                if own_yml.is_file():
                    with contextlib.suppress(Exception):
                        own = yaml.safe_load(own_yml.read_text(encoding="utf-8"))
                        if isinstance(own, dict) and own.get("version") is not None:
                            release = str(own["version"])

    project_yml_text = files.get("dbt_project.yml")
    if project_yml_text is None:
        with contextlib.suppress(Exception):
            project_yml_text = (root / "dbt_project.yml").read_text(encoding="utf-8")

    project_name = view.project_name
    if not project_name:
        with contextlib.suppress(Exception):
            cfg = yaml.safe_load(project_yml_text or "")
            if isinstance(cfg, dict) and cfg.get("name"):
                project_name = str(cfg["name"])
    if not project_name:
        project_name = "root"

    proposed = _proposed_macros(view, files, project_name)

    manifest = view.manifest
    if manifest is None:
        from ..dbt_project import manifest_file

        with contextlib.suppress(Exception):
            compiled = manifest_file(view.root)
            if compiled.is_file():
                manifest = json.loads(compiled.read_text(encoding="utf-8"))

    materialization = None
    if manifest and isinstance(manifest, Mapping):
        with contextlib.suppress(Exception):
            manifest_to_resolve = manifest
            if proposed:
                manifest_to_resolve = dict(manifest)
                macros_dict = dict(manifest_to_resolve.get("macros") or {})
                macros_dict.update(proposed)
                manifest_to_resolve["macros"] = macros_dict
            runtime = elementary.resolve(
                manifest_to_resolve,
                project_yml_text,
                release=release,
                installed_packages=installed_packages or None,
            )
            if runtime.installed:
                materialization = runtime.materialization
                if runtime.release:
                    release = runtime.release

    if materialization is None:
        if elementary.PACKAGE not in installed_packages:
            return None
        project = elementary._project_config(project_yml_text)
        models_cfg = project.get("models")
        enabled = True
        if isinstance(models_cfg, Mapping):
            elem_cfg = models_cfg.get(elementary.PACKAGE)
            if isinstance(elem_cfg, Mapping):
                val = elem_cfg.get("+enabled", elem_cfg.get("enabled", True))
                if val is False:
                    enabled = False
        if not enabled:
            return None

        elem_mat = f"macro.{elementary.PACKAGE}.materialization_test_default"
        synthetic_manifest = {
            "metadata": {"adapter_type": "default", "project_name": project_name},
            "nodes": {
                f"model.{elementary.PACKAGE}.dummy": {
                    "unique_id": f"model.{elementary.PACKAGE}.dummy",
                    "package_name": elementary.PACKAGE,
                    "resource_type": "model",
                }
            },
            "disabled": {},
            "macros": {
                "macro.dbt.materialization_test_default": {
                    "unique_id": "macro.dbt.materialization_test_default",
                    "name": "materialization_test_default",
                    "package_name": "dbt",
                },
                elem_mat: {
                    "unique_id": elem_mat,
                    "name": "materialization_test_default",
                    "package_name": elementary.PACKAGE,
                    "depends_on": {
                        "macros": [f"macro.{elementary.PACKAGE}.materialize_test"]
                    },
                },
                **proposed,
            },
        }
        with contextlib.suppress(Exception):
            runtime = elementary.resolve(
                synthetic_manifest,
                project_yml_text,
                release=release,
                installed_packages=installed_packages,
            )
            if runtime.installed:
                materialization = runtime.materialization

    # ``unknown``: the package's materialization is picked while the package is
    # disabled, on a release Dex was not run against (#1445), so nothing says it
    # hands the tests to dbt's.
    if materialization not in ("elementary", "unknown"):
        return None

    below = _is_below_0_20(release)
    if below is True and release is not None:
        return (
            f"installed Elementary release {release} ignores "
            "disable_test_samples; upgrade the package to 0.20.0 or later, or "
            "set test_sample_row_count: 0 for the project"
        )
    if below is None:
        return (
            "could not tell the installed Elementary release; releases below 0.20.0 "
            "ignore disable_test_samples; upgrade the package to 0.20.0 or later, or "
            "set test_sample_row_count: 0 for the project"
        )
    if elementary.release_status(release) == "untested":
        # Above the newest release dex was run against (#1445): that it still
        # reads the flag is not taken from the releases before it.
        return (
            f"installed Elementary release {release} is newer than the newest "
            f"release dex was run against ({elementary.NEWEST_TESTED}), so whether "
            "it honours disable_test_samples is unchecked "
            f"({elementary.RELEASE_UNTESTED}); set test_sample_row_count: 0 for "
            "the project to keep samples off whatever it does"
        )
    return None


# --- the whole pass -------------------------------------------------------------


def _duplicate_yaml_key_warnings(path: str, content: str) -> list[str]:
    """Warn about duplicate mapping keys without changing dbt's parse gate."""
    try:
        root = yaml.compose(content)
    except yaml.YAMLError:
        return []
    warnings: list[str] = []
    visited: set[int] = set()

    def visit(node: Any) -> None:
        # YAML aliases can point back at an ancestor node; visit each node
        # identity once so a recursive alias cannot recurse forever.
        if id(node) in visited:
            return
        visited.add(id(node))
        if isinstance(node, yaml.MappingNode):
            seen: set[str] = set()
            for key_node, value_node in node.value:
                key = key_node.value if isinstance(key_node, yaml.ScalarNode) else None
                if key is not None and key in seen:
                    warnings.append(
                        f"{path}: line {key_node.start_mark.line + 1}: duplicate YAML "
                        f"key `{key}`"
                    )
                if key is not None:
                    seen.add(key)
                visit(value_node)
        elif isinstance(node, yaml.SequenceNode):
            for item in node.value:
                visit(item)

    if root is not None:
        visit(root)
    return warnings


def apply_declarations(
    declarations: list[Declaration],
    view: DbtProjectView,
    edits: list[PlanEdit],
    *,
    cache: Any = None,
    pii_overrides: Any = None,
    render_tests: bool | list[str] = False,
    generated: list[dict[str, Any]] | None = None,
    dialect: str | None = None,
    monitors: Any = None,
    monitor_rows: list[dict[str, Any]] | None = None,
    monitor_domains: Any = None,
    window_targets: list[tuple[str, str, str, str]] | None = None,
) -> tuple[list[PlanEdit], list[str]]:
    """Validate ``declarations`` and render them into the plan's edits.

    Returns the edits with each declaration folded in (one edit per path, merged
    into a ``schema_yml`` edit the payload already carries for that file) and the
    warnings for intent that was left unstated.

    ``render_tests`` is ``declarations.render_tests`` (#1449), which decides
    whether the generated tests render beside the built-ins; ``generated``
    collects one row per generated test the declarations give, rendered or not
    (see :func:`render`). ``dialect`` is the configured connector, which decides
    whether a kind that names its dialects renders at all (#1451).
    ``monitors`` and ``monitor_rows`` are the vendor monitors' gate and rows
    (#1482; see :func:`render`); a gate that stays closed adds one warning.
    ``monitor_domains`` reads the dimension columns' domains (#1484).
    ``window_targets`` collects ``(model, label, SQL path, time column)`` for
    each file a declaration's own ``partitions`` governs, which
    :mod:`.partition_window` writes the window into (#1739).
    """

    files = post_change_files(view, edits)
    warnings: list[str] = []
    for path, content in files.items():
        if path.endswith((".yml", ".yaml")) and path != "dbt_project.yml":
            warnings.extend(_duplicate_yaml_key_warnings(path, content))
    overrides = package_documented_overrides(
        view, files, [d.model for d in declarations]
    )
    for declaration in declarations:
        override = overrides.get(declaration.model)
        if override is not None:
            sql_path = model_sql_path(files, view.model_paths, declaration.model)
            paths = yaml_entry_paths(files, declaration.model) or [
                _default_schema_path(sql_path or "", declaration.model)
            ]
            raise DeclarationError(override_refusal(override, paths, declaring=True))
    for declaration in declarations:
        warnings.extend(
            _check(
                declaration,
                files,
                view,
                cache=cache,
                pii_overrides=pii_overrides,
                window_targets=window_targets,
            )
        )

    flagged_tests: list[bool] = []
    rendered: dict[str, str] = {}
    # One reader over the project as the plan leaves it: its ref() graph is
    # built on the first history it reads (#1458).
    history = history_reader(view, files)
    for declaration in declarations:
        sql_path = model_sql_path(files, view.model_paths, declaration.model)
        path = schema_path(files, declaration.model)
        if path is None:
            path = _default_schema_path(sql_path or "", declaration.model)
        try:
            files[path] = render(
                files.get(path),
                declaration,
                notes=warnings,
                flagged_tests=flagged_tests,
                render_tests=render_tests,
                generated=generated,
                dialect=dialect,
                outputs=model_outputs(files, view.model_paths, declaration.model),
                joins=read_model_joins(
                    files, view.model_paths, declaration.model, dialect
                ),
                history=history,
                monitors=monitors,
                monitor_rows=monitor_rows,
                monitor_domains=monitor_domains,
            )
        except RewriteError as exc:
            raise DeclarationError(
                f"dex could not write the declaration of '{declaration.model}' into "
                f"{path} predictably ({exc}); make that change by hand, then "
                "declare again"
            ) from exc
        rendered[path] = files[path]
    # A references implies its parent column is unique (#1457); that test is
    # the parent's, so it renders into the parent's entry, after every
    # declaration above has written its own.
    for path, content in render_referenced_keys(
        files,
        view,
        [d.model for d in declarations],
        render_tests=render_tests,
        dialect=dialect,
        generated=generated,
        notes=warnings,
        flagged_tests=flagged_tests,
    ).items():
        files[path] = content
        rendered[path] = content

    merged = list(edits)
    for path, content in rendered.items():
        existing = next(
            (
                i
                for i, edit in enumerate(merged)
                if edit.path == path and edit.op is EditOp.UPSERT
            ),
            None,
        )
        if existing is not None:
            merged[existing] = merged[existing].model_copy(
                update={"new_content": content}
            )
        else:
            merged.append(
                PlanEdit(path=path, kind=EditKind.SCHEMA_YML, new_content=content)
            )

    if any(flagged_tests):
        warn = _elementary_sampling_warning(view, files)
        if warn is not None and warn not in warnings:
            warnings.append(warn)
    if monitors is not None and monitors.closed_reason is not None:
        closed = monitors.warning()
        if closed is not None and closed not in warnings:
            warnings.append(closed)

    return merged, warnings


def undeclared_model_warnings(
    edits: list[PlanEdit], view: DbtProjectView, declared: Iterable[str]
) -> list[str]:
    """A warning per model this plan writes SQL for and declares nothing about.

    Only models the plan authors: dex makes its own output well declared and does
    not police the models a human wrote. A model whose YAML already carries a dex
    declaration from an earlier plan is declared, and is left alone.
    """

    files = post_change_files(view, edits)
    vmap = mv.cached_version_map(files, view.model_paths)
    named = mv.expand(declared, vmap)
    # An override of a model its package documents takes the package's entry
    # and can carry no declaration of its own, so none is owed (#1161).
    overrides = package_documented_overrides(
        view,
        files,
        [
            PurePosixPath(e.path).stem
            for e in edits
            if e.kind is EditKind.MODEL_SQL and e.op is EditOp.UPSERT
        ],
    )
    warnings: list[str] = []
    for edit in edits:
        if (
            edit.kind is not EditKind.MODEL_SQL
            or edit.op is not EditOp.UPSERT
            or not edit.path.endswith(".sql")
        ):
            continue
        model = mv.label_for_file(edit.path, vmap) or PurePosixPath(edit.path).stem
        if model in named or model in overrides or _carries_declaration(files, model):
            continue
        warnings.append(
            f"{edit.path}: this plan writes '{model}' and declares nothing about what "
            "it means; add a `declarations` entry (description, grain, columns, "
            "assumptions) so a reviewer and `maintain` can check it"
        )
    return warnings


def post_change_files(view: DbtProjectView, edits: list[PlanEdit]) -> dict[str, str]:
    """Every project file as it will read once ``edits`` are applied."""

    files = {path: source.content for path, source in view.files.items()}
    for edit in edits:
        if edit.kind is EditKind.ORCHESTRATION_YML:
            continue  # the orchestration project's file, not this one's (#1721)
        if edit.op is EditOp.DELETE:
            files.pop(edit.path, None)
        elif edit.new_content is not None:
            files[edit.path] = edit.new_content
    return files


# --- validation -----------------------------------------------------------------


def _check(
    declaration: Declaration,
    files: Mapping[str, str],
    view: DbtProjectView,
    *,
    cache: Any,
    pii_overrides: Any,
    window_targets: list[tuple[str, str, str, str]] | None = None,
) -> list[str]:
    model = declaration.model
    warnings: list[str] = []
    target = _version_target(declaration, files, view)
    if target is not None:
        sql_path, produced, unread = target
        warnings.extend(
            f"{path}: the SELECT list could not be read statically (a `select *` "
            f"or a macro standing in for a column), so the columns declared for "
            f"'{model}' were not checked against it"
            for path in unread
        )
    else:
        sql_path = model_sql_path(files, view.model_paths, model)
        if sql_path is None:
            raise DeclarationError(
                f"'{model}' is not a model in this project or in this plan; declare "
                "a model the project has, or add its SQL to the same payload"
            )
        produced = select_columns(files[sql_path])
        if produced is None:
            warnings.append(
                f"{sql_path}: the SELECT list could not be read statically (a "
                f"`select *` or a macro standing in for a column), so the columns "
                f"declared for '{model}' were not checked against it"
            )
    if produced is not None:
        unknown = [c for c in declaration.columns if c.lower() not in produced]
        if unknown:
            raise DeclarationError(
                f"'{model}' declares column(s) {', '.join(unknown)} that its SELECT "
                f"list in {sql_path} does not produce; declare only output columns, "
                "or add them to the model first"
            )
        missing_grain = [
            g for g in declaration.grain or [] if g.lower() not in produced
        ]
        if missing_grain:
            raise DeclarationError(
                f"'{model}' declares grain column(s) {', '.join(missing_grain)} that "
                f"its SELECT list in {sql_path} does not produce; a grain names "
                "columns of the model"
            )
        for name, column in declaration.columns.items():
            # A continuity's keys (#1461) are columns of the model too: a key
            # it does not output is a typo or a column aggregated away, and the
            # test would only error.
            keys = column.continuity.by if column.continuity is not None else []
            missing_keys = [k for k in keys if k.lower() not in produced]
            if missing_keys:
                raise DeclarationError(
                    f"'{model}.{name}' declares continuity by "
                    f"{', '.join(missing_keys)}, which its SELECT list in "
                    f"{sql_path} does not produce; `by` names columns of the "
                    "model"
                )

    warnings.extend(_check_ranges(declaration, files, sql_path, cache))
    for name, column in declaration.columns.items():
        if column.references is not None:
            warnings.extend(
                _check_reference(model, name, column.references, files, view)
            )
        elif column.role is Role.FOREIGN_KEY:
            warnings.append(
                f"'{model}.{name}' is a foreign_key with no `references`, so no "
                "relationships test was written for it"
            )
        for field in ("freshness", "continuity", "not_future"):
            if getattr(column, field) is not None:
                _check_time_field(model, name, column, files, field)
            elif (
                column.role is not None
                and column.role is not Role.TIME
                and _yaml_column_dex(files, model, name).get(field)
            ):
                # The merge keeps the field the YAML already states, so a new
                # role would leave it on a column that is no longer the time.
                raise DeclarationError(
                    f"'{model}.{name}' already declares {field}, which belongs on "
                    "the column with role `time`, and this declaration makes its "
                    f"role `{column.role.value}`; keep `role: time` on it, or "
                    f"remove its {field} from the model's YAML first"
                )
        if column.continuity is not None and any(
            key.lower() == name.lower() for key in column.continuity.by
        ):
            raise DeclarationError(
                f"'{model}.{name}' declares continuity by itself; `by` names the "
                "key columns gaps are searched per value of, never the time column"
            )
    warnings.extend(_check_not_future(declaration, files, sql_path, cache))

    warnings.extend(_check_date_formats(declaration, files, sql_path, cache))

    if declaration.population is not None:
        _check_filters(model, declaration.population, cache, pii_overrides)
        parent = declaration.population.parent
        if parent is not None:
            warnings.extend(
                _check_parent(model, declaration, parent, produced, files, view)
            )

    if declaration.history is not None:
        warnings.extend(
            _check_history(
                model, declaration, produced, files, view, cache, pii_overrides
            )
        )

    partitions = declaration.partitions or _retained_partitions(files, model)
    if partitions is not None:
        governed = _check_partitions(
            declaration, partitions, files, sql_path, produced, cache, warnings
        )
        if declaration.partitions is not None and window_targets is not None:
            # Only a partitions this declaration states is written into the
            # SQL; one the YAML already holds is left as it is (#1739).
            window_targets.extend(
                (model, label, path, column) for label, path, column in governed
            )

    declared_columns = _declared_column_roles(files, declaration.model)
    declared_columns.update(name.lower() for name in declaration.columns)
    warnings.extend(_partial_intent(declaration, produced, declared_columns))
    return warnings


def states_date_format(declaration: Declaration, files: Mapping[str, str]) -> bool:
    """Whether the declaration, or the YAML it is merged into, gives a column a
    ``date_format`` (#2052), whose type check reads the exploration cache."""

    from .drafting import read_declared

    if any(c.date_format is not None for c in declaration.columns.values()):
        return True
    labels = [label for label, _ in _partition_sql_paths(declaration.model, files, "")]
    return any(
        "date_format" in fields
        for label in labels
        for fields in (read_declared(files, label).get("columns") or {}).values()
    )


def _check_date_formats(
    declaration: Declaration, files: Mapping[str, str], sql_path: str, cache: Any
) -> list[str]:
    """Refuse a ``date_format`` (#2052) on a column known not to hold text, and
    say so where the type cannot be read. Checked as the plan leaves the
    project: this declaration's format over the one the YAML already states,
    against each version's SQL."""

    from sqlglot import exp

    from .drafting import read_declared
    from .partition_window import _projection, time_column_type

    warnings: list[str] = []
    model = declaration.model
    shared = mv.lookup(mv.cached_version_map(files), model)
    for label, path in _partition_sql_paths(model, files, sql_path):
        stated: dict[str, tuple[str, Any]] = {
            name.lower(): (name, fields.get("date_format"))
            for name, fields in (
                read_declared(files, label).get("columns") or {}
            ).items()
        }
        for name, column in declaration.columns.items():
            if shared and label not in mv.column_versions(shared.entry, name):
                # The version excludes this column or supplies its own entry.
                continue
            if column.date_format is not None:
                stated[name.lower()] = (name, column.date_format)
        for name, value in stated.values():
            if value is None:
                continue
            try:
                parse_format(value)
            except ValueError as exc:
                raise DeclarationError(
                    f"'{label}.{name}' states a date_format dex cannot check: {exc}"
                ) from exc
            projection = _projection(files.get(path) or "", name)
            inner = projection.this if isinstance(projection, exp.Alias) else projection
            if isinstance(inner, exp.Literal) and inner.is_string:
                continue
            data_type, source = time_column_type(files, label, path, name, cache)
            if data_type is not None and holds_text(data_type):
                continue
            # The model's own profile is of its last build, which an edited
            # SELECT may no longer match: it can clear a type, not refuse one.
            if data_type is None or source.endswith("profile of the model"):
                warnings.append(
                    f"'{label}.{name}' declares a date_format, and its type could "
                    "not be confirmed as text from the plan; the format applies to "
                    "text only, so on another type its test errors and `maintain "
                    "verify` reports it not checked"
                )
                continue
            raise DeclarationError(
                f"'{label}.{name}' declares a date_format, but {source} gives it "
                f"the type {data_type}; a date_format states how text is written, so "
                "declare it on the text column, before the cast, or leave it out"
            )
    return warnings


def _check_ranges(
    declaration: Declaration, files: Mapping[str, str], sql_path: str, cache: Any
) -> list[str]:
    """Check each effective range, including inherited rules on versioned SQL."""
    from sqlglot import exp

    from .drafting import read_declared
    from .partition_window import _projection, time_column_type

    warnings = []
    model = declaration.model
    shared = mv.lookup(mv.cached_version_map(files), model)
    for label, path in _partition_sql_paths(model, files, sql_path):
        prior = read_declared(files, label).get("columns", {})
        columns = {name.lower(): (name, dict(fields)) for name, fields in prior.items()}
        for name, column in declaration.columns.items():
            if shared and label not in mv.column_versions(shared.entry, name):
                # The version excludes this column or supplies its own entry.
                continue
            _, fields = columns.setdefault(name.lower(), (name, {}))
            if column.range is not None:
                fields["range"] = column.range.arguments()
            if column.unit is not None:
                fields["unit"] = column.unit
        for name, fields in columns.values():
            if "range" not in fields:
                continue
            bounds = read_bounds(fields["range"])
            if bounds is None:
                raise DeclarationError(f"{label}.{name}: invalid declared range")
            if (
                str(fields.get("unit")).strip().lower() == "fraction"
                and not bounds.fits_fraction()
            ):
                raise DeclarationError(
                    f"{label}.{name}: fraction range must lie within 0 to 1"
                )
            dtype, source = time_column_type(files, label, path, name, cache)
            expr = _projection(files.get(path, ""), name)
            if isinstance(expr, exp.Alias):
                expr = expr.this
            if isinstance(expr, exp.Literal):
                dtype = "VARCHAR" if expr.is_string else "NUMERIC"
            elif isinstance(expr, exp.Boolean):
                dtype = "BOOLEAN"
            elif isinstance(expr, (exp.Cast, exp.TryCast)):
                dtype = expr.to.sql(dialect="duckdb")
            elif source == "the exploration cache's profile of the model":
                # A previous build says nothing about an edited expression.
                dtype = None
            if dtype and not bounds.accepts(dtype):
                raise DeclarationError(
                    f"{label}.{name}: incompatible range for {dtype}"
                )
            if not dtype:
                warnings.append(
                    f"{label}.{name}: unknown range column type, checked at runtime"
                )
    return warnings


def _check_partitions(
    declaration: Declaration,
    partitions: Any,
    files: Mapping[str, str],
    sql_path: str,
    produced: set[str] | None,
    cache: Any = None,
    warnings: list[str] | None = None,
) -> list[tuple[str, str, str]]:
    """Refuse a ``partitions`` (#1738) an orchestrator could not build: on a
    model dbt does not materialize ``incremental`` (a table or a view rebuilds
    whole, so a window of partitions would replace it with that window), or
    with no ``role: time`` column to cut the window on, or with several and
    none named, or cut on a column the model does not output. Read as the plan
    leaves the files: the declaration's own ``partitions``, else the one the
    model's YAML already states, against the roles the declaration leaves.
    An hour grain on a column whose type is known to be a date is refused too
    (#1739): an hour's window compared with a date selects no row. Where the
    type cannot be read, ``warnings`` says so.

    Returns ``(label, SQL path, time column)`` for each file it governs."""

    from .materialization import materialized

    model = declaration.model
    targets = _partition_sql_paths(model, files, sql_path)
    for label, path in targets:
        how = materialized(files, path, label)
        if how != "incremental":
            which = "" if label == model else f" (its version {label})"
            raise DeclarationError(
                f"'{model}'{which} declares partitions, but dbt materializes it as "
                f"`{how}`; partitions belong on an incremental model, whose run "
                "adds one window of rows (set `materialized='incremental'` first, "
                "or drop `partitions`)"
            )
    versioned = not (len(targets) == 1 and targets[0][0] == model)
    governed: list[tuple[str, str, str]] = []
    for label, path in targets:
        # A version's own columns replace the shared ones, so each version is
        # held to its own time roles and its own SELECT list.
        which = f" (its version {label})" if versioned and label != model else ""
        times = _time_columns(declaration, files, label if versioned else None)
        outputs = (
            select_columns(files[path]) if versioned and path in files else produced
        )
        column = _check_partition_column(
            model, which, partitions, declaration, files, times, outputs, path
        )
        if getattr(partitions.grain, "value", partitions.grain) == "hour":
            _check_hour_grain(model, which, label, path, column, files, cache, warnings)
        governed.append((label, path, column))
    return governed


def _check_hour_grain(
    model: str,
    which: str,
    label: str,
    path: str,
    column: str,
    files: Mapping[str, str],
    cache: Any,
    warnings: list[str] | None,
) -> None:
    """Refuse hourly partitions cut on a date column (#1739): the window an
    hour's run passes (``YYYY-MM-DD HH:MM:SS``) compared with a date reads as
    that date, so every hour's window selects no row. Warn where the column's
    type cannot be read."""

    from .partition_window import time_column_type

    data_type, evidence = time_column_type(files, label, path, column, cache)
    if data_type is None:
        if warnings is not None:
            warnings.append(
                f"'{model}'{which} declares partitions at an hour grain cut on "
                f"'{column}', whose type dex could not read (no data_type in its "
                "YAML, no cast in its SQL, no profile in the exploration cache); "
                "on a date column every hour's window selects no row"
            )
        return
    upper = data_type.upper()
    if upper.startswith("DATE") and "TIME" not in upper:
        raise DeclarationError(
            f"'{model}'{which} declares partitions.grain `hour` cut on '{column}', "
            f"a `{data_type}` column ({evidence}): an hour's window "
            "(`YYYY-MM-DD HH:MM:SS`) compared with a date reads as that date, so "
            "every hour's window selects no row; cut hourly partitions on a "
            "timestamp column, or declare `grain: day`"
        )


def _check_partition_column(
    model: str,
    which: str,
    partitions: Any,
    declaration: Declaration,
    files: Mapping[str, str],
    times: dict[str, str],
    produced: set[str] | None,
    sql_path: str,
) -> str:
    named = partitions.column
    if named is not None:
        if named.lower() not in times:
            stated = _role_of(declaration, files, named)
            role = f"its role is `{stated}`" if stated else "it declares no role"
            raise DeclarationError(
                f"'{model}'{which} declares partitions.column '{named}', but "
                f"{role}; the partitions are cut on a column with role `time`, so "
                f"declare `role: time` on '{named}' or name the model's time column"
            )
        column = named
    elif not times:
        raise DeclarationError(
            f"'{model}'{which} declares partitions, but no column of it has role "
            "`time`; partitions are cut on the model's time column, so declare "
            "`role: time` on it"
        )
    elif len(times) > 1:
        raise DeclarationError(
            f"'{model}'{which} declares partitions and has several columns with "
            f"role `time` ({', '.join(sorted(times.values()))}); name the one the "
            "partitions are cut on as partitions.column"
        )
    else:
        (column,) = times.values()
    if produced is not None and column.lower() not in produced:
        raise DeclarationError(
            f"'{model}'{which} declares partitions cut on '{column}', which its "
            f"SELECT list in {sql_path} does not produce"
        )
    return column


def _partition_sql_paths(
    model: str, files: Mapping[str, str], sql_path: str
) -> list[tuple[str, str]]:
    """Each SQL file whose materialization a ``partitions`` on ``model``
    governs, with the name its config is read under: one version's file for a
    version's label, every version's for a versioned model's shared entry,
    else the model's own file."""

    base, version = mv.split_label(model)
    versioned = mv.lookup(mv.cached_version_map(files), base)
    if versioned is None:
        return [(model, sql_path)]
    items = [versioned.version(version)] if version else list(versioned.versions)
    return [(item.label, item.file) for item in items if item is not None and item.file]


def _retained_partitions(files: Mapping[str, str], model: str) -> Any:
    """The ``partitions`` the model's YAML already states, which a declaration
    that leaves the field out keeps: checked against what that declaration
    changes, as a repeated one would be."""

    from ..semantic_declarations import Partitions
    from .drafting import read_declared

    raw = read_declared(files, model).get("partitions")
    if raw is None:
        return None
    try:
        return Partitions.model_validate(raw)
    except ValueError:
        return None


def _time_columns(
    declaration: Declaration, files: Mapping[str, str], version: str | None = None
) -> dict[str, str]:
    """The model's ``role: time`` columns, lowered to as written: this
    declaration's roles over the ones its YAML already states, read from one
    version's effective entry (its own columns replacing the shared ones)
    where ``version`` names one."""

    out: dict[str, str] = {}
    entries: list[Any] = []
    if version is not None:
        base, v = mv.split_label(version)
        versioned = mv.lookup(mv.cached_version_map(files), base)
        item = versioned.version(v) if versioned and v else None
        if versioned is not None and item is not None:
            entries = [mv.effective_entry(versioned.entry, item.item)]
    else:
        entries = [entry for _label, entry in _entries(files, {declaration.model})]
    for entry in entries:
        for item in entry.get("columns") or []:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                continue
            column_dex = entry_meta(item).get(DEX_META_KEY)
            if isinstance(column_dex, dict) and column_dex.get("role") == "time":
                out[item["name"].lower()] = item["name"]
    for name, column in declaration.columns.items():
        if column.role is None:
            continue
        if column.role is Role.TIME:
            out[name.lower()] = name
        else:
            out.pop(name.lower(), None)
    return out


def _role_of(
    declaration: Declaration, files: Mapping[str, str], name: str
) -> str | None:
    for declared, column in declaration.columns.items():
        if declared.lower() == name.lower() and column.role is not None:
            return column.role.value
    return _yaml_column_role(files, declaration.model, name)


#: Model-level dex keys dbt merges across a version and its shared entry by
#: concatenating lists and merging mappings, so one stated at both levels is read
#: back as neither statement.
_MERGED_KEYS = ("grain", "population", "assumptions", "history", "partitions")


def _version_target(
    declaration: Declaration, files: Mapping[str, str], view: DbtProjectView
) -> tuple[str, set[str] | None, list[str]] | None:
    """Where a declaration on a versioned model lands, and what it may name (#895).

    ``None`` when the declaration names no versioned model. Otherwise the file
    the column checks read (a version's SQL, or the YAML entry for the shared
    entry), the columns the declaration may name, and the files whose SELECT list
    could not be read. ``dim_teams.v2`` names one version; the bare
    ``dim_teams`` names the shared top-level entry every version inherits, so its
    columns are those any version produces and its grain one every version
    produces. A version's file stem (``dim_teams_v2``) is refused with the label,
    because a declaration under that name would create a second, plain entry.
    """

    model = declaration.model
    vmap = mv.cached_version_map(files, view.model_paths)
    base, version = mv.split_label(model)
    versioned = mv.lookup(vmap, base)
    if versioned is None:
        if version is not None and "." in model:
            raise DeclarationError(
                f"'{model}' names a version, and the project declares no versioned "
                f"model '{base}'; declare '{base}' under `models:` with a "
                "`versions:` list first"
            )
        label = mv.label_for_stem(model, vmap)
        if label is not None:
            raise DeclarationError(
                f"'{model}' is the file that builds '{label}', a version of a "
                f'versioned model; declare it as "model": "{label}" so it '
                "renders into that version's entry"
            )
        return None

    model_dex = set(_model_dex(declaration))
    if version is not None:
        item = versioned.version(version)
        if item is None:
            raise DeclarationError(
                f"'{model}' names version {version} of '{versioned.base}', which "
                f"lists versions {', '.join(v.v for v in versioned.versions)}"
            )
        shared = _dex_of(versioned.entry)
        clash = sorted(model_dex & set(shared) & set(_MERGED_KEYS))
        if clash:
            raise DeclarationError(
                f"'{versioned.base}' states {', '.join(clash)} on its shared "
                f"top-level entry, which dbt merges into every version (lists "
                f"concatenated), so a {', '.join(clash)} declared on '{model}' "
                "would be read back as neither. Move it off the shared entry and "
                "declare it on each version instead"
            )
        if item.file is None or not item.file.endswith(".sql"):
            return (versioned.yaml_path, None, [item.file] if item.file else [])
        produced = select_columns(files[item.file])
        return (item.file, produced, [] if produced is not None else [item.file])

    clash = sorted(
        {
            key
            for item in versioned.versions
            for key in _dex_of(item.item)
            if key in model_dex and key in _MERGED_KEYS
        }
    )
    if clash:
        raise DeclarationError(
            f"a version of '{model}' states {', '.join(clash)} itself, and dbt "
            "merges the shared entry into every version (lists concatenated), so "
            f"a {', '.join(clash)} declared on the shared '{model}' would be read "
            "back as neither. Declare it on each version (`<model>.v<N>`) instead"
        )
    union: set[str] = set()
    every: set[str] | None = None
    unread: list[str] = []
    for item in versioned.versions:
        produced = (
            select_columns(files[item.file])
            if item.file is not None and item.file.endswith(".sql")
            else None
        )
        if produced is None:
            unread.append(item.file or versioned.yaml_path)
            continue
        union |= produced
        every = produced if every is None else every & produced
    if unread:
        return (versioned.yaml_path, None, unread)
    missing_grain = [
        g
        for g in declaration.grain or []
        if every is not None and g.lower() not in every
    ]
    if missing_grain:
        raise DeclarationError(
            f"'{model}' is versioned, and a grain declared on its shared entry "
            f"applies to every version, but not every version produces "
            f"{', '.join(missing_grain)}; declare the grain on each version"
        )
    for name, column in declaration.columns.items():
        # A shared continuity's test is inherited by every version (#1461), so
        # each of its keys must be a column every version produces.
        keys = column.continuity.by if column.continuity is not None else []
        missing_keys = [k for k in keys if every is not None and k.lower() not in every]
        if missing_keys:
            raise DeclarationError(
                f"'{model}' is versioned, and a continuity declared on its shared "
                f"entry applies to every version, but not every version produces "
                f"{', '.join(missing_keys)}; declare '{name}''s continuity on each "
                "version"
            )
    return (versioned.yaml_path, union, [])


def _dex_of(node: Any) -> dict[str, Any]:
    dex = entry_meta(node).get(DEX_META_KEY) if isinstance(node, dict) else None
    return dex if isinstance(dex, dict) else {}


def _check_reference(
    model: str,
    column: str,
    target: str,
    files: Mapping[str, str],
    view: DbtProjectView,
    *,
    claim: str | None = None,
) -> list[str]:
    """Refuse a reference whose parent or parent column neither the project nor
    an installed package has, and return the warnings for what could not be
    checked.

    The project is looked up first, so a project override of a package model is
    the parent, as it is for ``ref()``. A package model, seed or snapshot is the
    parent only when the project defines none of that name (#1155): its column
    is checked against the package's SQL where that can be read, and is
    reported as unchecked where it cannot, since a staging model that lists its
    columns through a macro is no reason to refuse a real parent.

    ``claim`` is how the refusal names what made the reference, so a
    ``population.parent`` key reads as that rather than as a column's
    ``references``."""

    said = claim or f"'{model}.{column}' references '{target}'"
    parent, _, parent_column = target.rpartition(".")
    if not parent or not parent_column:
        raise DeclarationError(f"{said}; write the target as <model>.<column>")
    parent_sql = model_sql_path(files, view.model_paths, parent)
    if parent_sql is not None:
        produced = select_columns(files[parent_sql])
        if produced is not None and parent_column.lower() not in produced:
            raise DeclarationError(
                f"{said}, and {parent_sql} does not produce a column '{parent_column}'"
            )
        return []
    if _is_seed_or_snapshot(files, view, parent):
        return []
    packaged = find_package_target(
        view.root,
        parent,
        project_yml=files.get("dbt_project.yml"),
        manifest=view.manifest,
    )
    if packaged is not None:
        if not packaged.enabled:
            raise DeclarationError(
                f"{said}, and {packaged.described()} is disabled in this project's "
                "dbt_project.yml with no project model of that name, so dbt builds "
                "no node called that; name the model that replaces it"
            )
        if packaged.columns is None:
            return [
                f"{said}: the columns of {packaged.described()} could not be read "
                f"({packaged.unread}), so whether it produces '{parent_column}' was "
                "not checked here; `transform build --verify` reads the built "
                "relation"
            ]
        if parent_column.lower() not in packaged.columns:
            raise DeclarationError(
                f"{said}, and {packaged.described()} does not produce a column "
                f"'{parent_column}'"
            )
        return []
    raise DeclarationError(
        f"{said}, and neither the project nor an installed package has a model, "
        f"seed or snapshot named '{parent}'{_source_hint(files, parent)}"
    )


def _source_hint(files: Mapping[str, str], name: str) -> str:
    """A clause saying ``name`` is a source, which a declaration cannot name."""

    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            loaded = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        sources = loaded.get("sources") if isinstance(loaded, dict) else None
        for source in sources if isinstance(sources, list) else []:
            tables = source.get("tables") if isinstance(source, dict) else None
            for table in tables if isinstance(tables, list) else []:
                if isinstance(table, dict) and table.get("name") == name:
                    return (
                        f" ('{name}' is a table of source '{source.get('name')}', "
                        "and a source is not a supported parent: name the staging "
                        "model that selects from it)"
                    )
    return ""


def _check_parent(
    model: str,
    declaration: Declaration,
    parent: Any,
    produced: set[str] | None,
    files: Mapping[str, str],
    view: DbtProjectView,
) -> list[str]:
    """Validate ``population.parent`` (#857): every output key column is one the
    model produces, and every parent column is one the parent produces.

    A parent that is the model itself is refused: a key set always equals
    itself, so the check would prove nothing. A key that is not the declared
    grain is a warning rather than a refusal, since a model may legitimately
    hold one row per parent at a grain written differently, but the check then
    counts entities the grain does not name.
    """

    if parent.model.lower() == model.lower():
        raise DeclarationError(
            f"'{model}' declares itself as its population.parent; name the model, "
            "seed or snapshot its rows are drawn from"
        )
    if produced is not None:
        unknown = [c for c in parent.key if c.lower() not in produced]
        if unknown:
            raise DeclarationError(
                f"'{model}' declares population.parent key column(s) "
                f"{', '.join(unknown)} that its SELECT list does not produce; the "
                "key maps output columns to the parent's"
            )
    warnings: list[str] = []
    for output_column, parent_column in parent.key.items():
        warnings += _check_reference(
            model,
            output_column,
            f"{parent.model}.{parent_column}",
            files,
            view,
            claim=(
                f"'{model}' declares population.parent {parent.model} keyed "
                f"{output_column} -> {parent_column}"
            ),
        )
    grain = [g.lower() for g in declaration.grain or []]
    keys = [k.lower() for k in parent.key]
    if grain and sorted(grain) != sorted(keys):
        return [
            *warnings,
            f"'{model}' declares population.parent keyed on {', '.join(parent.key)} "
            f"but its grain is {', '.join(declaration.grain or [])}; the parent "
            "check counts entities by the key, so the two describe different rows "
            "unless the key is the grain",
        ]
    return warnings


def _check_history(
    model: str,
    declaration: Declaration,
    produced: set[str] | None,
    files: Mapping[str, str],
    view: DbtProjectView,
    cache: Any,
    pii_overrides: Any,
) -> list[str]:
    """Validate a ``history`` block (#1027): a real snapshot, output columns the
    model produces, and a target that is safe to commit. A policy left out is a
    warning, since it is intent still owed rather than a malformed statement."""

    history = declaration.history
    if history is None:  # pragma: no cover - the caller only passes a history
        return []
    if not snapshot_defined(files, history.snapshot, view.snapshot_paths):
        raise DeclarationError(
            f"'{model}' declares history from '{history.snapshot}', and the project "
            "has no snapshot by that name; a temporal contract is verified against "
            "a dbt snapshot's versions"
        )
    measures = history.measures
    named = [
        *history.entity,
        *(
            column
            for column in (
                measures.transition_count,
                measures.latest_target_transition_at,
                measures.first_target_at,
            )
            if column is not None
        ),
    ]
    if produced is not None:
        unknown = [c for c in named if c.lower() not in produced]
        if unknown:
            raise DeclarationError(
                f"'{model}' declares history column(s) {', '.join(unknown)} that its "
                "SELECT list does not produce; `entity` keys and `measures` name "
                "output columns of the model"
            )
    try:
        _check_filters(
            model,
            Population(
                filters=[
                    PopulationFilter(
                        column=history.status.column,
                        includes=[history.status.target],
                    )
                ]
            ),
            cache,
            pii_overrides,
        )
    except DeclarationError as exc:
        raise DeclarationError(
            f"'{model}' declares history on status column "
            f"'{history.status.column}', whose target would be committed to git, "
            f"and the column looks like personal data: {exc}"
        ) from exc

    owed: list[str] = []
    if history.initial_observation is None:
        owed.append("initial_observation (`baseline` or `transition`)")
    if history.null_status is None:
        owed.append("null_status (`ignore` or `state`)")
    if history.population is None:
        owed.append("population (`ever_target` or `all_observed`)")
    timed = measures.latest_target_transition_at or measures.first_target_at
    if timed and (history.time is None or history.time.provenance is None):
        owed.append("time, with its provenance (`business` or `capture`)")
    if owed:
        return [
            f"'{model}' declares history without stating {', '.join(owed)}; Dex "
            "assumes no temporal policy, so verification reports what depends on "
            "it as unchecked"
        ]
    return []


def _is_seed_or_snapshot(
    files: Mapping[str, str], view: DbtProjectView, name: str
) -> bool:
    seed_roots = [PurePosixPath(p) for p in view.seed_paths]
    for path in files:
        candidate = PurePosixPath(path)
        if (
            candidate.suffix == ".csv"
            and candidate.stem == name
            and any(root in candidate.parents for root in seed_roots)
        ):
            return True
    return snapshot_defined(files, name, view.snapshot_paths)


def snapshot_defined(
    files: Mapping[str, str], name: str, snapshot_paths: Iterable[str] | None = None
) -> bool:
    """Whether the project defines a snapshot called ``name``: a ``{% snapshot %}``
    block (under ``snapshot_paths``, where given), or a ``snapshots:`` entry in a
    YAML file, which is how dbt 1.9 and later define one."""

    roots = (
        None if snapshot_paths is None else [PurePosixPath(p) for p in snapshot_paths]
    )
    block = re.compile(rf"{{%-?\s*snapshot\s+{re.escape(name)}\s*-?%}}")
    for path, content in files.items():
        candidate = PurePosixPath(path)
        if candidate.suffix == ".sql":
            placed = roots is None or any(r in candidate.parents for r in roots)
            if placed and block.search(content):
                return True
        elif candidate.suffix in (".yml", ".yaml") and "snapshots" in content:
            try:
                parsed = yaml.safe_load(content)
            except yaml.YAMLError:
                continue
            entries = parsed.get("snapshots") if isinstance(parsed, dict) else None
            if any(
                isinstance(entry, dict) and entry.get("name") == name
                for entry in (entries if isinstance(entries, list) else [])
            ):
                return True
    return False


def _check_filters(
    model: str, population: Population, cache: Any, pii_overrides: Any
) -> None:
    """Refuse a filter list on a column that looks like personal data.

    The seed gate's reasoning, for the same reason: a filter's values are authored
    text that lands in git and stays there. Read from names and types and the
    cache's flags, never from a value.
    """

    from ..explore.profile import classify_pii
    from ..guards import PII_BLOCK_CONFIDENCE

    flagged: dict[str, Any] = {}
    for dataset in getattr(cache, "datasets", None) or []:
        for column in dataset.columns:
            if column.pii is None:
                continue
            known = flagged.get(column.name.lower())
            if known is None or column.pii.confidence > known.confidence:
                flagged[column.name.lower()] = column.pii

    for entry in population.filters:
        if not (entry.includes or entry.excludes):
            continue
        if pii_overrides is not None and f"{model}.{entry.column}" in pii_overrides:
            continue
        detected, provisional = classify_pii(entry.column, "varchar")
        candidates = [
            flag
            for flag in (
                flagged.get(entry.column.lower()),
                None if provisional else detected,
            )
            if flag is not None
        ]
        strongest = max(candidates, key=lambda flag: flag.confidence, default=None)
        if strongest is not None and strongest.confidence >= PII_BLOCK_CONFIDENCE:
            raise DeclarationError(
                f"'{model}' filters its population on '{entry.column}', which looks "
                f"like {strongest.category.value} (confidence "
                f"{strongest.confidence:g}); a filter's values are committed to git, "
                "so state the rule in `population.rule` without listing them. If the "
                f"review says it is not personal data, add `- {{column: "
                f"{model}.{entry.column}}}` under pii_overrides in .dex/config.yml"
            )


def _check_time_field(
    model: str, name: str, column: Any, files: Mapping[str, str], field: str
) -> None:
    """Refuse a ``freshness`` (#1460) or ``continuity`` (#1461) on a column that
    is not the model's declared time: each is read from the values of a date or
    timestamp, and a role other than ``time`` says the column is something
    else. The role is this declaration's, else the one the model's YAML already
    states."""

    role = column.role.value if column.role is not None else None
    if role is None:
        role = _yaml_column_role(files, model, name)
    if role == Role.TIME.value:
        return
    stated = f"its role is `{role}`" if role else "it declares no role"
    raise DeclarationError(
        f"'{model}.{name}' declares {field}, but {stated}; {field} belongs on "
        "the column with role `time` (the event's time or the load time), so "
        f"declare `role: time` on it or move the {field} to that column"
    )


def _check_not_future(
    declaration: Declaration, files: Mapping[str, str], sql_path: str, cache: Any
) -> list[str]:
    """Refuse a ``not_future`` (#2053) with no ``timezone`` on a column known to
    be a date, and warn where the type could not be read. A rule the
    YAML already states is held to the SQL this plan writes wherever the plan
    declares the model, on every version."""

    from ..maintain.freshness import temporal_kind
    from ..semantic_declarations import read_not_future
    from .drafting import read_declared
    from .partition_window import time_column_type

    warnings: list[str] = []
    shared = mv.lookup(mv.cached_version_map(files), declaration.model)
    for label, path in _partition_sql_paths(declaration.model, files, sql_path):
        prior = read_declared(files, label).get("columns", {})
        rules = {
            name.lower(): (name, read_not_future(fields.get("not_future")))
            for name, fields in prior.items()
        }
        for name, column in declaration.columns.items():
            if shared and label not in mv.column_versions(shared.entry, name):
                # The version excludes this column or supplies its own entry.
                continue
            if column.not_future is not None:
                rules[name.lower()] = (name, column.not_future)
        for name, rule in rules.values():
            if rule is None or rule.timezone is not None:
                continue
            data_type, source = time_column_type(files, label, path, name, cache)
            # A profile of the last build does not settle what this SQL gives.
            built = source == "the exploration cache's profile of the model"
            date = data_type is not None and temporal_kind("", data_type) == "date"
            if date and not built:
                raise DeclarationError(
                    f"'{label}.{name}' declares not_future on a date ({source}) "
                    "with no timezone, and which day is today depends on it; "
                    "declare not_future: {timezone: <IANA zone>} (for example "
                    "'Europe/Rome')"
                )
            if date or data_type is None:
                read = (
                    f"{source} says it is a date"
                    if date
                    else "its type could not be read"
                )
                warnings.append(
                    f"'{label}.{name}' declares not_future with no timezone and "
                    f"{read}: a date column needs one, or the generated test "
                    "errors and `maintain verify` leaves the rule unchecked; a "
                    "timestamp with no zone is read as UTC"
                )
    return warnings


def _yaml_column_role(files: Mapping[str, str], model: str, column: str) -> str | None:
    """The role the model's YAML already declares for ``column``, if any."""

    role = _yaml_column_dex(files, model, column).get("role")
    return role if isinstance(role, str) else None


def _yaml_column_dex(
    files: Mapping[str, str], model: str, column: str
) -> dict[str, Any]:
    """The ``config.meta.dex`` the model's YAML already states for ``column``."""

    for _label, entry in _entries(files, {model}):
        for item in entry.get("columns") or []:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                continue
            if item["name"].lower() != column.lower():
                continue
            column_dex = entry_meta(item).get(DEX_META_KEY)
            if isinstance(column_dex, dict):
                return column_dex
    return {}


def _declared_column_roles(files: Mapping[str, str], model: str) -> set[str]:
    """Column names that already have a role in the model's YAML declaration."""
    declared: set[str] = set()

    for _label, entry in _entries(files, {model}):
        for column in entry.get("columns") or []:
            if not isinstance(column, dict) or not isinstance(column.get("name"), str):
                continue

            column_dex = entry_meta(column).get(DEX_META_KEY)
            if isinstance(column_dex, dict) and column_dex.get("role"):
                declared.add(column["name"].lower())

    return declared


def _partial_intent(
    declaration: Declaration,
    produced: set[str] | None,
    declared_columns: set[str] | None = None,
) -> list[str]:
    # A missing model-level field (description, grain, population, assumptions)
    # is warned once per field by `drafting`, which reads the post-change YAML
    # and so also counts what the entry declared before this payload.
    warnings = []

    if produced is not None:
        declared = (
            {column.lower() for column in declaration.columns}
            if declared_columns is None
            else {column.lower() for column in declared_columns}
        )
        undeclared = sorted(column for column in produced if column not in declared)

        if undeclared:
            warnings.append(
                f"'{declaration.model}' produces column(s) {', '.join(undeclared)} "
                "with no declared role"
            )

    for index, assumption in enumerate(declaration.assumptions):
        absent = [
            field
            for field in ("decision", "chosen", "evidence")
            if getattr(assumption, field) is None
        ]
        if absent:
            warnings.append(
                f"'{declaration.model}' assumption {index + 1} has no "
                f"{', '.join(absent)}"
            )

    return warnings


# --- rendering ------------------------------------------------------------------


def render(
    content: str | None,
    declaration: Declaration,
    *,
    notes: list[str] | None = None,
    flagged_tests: list[bool] | None = None,
    render_tests: bool | list[str] = False,
    generated: list[dict[str, Any]] | None = None,
    dialect: str | None = None,
    outputs: frozenset[str] | None = None,
    joins: Any = None,
    history: Any = None,
    monitors: Any = None,
    monitor_rows: list[dict[str, Any]] | None = None,
    monitor_domains: Any = None,
) -> str:
    """``content`` with ``declaration`` spliced into its entry for the model.

    Each key is written by its own splice against a fresh parse of the text the
    previous splice produced, so no offset is ever measured against bytes that
    have since moved. A version label (``dim_teams.v2``) renders into that item
    of the model's ``versions:`` list (#895); ``notes`` collects what a reviewer
    should be told about how (a column forked from the shared entry).

    The built-in tests always render. The generated tests (#1449) render only
    where ``render_tests`` turns their kind on. They are generated from the
    declaration as the entry states it once this one is merged in, not from
    the payload alone, so declaring a description again, or ``transform
    declare`` on a model declared before the switch was on, renders the tests
    the facts already declared imply. ``generated`` collects one row per
    generated test that declaration gives: its model, column, test,
    cadence tag and claim, and a ``status`` of ``added`` or ``already_listed``
    (on), ``not_rendered`` with the ``reason`` or ``listed_while_off`` (off). A
    kind turned on that does not support ``dialect`` (#1451) is
    ``not_rendered`` with the reason ``dialect_unsupported``. ``outputs`` are
    the columns the model's SQL provably outputs (:func:`model_outputs`, or
    ``None`` where unknown): a test reading a column outside them (the column
    it sits under, or a model-level test's grain or parent key) is
    ``not_rendered`` with the reason ``column_not_output`` (#1453, #1454).
    ``joins`` is what the plan read of the model's joins
    (:func:`.join_reading.read_model_joins`), which ``dex_join_coverage`` reads
    (#1456); ``None`` reads none. A generated test already in the YAML is not
    removed by the switch: it decides what renders, not what stays. The one
    removal is a superseded ``dex_freshness``, ``dex_continuity`` or
    ``dex_not_future`` that is
    exactly Dex's render and whose replacement is listed, reported ``retired``
    (#1551; :func:`_retire_stale_column_tests`). A listed
    ``dex_join_coverage`` whose join the model's SQL no longer writes is
    reported ``stale``, with a note, for a reviewer to remove. ``history``
    reads a declared ``history`` block's snapshot for ``dex_temporal_contract``
    (#1458; see :func:`_generated`).

    ``monitors`` is the gate ``monitors.vendor`` opens (#1482; see
    :mod:`.monitors`), or ``None`` where it is unset: the vendor's monitors the
    declaration gives render as model-level tests in the same pass as the
    generated tests, and ``monitor_rows`` collects one ``data.monitors`` row
    per monitor, written or not. ``monitor_domains`` reads a dimension
    column's domain from the exploration cache (#1484; :class:`.monitors.Domains`);
    without it no ``dimension_anomalies`` is planned.
    """

    text = _render(content, declaration, notes, flagged_tests, [])
    watched: list[dict[str, Any]] = []
    if monitors is not None:
        to_write, rows = monitors_mod.decide(
            content,
            _effective(text, declaration),
            monitors,
            outputs,
            dialect,
            monitor_domains,
        )
        watched = [
            # A column monitor (#1485, #1591) renders under its column.
            {"model": declaration.model, "column": m.column, "spec": m.spec()}
            for m in to_write
        ]
        if monitor_rows is not None:
            monitor_rows.extend(rows)
        if notes is not None:
            notes.extend(
                monitors_mod.stale_note(row)
                for row in rows
                if row["status"] == monitors_mod.STALE
            )
            unread = monitors_mod.domain_note(rows)
            if unread is not None and unread not in notes:
                notes.append(unread)
            for note in (
                monitors_mod.deadline_note(rows),
                monitors_mod.sla_quote_note(rows),
            ):
                if note is not None and note not in notes:
                    notes.append(note)
    if not gt.kinds():
        # No kind registered: nothing to generate, so no entry to read back.
        if watched:
            text = _render(
                text,
                Declaration(model=declaration.model),
                notes,
                flagged_tests,
                watched,
            )
        return text
    planned = _generated(
        _effective(text, declaration),
        render_tests,
        dialect,
        outputs,
        joins,
        history=history,
    )
    on = [g for g in planned if g["enabled"]] + watched
    if on:
        # Rendered on their own, after the facts: a bare declaration of the
        # model writes no key, so this pass adds the generated tests only.
        text = _render(
            text, Declaration(model=declaration.model), notes, flagged_tests, on
        )
    if generated is not None and planned:
        generated.extend(_report_rows(content, text, planned))
    if joins is not None and getattr(joins, "read", False):
        for row in _stale_join_tests(content, declaration.model, planned):
            if generated is not None:
                generated.append(row)
            if notes is not None:
                notes.append(_stale_note(row))
    # A freshness that now states a deadline and no lag (#1486) gives no
    # dex_freshness, so one the column lists holds it to a lag it dropped.
    lagless = frozenset(
        name.lower()
        for name, column in declaration.columns.items()
        if column.freshness is not None and column.freshness.max_lag is None
    )
    for test in _STALE_REASONS:
        # Read from the rendered text, not the file as it was: a version that
        # overrides an inherited column carries the shared entry's tests into
        # its own entry (#1551), and the test it carried is stale there.
        stale = _stale_column_tests(
            text,
            declaration.model,
            planned,
            test,
            cleared=lagless if test == gt.FRESHNESS else frozenset(),
        )
        text, rows = _retire_stale_column_tests(text, declaration.model, planned, stale)
        for row in rows:
            if generated is not None:
                generated.append(row)
            if notes is not None:
                notes.append(_stale_note(row))
    if history is not None:
        # A listed dex_temporal_contract the history no longer gives (#1458):
        # a policy, the snapshot, a measure or its column changed, or the
        # history was removed, so the test holds the model to a contract the
        # declaration no longer states.
        for row in _stale_join_tests(
            content,
            declaration.model,
            planned,
            test=gt.TEMPORAL_CONTRACT,
            reason="history_changed",
        ):
            if generated is not None:
                generated.append(row)
            if notes is not None:
                notes.append(_stale_note(row))
    return text


class GeneratedRow(dict):  # type: ignore[type-arg]
    """A ``data.generated_tests`` row that also knows, off the record, which
    relations its test reads (#1462): ``reads``, as :func:`_generated` names
    them. A dict as far as any reader or the envelope can tell, so the row's
    public shape is unchanged; the plan's cost estimate reads ``reads`` and
    a row that lost it (a copy) is read as reading its own model."""

    reads: list[dict[str, Any]] | None = None


def _report_rows(
    content: str | None, text: str, planned: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The ``data.generated_tests`` rows for ``planned``, rendered from
    ``content`` into ``text``."""

    rows: list[dict[str, Any]] = []
    for g in planned:
        row = GeneratedRow(
            {key: g[key] for key in ("model", "column", "test", "cadence", "claim")}
        )
        row.reads = g.get("reads")
        retained = _listed_test(content, g)
        if retained is not None and row.reads is not None:
            # Left as written, so it reads what its own arguments name, which a
            # person may have changed under the same claim (#1462).
            arguments = _arguments_of(retained)
            row.reads = [
                read if "model" in read else {"relation": arguments.get(read["key"])}
                for read in row.reads
            ]
        if g.get("variant") is not None:
            row["variant"] = g["variant"]
        # Read at the test's own place, matched the way rendering matches,
        # so a renamed model's tests elsewhere in the file and a hand-written
        # equivalent are each told apart (#1449).
        listed_before = _listed_at(content, g)
        if g["enabled"]:
            row["status"] = (
                "added"
                if not listed_before and _listed_at(text, g)
                else "already_listed"
            )
        elif listed_before:
            row["status"] = "listed_while_off"
        else:
            row["status"] = "not_rendered"
            row["reason"] = g["off_reason"]
        rows.append(row)
    return rows


# --- tests on a referenced parent (#1457) ---------------------------------------


def _project_references(
    files: Mapping[str, str],
) -> list[tuple[str, str, str, str]]:
    """Every ``references`` the project's YAML declares, as ``(child, column,
    parent, parent column)``, read from each model entry (each version under
    its label, as dbt builds it) in file order."""

    out: list[tuple[str, str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("models") or []:
            if not isinstance(entry, dict):
                continue
            for label, variant in mv.entry_variants(entry):
                for column in variant.get("columns") or []:
                    if not isinstance(column, dict) or not isinstance(
                        column.get("name"), str
                    ):
                        continue
                    dex = entry_meta(column).get(DEX_META_KEY)
                    target = dex.get("references") if isinstance(dex, dict) else None
                    if not isinstance(target, str):
                        continue
                    parent, _, parent_column = target.strip().rpartition(".")
                    if not parent or not parent_column:
                        continue
                    key = (label.lower(), column["name"].lower(), target.lower())
                    if key in seen:
                        continue
                    seen.add(key)
                    out.append((label, column["name"], parent, parent_column))
    return out


def _unique_tested(files: Mapping[str, str], model: str) -> frozenset[str]:
    """The columns of ``model``'s entry that list dbt's ``unique`` test,
    folded to lower case."""

    out: set[str] = set()
    for _label, entry in _entries(files, {model}):
        for column in entry.get("columns") or []:
            if not isinstance(column, dict) or not isinstance(column.get("name"), str):
                continue
            listed = column.get("data_tests") or column.get("tests") or []
            if isinstance(listed, list) and any(_whole_unique(test) for test in listed):
                out.add(column["name"].lower())
    return frozenset(out)


def _whole_unique(test: Any) -> bool:
    """Whether ``test`` is dbt's ``unique`` over every row of the column: one
    with a ``where`` (which dbt applies first, so a key repeated outside it
    goes unseen) or disabled covers nothing. An ``enabled`` other than a
    literal true (a Jinja expression dbt renders per target) is not credited:
    the referenced-key test then renders, rather than no check holding."""

    if _listed_name(test) != "unique":
        return False
    if not isinstance(test, Mapping):
        return True
    body = next(iter(test.values()))
    if not isinstance(body, Mapping):
        return True
    config = body.get("config")
    for scope in (config if isinstance(config, Mapping) else {}, body):
        if scope.get("where") not in (None, ""):
            return False
        if "enabled" in scope and scope["enabled"] is not True:
            return False
    return True


def _parent_unwritable(
    files: Mapping[str, str], view: DbtProjectView, parent: str
) -> str | None:
    """Why ``parent``'s YAML entry cannot hold a test (#1457), or ``None``
    where it can: its project model has an entry under ``models:``."""

    if model_sql_path(files, view.model_paths, parent) is not None:
        if package_documented_overrides(view, files, [parent]):
            return gt.PARENT_IN_PACKAGE
        return None if schema_path(files, parent) is not None else gt.PARENT_UNDECLARED
    if _is_seed_or_snapshot(files, view, parent):
        return gt.PARENT_UNDECLARED
    with contextlib.suppress(Exception):
        packaged = find_package_target(
            view.root,
            parent,
            project_yml=files.get("dbt_project.yml"),
            manifest=view.manifest,
        )
        if packaged is not None:
            return gt.PARENT_IN_PACKAGE
    return gt.PARENT_UNDECLARED


def render_referenced_keys(
    files: Mapping[str, str],
    view: DbtProjectView,
    declared: Iterable[str],
    *,
    render_tests: bool | list[str] = False,
    dialect: str | None = None,
    generated: list[dict[str, Any]] | None = None,
    notes: list[str] | None = None,
    flagged_tests: list[bool] | None = None,
) -> dict[str, str]:
    """The tests a ``references`` implies on its parent (#1457), rendered into
    the parent's YAML entry: ``{path: new content}`` for each file changed.

    Reads every ``references`` in ``files`` (the project as the plan leaves
    it) whose child or parent is among ``declared``, so declaring a child
    renders its parent's test, and declaring the parent renders the tests the
    references declared before it imply. One test per parent column, however
    many children reference it. A parent that cannot hold the test (no
    ``models:`` entry, a seed, a snapshot, a package's model) renders nothing
    and is listed ``not_rendered`` with the reason: Dex never creates an entry
    to hold a test. Each row of ``generated`` names the children under
    ``referenced_by``.
    """

    kinds = [kind for kind in gt.kinds() if kind.on_parent]
    if not kinds:
        return {}
    vmap = mv.cached_version_map(files, view.model_paths)
    wanted = {name.lower() for name in mv.expand(declared, vmap)}
    wanted |= {name.lower() for name in declared}
    # parent (folded) -> (its spelling, {column folded: (spelling, children)})
    parents: dict[str, tuple[str, dict[str, tuple[str, list[str]]]]] = {}
    for child, column, parent, parent_column in _project_references(files):
        # A bare name of a versioned model is the version an unversioned
        # ref() reads, so its test goes on that version alone: on the shared
        # entry every version would inherit it, one the child never joins.
        if mv.split_label(parent)[1] is None:
            versioned = mv.lookup(vmap, parent)
            if versioned is not None and versioned.default_label is not None:
                parent = str(versioned.default_label)
        if child.lower() not in wanted and parent.lower() not in wanted:
            continue
        spelled, columns = parents.setdefault(parent.lower(), (parent, {}))
        _name, children = columns.setdefault(parent_column.lower(), (parent_column, []))
        children.append(f"{child}.{column}")

    out: dict[str, str] = {}
    current = dict(files)
    for spelled, columns in parents.values():
        references = gt.ParentReferences(
            columns={
                name: tuple(sorted(children)) for name, children in columns.values()
            },
            unique_tested=_unique_tested(current, spelled),
        )
        referenced_by = {
            name.lower(): refs for name, refs in references.columns.items()
        }
        blocked = _parent_unwritable(current, view, spelled)
        path = schema_path(current, spelled) if blocked is None else None
        content = current.get(path) if path else None
        stated = (
            _effective(content, Declaration(model=spelled))
            if content
            else Declaration(model=spelled)
        )
        planned = _generated(
            stated,
            render_tests,
            dialect,
            model_outputs(current, view.model_paths, spelled),
            parent_references=references,
        )
        if blocked is not None:
            for g in planned:
                g["enabled"], g["off_reason"] = False, blocked
        text = content
        on = [g for g in planned if g["enabled"]]
        if on and path is not None:
            try:
                text = _render(
                    content, Declaration(model=spelled), notes, flagged_tests, on
                )
            except RewriteError as exc:
                raise DeclarationError(
                    f"dex could not write the {gt.REFERENCED_KEY} test into "
                    f"'{spelled}''s entry in {path} predictably ({exc}); add it by "
                    "hand, then declare again"
                ) from exc
            if text != content:
                current[path] = text
                out[path] = text
        if generated is not None:
            for row in _report_rows(content, text or "", planned):
                row["referenced_by"] = list(
                    referenced_by.get(str(row["column"]).lower(), ())
                )
                generated.append(row)
    return out


#: Why a stale generated column test is kept rather than retired (#1551).
#: ``customized``: it carries something Dex does not render (a severity, a
#: ``where``, another tag or meta key, a name), so it is someone's to remove.
#: ``no_replacement``: nothing generated will check the column's current claim
#: once it goes (the kind is off, the column is not output, a lag was dropped
#: for a deadline). ``shared_yaml``: the list or the test is shared through a
#: YAML alias, so removing it would reach another entry. ``unspliceable``: the
#: list is written in a shape Dex does not splice one item out of.
KEPT_CUSTOMIZED = "customized"
KEPT_NO_REPLACEMENT = "no_replacement"
KEPT_SHARED_YAML = "shared_yaml"
KEPT_UNSPLICEABLE = "unspliceable"

#: What a reviewer is told about a stale test kept for a reason (#1551).
_KEPT_NOTES: Mapping[str, str] = {
    KEPT_CUSTOMIZED: (
        "dex left it in place because it carries configuration dex did not "
        "write (or no claim), so it may be someone's; remove it from the YAML "
        "if it is no longer wanted"
    ),
    KEPT_NO_REPLACEMENT: (
        "dex left it in place because no generated test checks the column's "
        "current claim once it goes (the kind is off, the column is not output, "
        "or the claim gives no test); remove it from the YAML if the old check "
        "is no longer wanted"
    ),
    KEPT_SHARED_YAML: (
        "dex left it in place because its test list is shared through a YAML "
        "alias, so removing it would reach another entry; give the column its "
        "own list and remove it there"
    ),
    KEPT_UNSPLICEABLE: (
        "dex left it in place because its test list is not written in a shape "
        "dex removes one item from; remove it from the YAML by hand"
    ),
}


def _stale_note(row: Mapping[str, Any]) -> str:
    if row["test"] == gt.RANGE:
        return (
            f"{row['model']}.{row['column']}: superseded dex_range "
            f"{row['claim']} is {row['status']} {row.get('kept') or ''}"
        ).strip()
    if row.get("status") == "retired":
        what = {
            gt.FRESHNESS: "lag",
            gt.CONTINUITY: "grain or `by` columns",
            gt.DATE_FORMAT: "date format",
            gt.NOT_FUTURE: "time zone or tolerance",
        }[row["test"]]
        return (
            f"'{row['model']}.{row['column']}': this plan removes the {row['test']} "
            f"test with claim {row['claim']}, which held the column to its old "
            f"{what}, and keeps the test that checks the claim declared now "
            f"(claim {row.get('replaced_by')}); the removed test was exactly as "
            "dex rendered it"
            + (
                f"; only {row['model']} loses it: the shared "
                f"'{mv.split_label(row['model'])[0]}' entry the other versions "
                "inherit keeps its own"
                if mv.split_label(row["model"])[1] is not None
                else ""
            )
        )
    kept = row.get("kept")
    if kept in _KEPT_NOTES and row["test"] in _STALE_REASONS:
        what = {
            gt.FRESHNESS: (
                "freshness it no longer declares (its max_lag changed, or was "
                "dropped for a deadline); it still holds the column to the old lag"
            ),
            gt.CONTINUITY: (
                "continuity it no longer declares (its grain or its `by` columns "
                "changed); it still searches the old buckets"
            ),
            gt.DATE_FORMAT: (
                "date_format it no longer declares; it still holds the column to "
                "the old format"
            ),
            gt.NOT_FUTURE: (
                "not_future it no longer declares (its time zone or its tolerance "
                "changed); it still holds the column to the old limit"
            ),
        }[row["test"]]
        return (
            f"'{row['model']}.{row['column']}' lists a {row['test']} test (claim "
            f"{row['claim']}) for a {what}. {_KEPT_NOTES[kept][0].upper()}"
            f"{_KEPT_NOTES[kept][1:]}"
        )
    if row["test"] == gt.FRESHNESS:
        return (
            f"'{row['model']}.{row['column']}' lists a {gt.FRESHNESS} test (claim "
            f"{row['claim']}) for a freshness it no longer declares (its max_lag "
            "changed, or was dropped for a deadline); it still holds the column "
            "to the old lag, so remove it from the YAML"
        )
    if row["test"] == gt.NOT_FUTURE:
        return (
            f"'{row['model']}.{row['column']}' lists a {gt.NOT_FUTURE} test (claim "
            f"{row['claim']}) for a not_future it no longer declares (its time zone "
            "or its tolerance changed); it still holds the column to the old "
            "limit, so remove it from the YAML"
        )
    if row["test"] == gt.CONTINUITY:
        return (
            f"'{row['model']}.{row['column']}' lists a {gt.CONTINUITY} test (claim "
            f"{row['claim']}) for a continuity it no longer declares (its grain or "
            "its `by` columns changed); it still searches the old buckets, so "
            "remove it from the YAML"
        )
    if row["test"] == gt.DATE_FORMAT:
        return (
            f"'{row['model']}.{row['column']}' lists a {gt.DATE_FORMAT} test (claim "
            f"{row['claim']}) for a date_format it no longer declares; it still "
            "holds the column to the old format, so remove it from the YAML"
        )
    if row["test"] == gt.TEMPORAL_CONTRACT:
        return (
            f"'{row['model']}' lists a {gt.TEMPORAL_CONTRACT} test (claim "
            f"{row['claim']}) the history it declares no longer gives (a policy, "
            "the snapshot, a measure or its column changed, or the history was "
            "removed); it holds the model to a contract the declaration no longer "
            "states, so remove it from the YAML"
        )
    return (
        f"'{row['model']}' lists a {gt.JOIN_COVERAGE} test (claim {row['claim']}) "
        "for a join its SQL no longer writes; it measures inputs the model does "
        "not join, so remove it from the YAML (`transform declare "
        f"{row['model']}` renders the test for the join it writes now)"
    )


def stale_join_tests(
    view: DbtProjectView,
    edits: list[PlanEdit],
    declared: Iterable[str],
    dialect: str | None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """The listed ``dex_join_coverage`` tests a plan leaves stale on the models
    whose SQL it edits without declaring them (#1456): a join is usually
    changed by editing the SQL alone, which renders no declaration, so the
    check :func:`render` runs for a declared model runs here for the rest.
    Returns ``data.generated_tests`` rows (``status: stale``) and a warning
    per row. A model whose new SQL the plan cannot read says nothing: whether
    its join changed is not known."""

    names = {name.lower() for name in declared}
    files = post_change_files(view, edits)
    vmap = mv.cached_version_map(files, view.model_paths)
    # A version's file builds its label (dim_teams_v2.sql is dim_teams.v2),
    # whose YAML is the versioned entry, as undeclared_model_warnings reads it.
    labels = [
        mv.label_for_file(edit.path, vmap) or PurePosixPath(edit.path).stem
        for edit in edits
        if edit.kind is EditKind.MODEL_SQL and edit.op is EditOp.UPSERT
    ]
    edited = [label for label in labels if label.lower() not in names]
    if not edited:
        return [], []
    rows: list[dict[str, Any]] = []
    for model in dict.fromkeys(edited):
        path = schema_path(files, model)
        content = files.get(path) if path else None
        if not content or gt.JOIN_COVERAGE not in content:
            continue
        joins = read_model_joins(files, view.model_paths, model, dialect)
        if not joins.read:
            continue
        stated = _effective(content, Declaration(model=model))
        planned = _generated(
            stated,
            True,
            dialect,
            model_outputs(files, view.model_paths, model),
            joins,
        )
        rows.extend(_stale_join_tests(content, model, planned))
    return rows, [_stale_note(row) for row in rows]


def _stale_join_tests(
    content: str | None,
    model: str,
    planned: list[dict[str, Any]],
    *,
    test: str = gt.JOIN_COVERAGE,
    reason: str = "join_not_in_model",
) -> list[dict[str, Any]]:
    """The ``dex_join_coverage`` tests the model's entry lists whose join no
    longer appears among the joins the plan read (#1456), as
    ``data.generated_tests`` rows with ``status: stale``. Matched by claim, else
    by arguments, as rendering matches a listed test. ``test`` and ``reason``
    ask the same of another model-level kind (#1458: a ``dex_temporal_contract``
    whose claim the declared history no longer gives, ``history_changed``)."""

    node = _listed_entry(content, model)
    if node is None:
        return []
    listed = node.get("data_tests") or node.get("tests") or []
    current = [g["spec"] for g in planned if g["test"] == test and g["enabled"]]
    current += [
        g["spec"]
        for g in planned
        if g["test"] == test
        and not g["enabled"]
        and g["off_reason"] not in (gt.JOIN_UNREAD,)
    ]
    out: list[dict[str, Any]] = []
    for item in listed if isinstance(listed, list) else []:
        if _listed_name(item) != test or not gt.is_generated(item):
            continue
        claims = {claim_of(spec) for spec in current}
        if claim_of(item) in claims or any(
            _arguments_of(item) == _arguments_of(spec) for spec in current
        ):
            continue
        row: dict[str, Any] = {
            "model": model,
            "column": None,
            "test": test,
            "cadence": gt.SCHEDULED,
            "claim": claim_of(item),
            "status": "stale",
            "reason": reason,
        }
        # A temporal test names its measure (#1458), as its rendered row does.
        measure = (_arguments_of(item) or {}).get("measure")
        if isinstance(measure, str):
            row["variant"] = measure
        out.append(row)
    return out


def _listed_entry(content: str | None, model: str) -> Mapping[str, Any] | None:
    """The model's YAML entry in ``content`` as written (a version's item of
    ``versions:`` for a label), or ``None``."""

    if not content:
        return None
    try:
        loaded = yaml.safe_load(content)
    except yaml.YAMLError:
        return None
    base, version = mv.split_label(model)
    entries = loaded.get("models") if isinstance(loaded, Mapping) else None
    node: Any = next(
        (
            e
            for e in entries or []
            if isinstance(e, Mapping) and str(e.get("name", "")).lower() == base.lower()
        ),
        None,
    )
    if node is not None and version is not None:
        node = next(
            (
                item
                for item in node.get("versions") or []
                if isinstance(item, Mapping) and str(item.get("v")) == str(version)
            ),
            None,
        )
    return node if isinstance(node, Mapping) else None


#: The reason a listed column test is stale, and its cadence, per kind.
_STALE_REASONS: Mapping[str, tuple[str, str]] = {
    gt.RANGE: ("range_changed", gt.EVERY_RUN),
    gt.FRESHNESS: ("freshness_changed", gt.EVERY_RUN),
    gt.CONTINUITY: ("continuity_changed", gt.SCHEDULED),
    gt.DATE_FORMAT: ("date_format_changed", gt.EVERY_RUN),
    gt.NOT_FUTURE: ("not_future_changed", gt.EVERY_RUN),
}


def _stale_column_tests(
    content: str | None,
    model: str,
    planned: list[dict[str, Any]],
    test: str,
    cleared: frozenset[str] = frozenset(),
) -> list[dict[str, Any]]:
    """The ``test`` tests a column lists whose claim the declaration no longer
    gives: a ``dex_freshness`` whose ``max_lag`` changed (#1460), a
    ``dex_continuity`` whose grain or ``by`` changed (#1461), a
    ``dex_date_format`` whose format changed (#2052), a ``dex_not_future``
    whose zone or tolerance changed (#2053), so the test still
    holds the column to the old fact. Each is a ``data.generated_tests`` row
    with ``status: stale``, a ``reason`` and the kind's cadence
    (:data:`_STALE_REASONS`). Only the
    columns this declaration gives the kind are read, and ``cleared``, the
    columns it speaks to while giving the kind none (a freshness with a
    deadline and no ``max_lag``, #1486): a column it says nothing about keeps
    what it lists."""

    node = _listed_entry(content, model)
    if node is None:
        return []
    current: dict[str, list[Any]] = {}
    for g in planned:
        if g["test"] == test and g["column"] is not None:
            current.setdefault(str(g["column"]).lower(), []).append(g["spec"])
    for name in cleared:
        current.setdefault(name, [])
    out: list[dict[str, Any]] = []
    for column in node.get("columns") or []:
        if not isinstance(column, Mapping) or not isinstance(column.get("name"), str):
            continue
        specs = current.get(column["name"].lower())
        if specs is None:
            continue
        claims = {claim_of(spec) for spec in specs}
        listed = column.get("data_tests") or column.get("tests") or []
        for item in listed if isinstance(listed, list) else []:
            if _listed_name(item) != test or not gt.is_generated(item):
                continue
            # Matched as rendering matches a listed test: by claim, else by
            # arguments, so a basis-only change (same lag, a test that behaves
            # the same) keeps the listed test rather than calling it stale.
            if claim_of(item) in claims or any(
                _arguments_of(item) == _arguments_of(spec) for spec in specs
            ):
                continue
            out.append(
                {
                    "model": model,
                    "column": column["name"],
                    "test": test,
                    "cadence": _STALE_REASONS[test][1],
                    "claim": claim_of(item),
                    "status": "stale",
                    "reason": _STALE_REASONS[test][0],
                }
            )
    return out


def _retire_stale_column_tests(
    text: str,
    model: str,
    planned: list[dict[str, Any]],
    rows: list[dict[str, Any]],
) -> tuple[str, list[dict[str, Any]]]:
    """``text`` with each stale ``rows`` test Dex can provably replace taken
    out, and the rows as they then stand (#1551).

    A stale ``dex_freshness``, ``dex_continuity`` or ``dex_date_format`` still
    runs as written, so a loosened lag keeps failing the build on the old one. It
    is retired, in the same ``schema_yml`` edit that renders its replacement, only
    where both hold:

    - it is exactly the test Dex renders, claim and all: a claim and nothing
      else Dex would not write, so it is Dex's and nobody configured it;
    - the column lists the test the declaration gives now, so the current
      claim stays checked.

    A retired row reads ``status: retired`` and names the claim that replaces
    it under ``replaced_by``. Anything else stays listed, ``status: stale``,
    with ``kept`` saying why (:data:`KEPT_CUSTOMIZED` and the rest), for a
    reviewer to settle. A hand-written test is never stale to begin with: it
    carries no cadence tag."""

    if not rows:
        return text, rows
    base, version = mv.split_label(model)
    out: list[dict[str, Any]] = []
    for row in rows:
        row = dict(row)
        replacement = next(
            (
                g
                for g in planned
                if g["test"] == row["test"]
                and g["enabled"]
                and g["column"] is not None
                and str(g["column"]).lower() == str(row["column"]).lower()
                and _runs(_listed_test(text, g))
            ),
            None,
        )
        if version is None:
            locate = _column_locator(model, row["column"])
        else:
            locate = _version_column_locator(base, version, row["column"])
        kept, text = _retire_one(text, locate, row, replacement)
        if kept is None:
            row["status"] = "retired"
            row["replaced_by"] = replacement["claim"] if replacement else None
        else:
            row["kept"] = kept
        out.append(row)
    return text, out


def _retire_one(
    text: str,
    locate: Any,
    row: Mapping[str, Any],
    replacement: Mapping[str, Any] | None,
) -> tuple[str | None, str]:
    """``(None, text)`` with the stale test ``row`` names spliced out of the
    located column's list, or ``(why it was kept, text)`` unchanged."""

    root = _compose(text)
    column = locate(root)
    found = _child(column, "data_tests") or _child(column, "tests")
    if found is None:
        return KEPT_UNSPLICEABLE, text
    key, listed = found
    if row["claim"] is None:
        # No claim: nothing says the test is Dex's render of a fact.
        return KEPT_CUSTOMIZED, text
    items = [
        item
        for item in _sequence(listed)
        if claim_of(_node_value(item)) == row["claim"]
        and _listed_name(_node_value(item)) == row["test"]
    ]
    if len(items) != 1:
        # Two tests under one claim: which one is Dex's is not settled, so
        # neither goes.
        return KEPT_CUSTOMIZED, text
    [item] = items
    if not _is_exact_render(
        _node_value(item), row["test"], row["cadence"], row["model"], row["column"]
    ):
        return KEPT_CUSTOMIZED, text
    if replacement is None:
        return KEPT_NO_REPLACEMENT, text
    if _carries_anchor(root, listed) or _paths(root, listed) > 1:
        return KEPT_SHARED_YAML, text
    from .rewrite import _list_item_removal

    try:
        removal = _list_item_removal(text, key, listed, item, row["model"])
    except RewriteError:
        return KEPT_UNSPLICEABLE, text
    return None, splice(text, [removal])


def _runs(test: Any) -> bool:
    """Whether a listed test is there and runs: one whose ``enabled`` is
    anything but a literal true (``false``, or a Jinja expression dbt renders
    per target) is no replacement for a test that runs (#1551)."""

    if not isinstance(test, Mapping) or len(test) != 1:
        return False
    body = next(iter(test.values()))
    if not isinstance(body, Mapping):
        return False
    config = body.get("config")
    for holder in (config if isinstance(config, Mapping) else {}, body):
        if "enabled" in holder and holder["enabled"] is not True:
            return False
    return True


def _is_exact_render(
    test: Any, name: str, cadence: str, model: str, column: str
) -> bool:
    """Whether a listed test is byte for byte what Dex renders for its own claim
    and arguments: the kind's cadence tag, the sampling flag and the claim, with
    no key a person added, and arguments that are the ones its claim was
    derived from, so an edited ``max_lag_seconds`` under the old claim is
    someone's check, not Dex's render (#1551)."""

    claim = claim_of(test)
    if claim is None or not isinstance(test, Mapping) or len(test) != 1:
        return False
    body = test.get(name)
    named = f"{name}_{claim}" if name in (gt.RANGE, gt.DATE_FORMAT) else None
    allowed = {"arguments", "config"} | ({"name"} if named else set())
    if not isinstance(body, Mapping) or set(body) - allowed:
        return False
    arguments = body.get("arguments")
    if arguments is not None and not isinstance(arguments, Mapping):
        return False
    if claim not in _claims_for_arguments(name, model, column, arguments or {}):
        return False
    return test == generated_spec(
        name,
        cadence=cadence,
        claim=claim,
        arguments=arguments or None,
        test_name=named,
    )


def _claims_for_arguments(
    name: str, model: str, column: str, arguments: Mapping[str, Any]
) -> set[str]:
    """Every claim id Dex derives for a ``dex_freshness``, ``dex_continuity`` or
    ``dex_date_format`` rendered with ``arguments`` on ``column``: under the
    model's label and, for a version, under the shared entry's name it may have
    carried the test from; for freshness under either basis, which is in the claim
    and not the arguments. Empty where the arguments are not a shape Dex renders."""

    labels = {model, mv.split_label(model)[0]}
    out: set[str] = set()
    if name == gt.RANGE:
        bounds = read_bounds(arguments)
        if bounds and bounds.arguments() == arguments:
            return {
                claim_id(label, "range", [column], {"check": name, **arguments})
                for label in labels
            }
    if name == gt.FRESHNESS:
        seconds = arguments.get("max_lag_seconds")
        if set(arguments) != {"max_lag_seconds"} or type(seconds) is not int:
            return out
        for label in labels:
            for basis in ("business", "capture"):
                out.add(
                    claim_id(
                        label,
                        "freshness",
                        [column],
                        {"check": name, "max_lag_seconds": seconds, "basis": basis},
                    )
                )
    elif name == gt.NOT_FUTURE:
        seconds = arguments.get("tolerance_seconds", 1)
        zone = arguments.get("timezone", "")
        if (
            set(arguments) - {"timezone", "tolerance_seconds"}
            or type(seconds) is not int
            or seconds <= 0
            or not isinstance(zone, str)
        ):
            return out
        for label in labels:
            out.add(
                claim_id(label, "not_future", [column], {"check": name, **arguments})
            )
    elif name == gt.CONTINUITY:
        grain = arguments.get("grain")
        by = arguments.get("by", [])
        if (
            not isinstance(grain, str)
            or set(arguments) - {"grain", "by"}
            or not isinstance(by, list)
            or not all(isinstance(key, str) for key in by)
        ):
            return out
        for label in labels:
            out.add(
                claim_id(
                    label,
                    "continuity",
                    [column, *sorted(by, key=str.lower)],
                    {
                        "check": name,
                        "grain": grain,
                        "by": sorted(key.lower() for key in by),
                    },
                )
            )
    elif name == gt.DATE_FORMAT:
        stated = read_format(arguments.get("format"))
        if stated is None or set(arguments) != {"format"}:
            return out
        for label in labels:
            out.add(
                claim_id(
                    label, "date_format", [column], {"check": name, "format": [stated]}
                )
            )
    return out


def _render(
    content: str | None,
    declaration: Declaration,
    notes: list[str] | None,
    flagged_tests: list[bool] | None,
    generated: list[dict[str, Any]],
) -> str:
    model = declaration.model
    base, version = mv.split_label(model)
    if version is not None and content is not None:
        return _render_version(
            content,
            declaration,
            base,
            version,
            notes,
            flagged_tests=flagged_tests,
            generated=generated,
        )
    text = _with_entry(content, model)
    entry = lambda root: _model_entry(root, model)  # noqa: E731
    text = _restyle_flow_entry(text, entry)

    if declaration.description is not None:
        text = _set_key(text, entry, "description", declaration.description)
    model_dex = _model_dex(declaration)
    if model_dex:
        text = _set_dex(text, entry, model_dex)

    for name, column in _rendered_columns(declaration, generated).items():
        text = _ensure_column(text, model, name)
        locate = _column_locator(model, name)
        prior = _prior_references(text, locate)
        if column["description"] is not None:
            text = _set_key(text, locate, "description", column["description"])
        if column["dex"]:
            text = _set_dex(text, locate, column["dex"])
        if column["tests"]:
            text, note = _retarget_reference(
                text, locate, (model,), name, prior, column["tests"], model
            )
            if note is not None and notes is not None and note not in notes:
                notes.append(note)
            text, flagged = _add_tests(text, locate, column["tests"])
            if flagged and flagged_tests is not None:
                flagged_tests.append(True)
        _note_disagreement(text, locate, model, name, column, notes)
    model_tests = [g["spec"] for g in generated if g["column"] is None]
    if model_tests:
        text, flagged = _add_tests(text, entry, model_tests)
        if flagged and flagged_tests is not None:
            flagged_tests.append(True)
    return text


def _effective(text: str, declaration: Declaration) -> Declaration:
    """The declaration ``text`` states for the model: what was declared before,
    with ``declaration`` merged in. Falls back to ``declaration`` where the entry
    holds something a declaration would refuse (a hand edit), so a fact written
    by hand can only add tests, never stop the payload's own."""

    from .drafting import read_declared

    stated = read_declared({"schema.yml": text}, declaration.model)
    try:
        return Declaration.model_validate({**stated, "model": declaration.model})
    except ValueError:
        return declaration


def _generated(
    declaration: Declaration,
    render_tests: bool | list[str],
    dialect: str | None = None,
    outputs: frozenset[str] | None = None,
    joins: Any = None,
    parent_references: gt.ParentReferences | None = None,
    history: Any = None,
) -> list[dict[str, Any]]:
    """Every generated test the declaration gives, each with its claim, its
    rendered spec, and whether ``render_tests`` turns its kind on (#1449) on
    ``dialect`` (#1451), for columns the model outputs (#1453, #1454), with
    the joins the plan read for a kind that reads them (#1456).

    ``parent_references`` asks for the other half (#1457): the tests of the
    kinds that check what other models' declarations imply about this one
    (``on_parent``), and only those. Without it, those kinds give nothing.

    ``history`` reads a declared ``history`` block's snapshot (#1458):
    :func:`.history_reading.history_reader`, called as ``history(model,
    history)``. ``None`` reads nothing, and a kind that reads it gives
    nothing."""

    out: list[dict[str, Any]] = []
    model = declaration.model
    for kind in gt.kinds():
        if kind.on_parent != (parent_references is not None):
            continue
        switched = gt.enabled(kind, render_tests)
        on = switched and gt.supports(kind, dialect)
        off_reason = gt.DIALECT_UNSUPPORTED if switched else gt.off_reason(render_tests)
        if kind.on_parent:
            instances = kind.instances(  # type: ignore[call-arg]
                declaration, parent_references
            )
        elif kind.reads_joins:
            instances = kind.instances(declaration, joins)  # type: ignore[call-arg]
        elif kind.reads_history:
            reading = (
                history(model, declaration.history)
                if history is not None and declaration.history is not None
                else None
            )
            instances = kind.instances(declaration, reading)  # type: ignore[call-arg]
        else:
            instances = kind.instances(declaration)
        for instance in instances:
            claim = claim_id(
                model, instance.field, instance.columns, dict(instance.params)
            )
            renders, reason = on, None if on else off_reason
            # The model's columns the test reads: the one it sits under, and
            # the claim's columns (a grain, a parent key, #1454; a
            # continuity's `by` keys, #1461).
            reads = tuple(
                dict.fromkeys(
                    ((instance.column,) if instance.column is not None else ())
                    + tuple(instance.columns)
                )
            )
            if (
                on
                and outputs is not None
                and any(column.lower() not in outputs for column in reads)
            ):
                renders, reason = False, gt.COLUMN_NOT_OUTPUT
            if instance.withheld is not None:
                # A fact only maintain verify judges, as a question (#1455).
                renders, reason = False, instance.withheld
            out.append(
                {
                    "model": model,
                    "column": instance.column,
                    "test": kind.name,
                    "cadence": kind.cadence,
                    "claim": claim,
                    "variant": instance.variant,
                    "enabled": renders,
                    "off_reason": reason,
                    # The relations the test's SQL reads (#1462): the model
                    # it sits on, as itself, and each relation argument as the
                    # ref()/source() text it renders (None where unnamed).
                    "reads": (
                        ([{"model": model}] if kind.reads_model else [])
                        + [
                            {"relation": instance.arguments.get(key), "key": key}
                            for key in kind.relation_arguments
                        ]
                    ),
                    "spec": generated_spec(
                        kind.name,
                        cadence=kind.cadence,
                        claim=claim,
                        arguments=instance.arguments,
                        test_name=(
                            f"{kind.name}_{claim}" if kind.named_by_claim else None
                        ),
                    ),
                }
            )
    return out


def _listed_at(content: str | None, test: Mapping[str, Any]) -> bool:
    """Whether ``content`` lists the generated ``test`` where it belongs: the
    model's entry (or the version's item, for a label), then the column it sits
    under, matched by :func:`_is_listed`."""

    return _listed_test(content, test) is not None


def _listed_test(content: str | None, test: Mapping[str, Any]) -> Any:
    """The entry ``content`` lists for the generated ``test`` where it belongs,
    as :func:`_listed_at` matches it, or ``None``. A listed test is left as
    written, so what it reads is what this entry says (#1462)."""

    if not content:
        return None
    try:
        loaded = yaml.safe_load(content)
    except yaml.YAMLError:
        return None
    base, version = mv.split_label(test["model"])
    entries = loaded.get("models") if isinstance(loaded, Mapping) else None
    node: Any = next(
        (
            e
            for e in entries or []
            if isinstance(e, Mapping) and str(e.get("name", "")).lower() == base.lower()
        ),
        None,
    )
    if node is not None and version is not None:
        item = next(
            (
                item
                for item in node.get("versions") or []
                if isinstance(item, Mapping) and str(item.get("v")) == str(version)
            ),
            None,
        )
        # The version as dbt builds it: inherited columns (and their tests)
        # included, its own overrides and exclusions applied.
        node = mv.effective_entry(node, item) if item is not None else None
    if node is not None and test["column"] is not None:
        node = next(
            (
                c
                for c in node.get("columns") or []
                if isinstance(c, Mapping)
                and str(c.get("name", "")).lower() == test["column"].lower()
            ),
            None,
        )
    if not isinstance(node, Mapping):
        return None
    listed = node.get("data_tests") or node.get("tests") or []
    if not isinstance(listed, list):
        return None
    return _matching(test["spec"], listed)


def _render_version(
    content: str,
    declaration: Declaration,
    base: str,
    version: str,
    notes: list[str] | None,
    flagged_tests: list[bool] | None = None,
    generated: list[dict[str, Any]] | None = None,
) -> str:
    """Render a declaration into one item of ``base``'s ``versions:`` list.

    The version's own ``description`` and ``config.meta.dex`` take the model
    facts, and its own ``columns`` the column facts. A column the version only
    inherits from the shared entry is overridden the way dbt reads an override:
    excluded from the version's ``include``/``exclude`` element and written as
    the version's own entry, carrying the inherited description, tests and meta
    forward, since dbt replaces an inherited column wholesale with a same-named
    version entry and would otherwise also parse its tests twice. A fact the
    inherited entry already states forks nothing.
    """

    item = lambda root: _version_item(root, base, version)  # noqa: E731
    text = _restyle_flow_entry(content, item)
    if item(_compose(text)) is None:
        raise RewriteError(f"it has no version {version} under '{base}'")
    label = f"{base}.v{version}"
    if declaration.description is not None:
        text = _set_key(text, item, "description", declaration.description)
    model_dex = _model_dex(declaration)
    if model_dex:
        text = _set_dex(text, item, model_dex)

    generated = generated or []
    for name, column in _rendered_columns(declaration, generated).items():
        text, owned = _ensure_version_column(text, base, version, name, column)
        if not owned:
            continue
        if owned == "forked" and notes is not None:
            notes.append(
                f"'{label}.{name}' was inherited from the shared '{base}' entry; it "
                f"is now excluded from v{version}'s include/exclude and declared as "
                f"v{version}'s own column, with the inherited description and tests "
                "carried over, so the declared facts apply to this version only"
            )
        locate = _version_column_locator(base, version, name)
        prior = _prior_references(text, locate)
        if column["description"] is not None:
            text = _set_key(text, locate, "description", column["description"])
        if column["dex"]:
            text = _set_dex(text, locate, column["dex"])
        if column["tests"]:
            # A test forked from the shared entry carries the claim it was
            # rendered with there, under the base model's name.
            text, note = _retarget_reference(
                text, locate, (label, base), name, prior, column["tests"], label
            )
            if note is not None and notes is not None and note not in notes:
                notes.append(note)
            text, flagged = _add_tests(text, locate, column["tests"])
            if flagged and flagged_tests is not None:
                flagged_tests.append(True)
        _note_disagreement(text, locate, label, name, column, notes)
    model_tests = [g["spec"] for g in generated if g["column"] is None]
    if model_tests:
        text, flagged = _add_tests(text, item, model_tests)
        if flagged and flagged_tests is not None:
            flagged_tests.append(True)
    return text


def _ensure_version_column(
    text: str, base: str, version: str, name: str, column: dict[str, Any]
) -> tuple[str, str | None]:
    """The version's own entry for ``name``: ``owned``, ``forked``, ``created``,
    or ``None`` where the inherited entry already says everything declared."""

    root = _compose(text)
    if _version_column_locator(base, version, name)(root) is not None:
        return text, "owned"
    entry = _plain(_model_entry(root, base))
    item = _plain(_version_item(root, base, version))
    inherited = next(
        (c for c in mv.inherited_columns(entry, item) if c.get("name") == name),
        None,
    )
    if inherited is None:
        return _append_version_column(text, base, version, {"name": name}), "created"
    if _already_states(inherited, column):
        return text, None
    text = _exclude_from_version(text, base, version, name)
    return _append_version_column(text, base, version, dict(inherited)), "forked"


def _already_states(entry: Mapping[str, Any], column: dict[str, Any]) -> bool:
    """Whether a column entry already carries every fact ``column`` would write."""

    if (
        column["description"] is not None
        and entry.get("description") != column["description"]
    ):
        return False
    dex = _dex_of(entry)
    if any(dex.get(key) != value for key, value in column["dex"].items()):
        return False
    tests = entry.get("data_tests") or entry.get("tests") or []
    listed = [t for t in tests if isinstance(t, (str, dict))]
    return all(_is_listed(spec, listed) for spec in column["tests"])


def _exclude_from_version(text: str, base: str, version: str, name: str) -> str:
    """``text`` with ``name`` no longer inherited by version ``version``."""

    root = _compose(text)
    item_node = _version_item(root, base, version)
    columns = _child(item_node, "columns")
    item = _plain(item_node)
    include, exclude, position = mv.include_exclude(item)
    if isinstance(include, list):
        rewritten: dict[str, Any] = {"include": [c for c in include if c != name]}
    else:
        # A version with no include/exclude element includes everything; it
        # is written as `all`, the spelling dbt documents (an unquoted `*` is
        # a YAML alias).
        written = include if position is not None and include else "all"
        rewritten = {"include": written, "exclude": [*exclude, name]}
    if columns is None:
        return _set_key(
            text, lambda r: _version_item(r, base, version), "columns", [rewritten]
        )
    listed = columns[1]
    if listed.flow_style or not listed.value:
        raise RewriteError(f"version {version}'s `columns:` is not a block list")
    if position is not None:
        node = listed.value[position]
        start, end = _item_span(text, node)
        dash = text[start : node.start_mark.index]
        dash_indent = dash[: len(dash) - len(dash.lstrip(" "))]
        return splice(
            text,
            [
                (
                    start,
                    before_trailing_blanks(text, end),
                    _render_flow_item(rewritten, dash_indent),
                )
            ],
        )
    first = listed.value[0]
    start, _end = _item_span(text, first)
    line = text[start : first.start_mark.index]
    dash_indent = line[: len(line) - len(line.lstrip(" "))]
    return splice(text, [(start, start, _render_flow_item(rewritten, dash_indent))])


def _render_flow_item(value: dict[str, Any], dash_indent: str) -> str:
    """An include/exclude element, with its lists written inline."""

    # One line each; a scalar's dump trails a `...` document end marker.
    pairs = [
        f"{key}: {_dump(v, flow=True).splitlines()[0]}" for key, v in value.items()
    ]
    lines = [f"{dash_indent}- {pairs[0]}\n"]
    lines += [f"{dash_indent}  {pair}\n" for pair in pairs[1:]]
    return "".join(lines)


def _append_version_column(
    text: str, base: str, version: str, column: dict[str, Any]
) -> str:
    """``text`` with ``column`` appended to version ``version``'s own columns."""

    root = _compose(text)
    columns = _child(_version_item(root, base, version), "columns")
    if columns is None or not _sequence(columns[1]):
        return _set_key(
            text, lambda r: _version_item(r, base, version), "columns", [column]
        )
    listed = columns[1]
    if listed.flow_style:
        raise RewriteError(f"version {version}'s `columns:` is written in flow style")
    first = listed.value[0]
    line_start = text.rfind("\n", 0, first.start_mark.index) + 1
    line = text[line_start : first.start_mark.index]
    dash_indent = line[: len(line) - len(line.lstrip(" "))]
    end = max(_item_span(text, node)[1] for node in listed.value)
    at = before_trailing_blanks(text, end)
    prefix = "" if at == 0 or text[at - 1] == "\n" else "\n"
    return splice(text, [(at, at, prefix + _render_item(column, dash_indent))])


def _item_span(text: str, node: Any) -> tuple[int, int]:
    from .rewrite import _entry_span

    return _entry_span(text, node)


def _plain(node: Any) -> dict[str, Any]:
    if node is None:
        return {}
    value = yaml.safe_load(yaml.serialize(node))
    return value if isinstance(value, dict) else {}


def _rendered_columns(
    declaration: Declaration, generated: Iterable[Mapping[str, Any]] = ()
) -> dict[str, dict[str, Any]]:
    """What each column receives: its description, its dex meta, and its tests.

    ``generated`` are the generated tests the switch turned on (#1449); each one
    that sits under a column follows that column's built-ins.

    Each test carries the id of the claim it checks (#1448), derived from the
    declared fact and never from the test's name: a ``null_rule: never``, a
    ``references`` (with the parent it names), and a single-column grain, whose
    ``unique`` and ``not_null`` are two claims since either can fail alone. A
    grain column also declared ``null_rule: never`` has one ``not_null``, and it
    carries the null rule's claim, the fact rendered first.
    """

    out: dict[str, dict[str, Any]] = {}
    model = declaration.model

    def slot(name: str) -> dict[str, Any]:
        return out.setdefault(name, {"description": None, "dex": {}, "tests": []})

    for name, column in declaration.columns.items():
        entry = slot(name)
        entry["description"] = column.description
        entry["dex"] = {
            key: value.value if isinstance(value, Enum) else value
            for key, value in (
                ("role", column.role),
                ("null_rule", column.null_rule),
                ("aggregation", column.aggregation),
                ("additivity", column.additivity),
                ("unit", column.unit),
                ("date_format", column.date_format),
                ("references", column.references),
            )
            if value is not None
        }
        if column.range is not None:
            entry["dex"]["range"] = column.range.arguments()
        if column.freshness is not None:
            entry["dex"]["freshness"] = column.freshness.model_dump(
                mode="json", exclude_none=True
            )
        if column.continuity is not None:
            entry["dex"]["continuity"] = column.continuity.model_dump(mode="json")
        if column.not_future is not None:
            entry["dex"]["not_future"] = column.not_future.model_dump(mode="json")
        if column.null_rule is not None and column.null_rule.strip().lower() == "never":
            entry["tests"].append(
                _unsampled(
                    "not_null",
                    claim=claim_id(model, "null_rule", [name], {"null_rule": "never"}),
                )
            )
        if column.references is not None:
            parent, _, parent_column = column.references.rpartition(".")
            to = mv.ref_call(parent)
            entry["tests"].append(
                _unsampled(
                    "relationships",
                    claim=claim_id(
                        model, "references", [name], {"references": column.references}
                    ),
                    arguments={"to": to, "field": parent_column},
                )
            )

    grain = declaration.grain or []
    if len(grain) == 1:
        tests = slot(grain[0])["tests"]
        for name in ("unique", "not_null"):
            if name not in {_spec_name(spec) for spec in tests}:
                claim = claim_id(model, "grain", grain, {"check": name})
                tests.insert(
                    0 if name == "unique" else 1, _unsampled(name, claim=claim)
                )
    for test in generated:
        if test["column"] is not None:
            slot(test["column"])["tests"].append(test["spec"])
    return out


def _model_dex(declaration: Declaration) -> dict[str, Any]:
    dex: dict[str, Any] = {}
    if declaration.grain:
        dex["grain"] = list(declaration.grain)
    if declaration.population is not None:
        dex["population"] = declaration.population.model_dump(
            mode="json", exclude_none=True, exclude_defaults=True
        )
    if declaration.assumptions:
        dex["assumptions"] = [
            assumption.model_dump(mode="json", exclude_none=True)
            for assumption in declaration.assumptions
        ]
    if declaration.history is not None:
        dex["history"] = declaration.history.model_dump(
            mode="json", exclude_none=True, exclude_defaults=True
        )
    if declaration.partitions is not None:
        dex["partitions"] = declaration.partitions.model_dump(
            mode="json", exclude_none=True
        )
    return dex


# The splices below share one shape: compose the current text, locate a node,
# splice one key, return the new text. A node is located by a function rather
# than held, because every splice moves the bytes after it.


def _model_entry(root: Any, model: str) -> Any:
    for key, node in _mapping(root):
        if key != "models":
            continue
        for entry in _sequence(node):
            if _scalar_value(dict(_mapping(entry)).get("name")) == model:
                return entry
    return None


def _column_locator(model: str, column: str):
    def locate(root: Any) -> Any:
        entry = _model_entry(root, model)
        for item in _sequence(dict(_mapping(entry)).get("columns")):
            if _scalar_value(dict(_mapping(item)).get("name")) == column:
                return item
        return None

    return locate


def _version_item(root: Any, base: str, version: str) -> Any:
    entry = _model_entry(root, base)
    for item in _sequence(dict(_mapping(entry)).get("versions")):
        value = dict(_mapping(item)).get("v")
        if isinstance(value, yaml.ScalarNode) and value.value == version:
            return item
    return None


def _version_column_locator(base: str, version: str, column: str):
    def locate(root: Any) -> Any:
        item = _version_item(root, base, version)
        for entry in _sequence(dict(_mapping(item)).get("columns")):
            if _scalar_value(dict(_mapping(entry)).get("name")) == column:
                return entry
        return None

    return locate


def _compose(text: str) -> Any:
    try:
        return yaml.compose(text)
    except yaml.YAMLError as exc:
        raise RewriteError(
            f"it does not parse as YAML: {exc.__class__.__name__}"
        ) from exc


def _visit_counts(root: Any) -> dict[int, int]:
    """How many times each node of ``root`` is reached: more than once is an
    aliased node."""

    counts: dict[int, int] = {}

    def count(current: Any, seen: set[int]) -> None:
        # every VISIT counts, even one the seen-set skips: an aliased node is
        # precisely one that is reached twice, and a revisit must not be
        # mistaken for a cycle before it is counted
        counts[id(current)] = counts.get(id(current), 0) + 1
        if id(current) in seen:
            return
        seen.add(id(current))
        if isinstance(current, yaml.MappingNode):
            for k, v in current.value:
                count(k, seen)
                count(v, seen)
        elif isinstance(current, yaml.SequenceNode):
            for item in current.value:
                count(item, seen)

    count(root, set())
    return counts


def _carries_anchor(root: Any, node: Any) -> bool:
    """True when the subtree is aliased: used more than once.

    PyYAML resolves an alias to the anchored node object itself, so a node
    that appears more than once in the document is an aliased one: a restyle
    re-renders the subtree from its parsed value, which would drop the
    anchor and break a reference written elsewhere (#1203). Such a mapping
    keeps refusing, with the reason named; an anchor that nothing aliases
    does not, because no reference can break.
    """

    counts = _visit_counts(root)

    def carries(current: Any, seen: set[int]) -> bool:
        if id(current) in seen:
            return False
        seen.add(id(current))
        if counts.get(id(current), 0) > 1:
            return True
        if isinstance(current, yaml.MappingNode):
            return any(carries(k, seen) or carries(v, seen) for k, v in current.value)
        if isinstance(current, yaml.SequenceNode):
            return any(carries(item, seen) for item in current.value)
        return False

    return carries(node, set())


def _restyle_flow_entry(text: str, locate) -> str:
    """``text`` with the located entry restyled from flow style to block style.

    A declaration is written INTO the entry, so a flow-style entry blocks it
    whole: the entry is converted to block style in the same edit instead,
    keeping its keys and values, and every byte outside its span (other
    entries, comments) exactly as the author wrote it (#1203). An entry
    nested in a flow-style list is left untouched: a block entry cannot sit
    inside one, and the downstream refusal names that.
    """

    root = _compose(text)
    node = locate(root)
    if (
        node is None
        or not isinstance(node, yaml.MappingNode)
        or not node.flow_style
        or not node.value
    ):
        return text
    if _carries_anchor(root, node):
        raise RewriteError(
            "the entry is a flow-style mapping that is aliased; a restyle "
            "would break its YAML anchor, rewrite it in block style"
        )
    start, end = _span(node)
    line_start = text.rfind("\n", 0, start) + 1
    prefix = text[line_start:start]
    if prefix.strip() != "-":
        return text
    body = _dump(yaml.safe_load(yaml.serialize(node))).strip("\n")
    lines = body.split("\n")
    indent = " " * len(prefix)
    rendered = lines[0] + "".join(f"\n{indent}{ln}" for ln in lines[1:])
    return splice(text, [(start, end, rendered)])


def _restyle_flow_value(text: str, root: Any, parent: Any, key: str) -> str:
    """``text`` with ``parent``'s flow-style ``key`` value restyled to block.

    A block mapping cannot sit inside a flow one, so the value's own keys and
    values are re-rendered one level under the parent's; every byte outside
    the pair is untouched. An empty flow mapping holds nothing to keep: its
    pair is dropped, and the caller writes the key fresh (#1203).
    """

    found = _child(parent, key)
    if found is None:
        return text
    k, v = found
    if not isinstance(v, yaml.MappingNode) or not v.flow_style:
        return text
    if _carries_anchor(root, v):
        raise RewriteError(
            f"'{key}' is a flow-style mapping that is aliased; a restyle "
            "would break its YAML anchor, rewrite it in block style"
        )
    if not v.value:
        line_start = text.rfind("\n", 0, k.start_mark.index) + 1
        if text[line_start : k.start_mark.index].strip():
            raise RewriteError(f"'{key}' shares its line with the entry's bullet")
        start, end = _pair_span(text, _span(k), v)
        return splice(text, [(start, end, "")])
    body = _dump(yaml.safe_load(yaml.serialize(v))).strip("\n")
    indent = " " * (parent.value[0][0].start_mark.column + 2)
    start, end = _span(v)
    rendered = "\n" + "\n".join(f"{indent}{ln}" for ln in body.split("\n"))
    return splice(text, [(start, end, rendered)])


def _child(mapping: Any, key: str) -> tuple[Any, Any] | None:
    if not isinstance(mapping, yaml.MappingNode):
        return None
    for k, v in mapping.value:
        if isinstance(k, yaml.ScalarNode) and k.value == key:
            return k, v
    return None


def _set_key(text: str, locate, key: str, value: Any) -> str:
    """Write ``key: value`` into the located mapping, replacing any prior value."""

    mapping = locate(_compose(text))
    if not isinstance(mapping, yaml.MappingNode) or not mapping.value:
        raise RewriteError(f"the entry that would hold '{key}' is not a mapping")
    if mapping.flow_style:
        raise RewriteError(
            f"the entry that would hold '{key}' is written in flow style; rewrite it "
            "in block style"
        )
    indent = " " * mapping.value[0][0].start_mark.column
    rendered = _render_pair(key, value, indent)

    found = _child(mapping, key)
    if found is not None:
        k, v = found
        line_start = text.rfind("\n", 0, k.start_mark.index) + 1
        if text[line_start : k.start_mark.index].strip():
            raise RewriteError(f"'{key}' shares its line with the entry's bullet")
        start, end = _pair_span(text, _span(k), v)
        return splice(text, [(start, before_trailing_blanks(text, end), rendered)])

    # A new key goes before `columns:` where there is one, so a model's own
    # description and config read above its column list, the way dbt documents it.
    anchor = _child(mapping, "columns")
    if anchor is not None:
        line_start = text.rfind("\n", 0, anchor[0].start_mark.index) + 1
        if not text[line_start : anchor[0].start_mark.index].strip():
            return splice(text, [(line_start, line_start, rendered)])
    last_key, last_value = mapping.value[-1]
    _start, end = _pair_span(text, _span(last_key), last_value)
    at = before_trailing_blanks(text, end)
    prefix = "" if at == 0 or text[at - 1] == "\n" else "\n"
    return splice(text, [(at, at, prefix + rendered)])


def _set_dex(text: str, locate, dex: dict[str, Any]) -> str:
    """Merge ``dex`` into the located entry's ``config.meta.dex``.

    Shallow: a key the declaration states replaces the one already there, and a
    key it leaves out is kept, so a later partial declaration does not erase an
    earlier one. Only the ``dex`` namespace is rewritten; a PII stamp or any other
    key under ``config.meta`` is untouched.
    """

    text = _restyle_flow_entry(text, locate)
    root = _compose(text)
    node = locate(root)
    plain = yaml.safe_load(yaml.serialize(node)) if node is not None else None
    existing = (entry_meta(plain) or {}).get(DEX_META_KEY)
    merged = {**existing, **dex} if isinstance(existing, dict) else dict(dex)
    if isinstance(existing, dict):
        merged = _merge_population(existing, merged)
    return _set_meta(text, locate, DEX_META_KEY, merged)


def _set_meta(text: str, locate, key: str, value: Any) -> str:
    """Write ``key: value`` under the located entry's ``config.meta``, creating
    ``config`` and ``meta`` where they are missing and restyling either from
    flow to block style. Every other key under ``config.meta`` is untouched, so
    the ``dex`` namespace and a PII stamp (#1100) are written side by side."""

    text = _restyle_flow_entry(text, locate)
    root = _compose(text)
    node = locate(root)
    config = _child(node, "config")
    if (
        config is not None
        and isinstance(config[1], yaml.MappingNode)
        and config[1].flow_style
    ):
        # `config: {...}` written in flow style: the mapping is restyled to
        # block style in the same edit, so the steps below write into a
        # block mapping instead of refusing (#1203). An empty `{}` holds
        # nothing to keep: the pair is dropped and written fresh below.
        text = _restyle_flow_value(text, root, node, "config")
        root = _compose(text)
        node = locate(root)
        config = _child(node, "config")
    if config is None:
        return _set_key(text, locate, "config", {"meta": {key: value}})

    def config_node(r: Any) -> Any:
        found = _child(locate(r), "config")
        return found[1] if found else None

    meta = _child(config[1], "meta")
    if (
        meta is not None
        and isinstance(meta[1], yaml.MappingNode)
        and meta[1].flow_style
    ):
        # `config.meta` in flow style: same restyle, one level down.
        text = _restyle_flow_value(text, root, config[1], "meta")
        root = _compose(text)
        node = locate(root)
        config = _child(node, "config")
        meta = _child(config[1], "meta") if config is not None else None
    if config is not None and not (
        isinstance(config[1], yaml.MappingNode) and config[1].value
    ):
        # `config` is null or empty after the restyles (an only `meta: {}`
        # pair is dropped): writing it fresh keeps nothing that was there,
        # and `_set_key` could not write into a null anyway.
        return _set_key(text, locate, "config", {"meta": {key: value}})
    if meta is None:
        return _set_key(text, config_node, "meta", {key: value})

    def meta_node(r: Any) -> Any:
        found = _child(config_node(r), "meta")
        return found[1] if found else None

    return _set_key(text, meta_node, key, value)


def _merge_population(existing: Mapping[str, Any], merged: dict[str, Any]) -> dict:
    """Keep ``population``'s own keys a later declaration leaves out (#857).

    A model-level key is replaced whole, but ``population`` holds three
    independent statements (a rule, filters, a parent), and a payload that adds
    a parent to a model whose filters were declared earlier would otherwise
    erase the filters. One level, the same rule one level down."""

    before, after = existing.get("population"), merged.get("population")
    if isinstance(before, dict) and isinstance(after, dict) and before is not after:
        merged["population"] = {**before, **after}
    return merged


def _has_sampling_flag(spec: Any) -> bool:
    if isinstance(spec, Mapping):
        for body in spec.values():
            if isinstance(body, Mapping):
                cfg = body.get("config")
                if isinstance(cfg, Mapping):
                    meta = cfg.get("meta")
                    if (
                        isinstance(meta, Mapping)
                        and meta.get("disable_test_samples") is True
                    ):
                        return True
                meta = body.get("meta")
                if (
                    isinstance(meta, Mapping)
                    and meta.get("disable_test_samples") is True
                ):
                    return True
    return False


_BUILTIN_TESTS = ("unique", "not_null", "relationships")


def keep_no_failures_on_personal_columns(
    view: DbtProjectView, edits: list[PlanEdit]
) -> list[PlanEdit]:
    """``edits`` with ``store_failures: false`` on each built-in test a
    declaration added to a column marked as personal data (#1463).

    Run after the PII stamps (#1100), so a mark the same plan writes counts. A
    rendered ``unique``, ``not_null`` or ``relationships`` stays dbt's own
    test, which every tool reads by name; on a column marked as personal data
    its config also turns off stored failures, which would otherwise copy the
    failing values into an audit table. Only a test this plan adds and Dex
    rendered (its exact shape, with a claim) changes: a test the column listed
    before the plan, or anyone's own configuration, is kept as written.
    """

    from .rewrite import is_unsampled_render

    out: list[PlanEdit] = []
    for edit in edits:
        content = edit.new_content
        if (
            edit.kind is not EditKind.SCHEMA_YML
            or edit.op is not EditOp.UPSERT
            or not content
        ):
            out.append(edit)
            continue
        source = view.files.get(edit.path)
        before = _listed_tests(source.content if source is not None else None)
        text = content
        for (model, version, column), tests in _listed_tests(content).items():
            if not tests.personal:
                continue
            earlier = before.get((model, version, column))
            for index, item in enumerate(tests.items):
                name = _listed_name(item)
                if (
                    name not in _BUILTIN_TESTS
                    or claim_of(item) is None
                    or not is_unsampled_render(_without_generated_arguments(item), name)
                    or _keeps_no_failures(item)
                    or (earlier is not None and name in earlier.names)
                ):
                    continue
                if version is None:
                    locate = _column_locator(model, column)
                else:
                    locate = _version_column_locator(model, version, column)
                text = _keep_no_failures(text, locate, index)
        out.append(
            edit if text == content else edit.model_copy(update={"new_content": text})
        )
    return out


class _ListedTests:
    def __init__(self, personal: bool, items: list[Any]) -> None:
        self.personal = personal
        self.items = items
        self.names = {_listed_name(item) for item in items}


def _listed_tests(
    text: str | None,
) -> dict[tuple[str, str | None, str], _ListedTests]:
    """Each column's tests in a schema file, keyed by model, version (``None``
    for the model's own columns) and column, with whether it is marked as
    personal data."""

    from ..guards.pii_meta import says_pii

    if not text:
        return {}
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return {}
    out: dict[tuple[str, str | None, str], _ListedTests] = {}

    def read(model: str, version: str | None, columns: Any) -> None:
        for column in columns if isinstance(columns, list) else []:
            if not isinstance(column, Mapping) or not isinstance(
                column.get("name"), str
            ):
                continue
            listed = column.get("data_tests") or column.get("tests") or []
            out[(model, version, column["name"])] = _ListedTests(
                says_pii(entry_meta(dict(column))),
                listed if isinstance(listed, list) else [],
            )

    models = data.get("models") if isinstance(data, Mapping) else None
    for entry in models if isinstance(models, list) else []:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("name"), str):
            continue
        read(entry["name"], None, entry.get("columns"))
        versions = entry.get("versions")
        for item in versions if isinstance(versions, list) else []:
            if isinstance(item, Mapping) and item.get("v") is not None:
                read(entry["name"], str(item["v"]), item.get("columns"))
    return out


def _without_generated_arguments(test: Any) -> Any:
    """A rendered ``relationships`` test without the ``arguments`` Dex wrote
    for it (``to`` and ``field``, both text), so it compares with the
    argument-free render. Any other argument shape is left in, and the test
    then is not Dex's render."""

    if not isinstance(test, Mapping) or len(test) != 1:
        return test
    [(name, body)] = test.items()
    if name != "relationships" or not isinstance(body, Mapping):
        return test
    arguments = body.get("arguments")
    if (
        not isinstance(arguments, Mapping)
        or set(arguments) != {"to", "field"}
        or not all(isinstance(value, str) for value in arguments.values())
    ):
        return test
    return {name: {key: value for key, value in body.items() if key != "arguments"}}


def _keeps_no_failures(test: Any) -> bool:
    if not isinstance(test, Mapping) or len(test) != 1:
        return False
    body = next(iter(test.values()))
    config = body.get("config") if isinstance(body, Mapping) else None
    return isinstance(config, Mapping) and all(
        config.get(key) == value for key, value in NO_STORED_FAILURES.items()
    )


def _keep_no_failures(text: str, locate: Any, index: int) -> str:
    """``text`` with the keys that store no failures (``store_failures: false``
    and ``store_failures_as: ephemeral``) first in the config of the located
    column's ``index``-th test. A test whose YAML is shared with another
    (aliased itself, or reached through any aliased node above it) is
    left as it is: the keys would reach the other test through the alias. An
    alias on a sibling test does not stop it."""

    root = _compose(text)
    entry = locate(root)
    found = _child(entry, "data_tests") or _child(entry, "tests")
    if found is None or not isinstance(found[1], yaml.SequenceNode):
        return text
    listed = found[1]
    if index >= len(listed.value):
        return text
    item = listed.value[index]
    # More than one path to the test means an alias shares it or a node above
    # it (the column entry, its list, a whole `columns:` block); an anchor
    # inside it would carry the keys to another test.
    if _paths(root, item) > 1 or _carries_anchor(root, item):
        return text
    if not isinstance(item, yaml.MappingNode) or len(item.value) != 1:
        return text
    [(name, body)] = _node_value(item).items()
    config = dict(body.get("config") or {})
    missing = {k: v for k, v in NO_STORED_FAILURES.items() if k not in config}
    hardened = {name: {**body, "config": {**missing, **config}}}
    [(_name_node, body_node)] = item.value
    if listed.flow_style or item.flow_style:
        return splice(text, [(*_span(item), _flow(hardened))])
    if isinstance(body_node, yaml.MappingNode) and body_node.flow_style:
        return splice(text, [(*_span(body_node), _flow(hardened[name]))])
    config_found = _child(body_node, "config")
    if config_found is None or not isinstance(config_found[1], yaml.MappingNode):
        return text
    config_node = config_found[1]
    if config_node.flow_style or not config_node.value:
        return splice(text, [(*_span(config_node), _flow(hardened[name]["config"]))])
    first = config_node.value[0][0]
    line_start = text.rfind("\n", 0, first.start_mark.index) + 1
    if text[line_start : first.start_mark.index].strip():
        return text
    indent = " " * first.start_mark.column
    lines = "".join(
        f"{indent}{key}: {json.dumps(value)}\n" for key, value in missing.items()
    )
    return splice(text, [(line_start, line_start, lines)])


def _add_tests(text: str, locate: Any, specs: list[Any]) -> tuple[str, bool]:
    """Add the tests ``specs`` names to the located column, keeping its own.

    A test the column already lists, by name, is left exactly as the author wrote
    it. An existing list keeps its key (``tests`` or ``data_tests``); a column with
    no list takes the spelling the file already uses.

    Returns the updated text and whether any test with ``disable_test_samples``
    was newly inserted.
    """

    root = _compose(text)
    node = locate(root)
    _refuse_shared_entry(text, root, node)
    found = None
    for key in ("data_tests", "tests"):
        found = _child(node, key)
        if found is not None:
            break
    if found is None:
        updated = _set_key(text, locate, prevailing_test_key(text), specs)
        inserted_flagged = any(_has_sampling_flag(s) for s in specs)
        return updated, inserted_flagged

    if not isinstance(found[1], yaml.SequenceNode):
        raise RewriteError("a column's test list is not a list")
    text = _claim_earlier_renders(text, locate, specs)
    root = _compose(text)
    node = locate(root)
    found = _child(node, "data_tests") or _child(node, "tests")
    if found is None:  # the claims above change no key, so this cannot happen
        raise RewriteError("a column's test list moved while it was claimed")
    key, listed = found
    present = [_node_value(item) for item in _sequence(listed)]
    todo = [spec for spec in specs if not _is_listed(spec, present)]
    if not todo:
        return text, False

    inserted_flagged = any(_has_sampling_flag(s) for s in todo)
    if _paths(root, listed) > 1:
        # A list another column aliases: this column gets its own copy first,
        # then the tests are added to that copy alone (#1496).
        return _add_tests(_unshare_tests(text, key, listed), locate, specs)
    if listed.flow_style:
        end = listed.end_mark.index
        if text[end - 1] != "]":
            raise RewriteError("a column's test list is not closed")
        items = ", ".join(_flow(spec) for spec in todo)
        joiner = ", " if listed.value else ""
        return (
            splice(text, [(end - 1, end - 1, joiner + items)]),
            inserted_flagged,
        )

    # The list's own dashes, from the token stream: an item that is an alias
    # carries the marks of its anchor, which can sit in another column (#1496).
    column = listed.start_mark.column
    dashes = [
        t.start_mark.index
        for t in yaml.scan(text)
        if isinstance(t, yaml.BlockEntryToken)
        and listed.start_mark.index <= t.start_mark.index < listed.end_mark.index
        and t.start_mark.column == column
    ]
    if not dashes:
        raise RewriteError("a column's test list does not start its items with '-'")
    line_start = text.rfind("\n", 0, dashes[0]) + 1
    dash_indent = text[line_start : dashes[0]]
    if dash_indent.strip():
        raise RewriteError(
            "a column's test list does not start its items on their own lines"
        )
    last_key_line = text.rfind("\n", 0, dashes[-1]) + 1
    from ..yaml_spans import block_end

    end = block_end(text, last_key_line, len(dash_indent))
    at = before_trailing_blanks(text, end)
    rendered = "".join(_render_item(spec, dash_indent) for spec in todo)
    prefix = "" if at == 0 or text[at - 1] == "\n" else "\n"
    return splice(text, [(at, at, prefix + rendered)]), inserted_flagged


def _paths(root: Any, target: Any) -> int:
    """How many paths lead from ``root`` to ``target``: more than one when a
    YAML alias or merge key shares it or a node above it, since PyYAML
    resolves an alias to the anchored node itself."""

    memo: dict[int, int] = {}

    def walk(current: Any, above: frozenset[int]) -> int:
        if current is target:
            return 1
        if id(current) in memo:
            return memo[id(current)]
        if id(current) in above:  # a recursive alias: no path through it
            return 0
        below = above | {id(current)}
        if isinstance(current, yaml.MappingNode):
            children = [n for pair in current.value for n in pair]
        elif isinstance(current, yaml.SequenceNode):
            children = current.value
        else:
            children = []
        memo[id(current)] = sum(walk(child, below) for child in children)
        return memo[id(current)]

    return walk(root, frozenset())


def _refuse_shared_entry(text: str, root: Any, node: Any) -> None:
    """Refuse a column whose entry, or an entry above it, is shared through a
    YAML alias or merge key (`<<`): anything written into it would land on
    every entry sharing it (#1496). The list a column holds is unshared
    instead, by ``_unshare_tests``; a shared entry above it is not."""

    if _paths(root, node) < 2:
        return
    collections: dict[int, Any] = {}
    stack = [root]
    while stack:
        current = stack.pop()
        if (
            isinstance(current, yaml.ScalarNode)
            or current.start_mark.index in collections
        ):
            continue
        collections[current.start_mark.index] = current
        if isinstance(current, yaml.MappingNode):
            stack.extend(n for pair in current.value for n in pair)
        else:
            stack.extend(current.value)
    names = sorted(
        f"'&{t.value}'"
        for t in yaml.scan(text)
        if isinstance(t, yaml.AnchorToken)
        and t.start_mark.index in collections
        and _paths(collections[t.start_mark.index], node) > 0
    )
    via = " or ".join(names) if names else "a YAML alias"
    raise RewriteError(
        f"the column's entry is shared with others through {via} (an alias or a "
        "merge key), so a test written into it would land on each of them; give "
        "the column its own entry"
    )


def _unshare_tests(text: str, key: Any, listed: Any) -> str:
    """``text`` with the column's aliased test list made its own (#1496).

    A list another column shares through a YAML alias is not spliced: a test
    added to it would land on every column that aliases it. The column is
    given its own copy instead, the way a flow-style entry is restyled rather
    than refused (#1203). Where it holds an alias, the alias is expanded into
    a flow-style list of the same tests. Where it holds the anchor, the anchor
    moves, with a flow-style copy of the tests, to the first alias of it, so
    every other column parses to the same tests as before.
    """

    tokens = [t for t in yaml.scan(text) if t.start_mark.index >= key.end_mark.index]
    if len(tokens) < 2 or not isinstance(tokens[0], yaml.ValueToken):
        raise RewriteError(f"'{key.value}' is a test list shared through a YAML alias")
    shared = tokens[1]
    copy = "[" + ", ".join(_flow(_node_value(item)) for item in listed.value) + "]"
    span = (shared.start_mark.index, shared.end_mark.index)
    if isinstance(shared, yaml.AliasToken):
        return splice(text, [(*span, copy)])
    if isinstance(shared, yaml.AnchorToken):
        first = next(
            (
                t
                for t in tokens[2:]
                if isinstance(t, (yaml.AliasToken, yaml.AnchorToken))
                and t.value == shared.value
            ),
            None,
        )
        if isinstance(first, yaml.AliasToken):
            mark = (first.start_mark.index, first.end_mark.index)
            start = len(text[: span[0]].rstrip(" "))
            return splice(
                text,
                [(start, span[1], ""), (*mark, f"&{shared.value} {copy}")],
            )
    raise RewriteError(
        f"'{key.value}' is a test list shared through a YAML alias; give the "
        "column its own list"
    )


def _claim_earlier_renders(text: str, locate: Any, specs: list[Any]) -> str:
    """``text`` with a claim id added to each test Dex rendered before claims.

    A listed test is left as written (#1348), with one exception: a test that is
    byte for byte what Dex renders for a spec, flag, arguments and all, but
    carries no claim, is Dex's own earlier render of the same fact, and gains
    that spec's ``config.meta.dex.claim`` and nothing else (#1448). A bare test,
    a test with other arguments or config, and a test that already carries any
    claim are someone's, or a fact since changed, and stay as written (#1350),
    and so does a test whose YAML is aliased elsewhere, which a claim written
    into it would reach through the alias.
    """

    for spec in specs:
        claim = claim_of(spec)
        if claim is None:
            continue
        unclaimed = without_claim(spec)
        root = _compose(text)
        listed = _child(locate(root), "data_tests") or _child(locate(root), "tests")
        if listed is None:
            return text
        index = next(
            (
                i
                for i, item in enumerate(_sequence(listed[1]))
                if isinstance(item, yaml.MappingNode) and _plain(item) == unclaimed
            ),
            None,
        )
        if index is None:
            continue
        item = listed[1].value[index]
        if _carries_anchor(root, listed[1]):
            # An aliased list or item would give this claim to another column or
            # test; the test stays as written rather than claim two facts.
            continue
        [(_name_node, body)] = item.value
        if listed[1].flow_style or item.flow_style:
            # The whole item is Dex's render on one span; restated with the claim.
            text = splice(text, [(*_span(item), _flow(spec))])
        elif isinstance(body, yaml.MappingNode) and body.flow_style:
            text = splice(text, [(*_span(body), _flow(next(iter(spec.values()))))])
        else:

            def body_of(r: Any, index: int = index) -> Any:
                tests = _child(locate(r), "data_tests") or _child(locate(r), "tests")
                return tests[1].value[index].value[0][1] if tests else None

            text = _set_meta(text, body_of, DEX_META_KEY, {CLAIM_KEY: claim})
    return text


#: ``ref('p')``, ``ref("p")``, ``ref('pkg', 'p')`` and ``ref('p', v=2)`` (or
#: ``version=``), read back to the label a ``references`` names.
_REF_CALL = re.compile(
    r"""^\s*ref\(\s*(['"])([^'"]+)\1"""
    r"""(?:\s*,\s*(['"])([^'"]+)\3)?"""
    r"""(?:\s*,\s*(?:v|version)\s*=\s*(?:(['"])([^'"]*)\5|([0-9.]+)))?"""
    r"""\s*\)\s*$"""
)


def _ref_label(to: Any) -> str | None:
    """The model label a ``relationships`` test's ``to:`` names, or ``None``
    for anything but a plain ``ref()`` (a ``source()``, Jinja, a typo)."""

    if not isinstance(to, str):
        return None
    found = _REF_CALL.match(to)
    if found is None:
        return None
    # A package-qualified ref('pkg', 'p') keeps its package, so it never
    # reads as the project's own `p`, which a `references` renders bare.
    name = f"{found.group(2)}.{found.group(4)}" if found.group(4) else found.group(2)
    version = found.group(6) if found.group(5) else found.group(7)
    return f"{name}.v{version}" if version else name


def _reference_of(test: Any) -> str | None:
    """The ``references`` a listed ``relationships`` test checks, read from its
    ``to:`` and ``field:`` (``p.id``), or ``None`` where they are not a plain
    ``ref()`` and a column name."""

    arguments = _arguments_of(test)
    label = _ref_label(arguments.get("to"))
    field = arguments.get("field")
    if label is None or not isinstance(field, str) or not field.strip():
        return None
    return f"{label}.{field.strip()}"


def _same_reference(left: str | None, right: str | None) -> bool:
    return (
        left is not None
        and right is not None
        and left.strip().lower() == right.strip().lower()
    )


def _prior_references(text: str, locate: Any) -> str | None:
    """The ``references`` the located column's YAML states before this
    declaration is written into it."""

    node = locate(_compose(text))
    if node is None:
        return None
    stated = _dex_of(_plain(node)).get("references")
    return stated if isinstance(stated, str) else None


def _reference_spec(specs: list[Any]) -> Any:
    return next(
        (
            spec
            for spec in specs
            if isinstance(spec, Mapping) and _spec_name(spec) == "relationships"
        ),
        None,
    )


def _retarget_reference(
    text: str,
    locate: Any,
    models: tuple[str, ...],
    column: str,
    prior: str | None,
    specs: list[Any],
    label: str,
) -> tuple[str, str | None]:
    """``text`` with Dex's own render of a ``references`` the declaration no
    longer states pointed at the one it does (#1490).

    A listed test is left as written (#1348), with this exception: a
    ``relationships`` test whose claim (#1448) is the claim of a ``references``
    on this column other than the one being declared is Dex's render of a fact
    the declaration has replaced. The old fact is the one the column's YAML
    stated before this declaration, or the one the test's own ``to:`` and
    ``field:`` name; ``models`` are the labels its claim may have been derived
    under (a version's own, and the shared entry it was forked from). Its
    ``to:``, ``field:`` and claim are rewritten in place, so a severity, a
    ``where`` or a name the test carries stays. A test with no claim, a claim
    of any other fact, arguments that are not exactly ``to`` and ``field``, or
    YAML shared through an alias is left as written, and
    :func:`_reference_disagreement` names it. So is a stale render beside a
    test that already checks the declared parent, which the returned note
    names (``label`` is the model as the note writes it).
    """

    spec = _reference_spec(specs)
    new_claim = claim_of(spec)
    if spec is None or new_claim is None:
        return text, None
    declared = spec["relationships"]["arguments"]
    declared_ref = f"{_ref_label(declared['to'])}.{declared['field']}"
    root = _compose(text)
    found = _child(locate(root), "data_tests") or _child(locate(root), "tests")
    if found is None or not isinstance(found[1], yaml.SequenceNode):
        return text, None
    listed = found[1]
    relationships = [
        (index, item, _node_value(item))
        for index, item in enumerate(listed.value)
        if isinstance(item, yaml.MappingNode)
        and len(item.value) == 1
        and _listed_name(_node_value(item)) == "relationships"
    ]
    # A test that already checks the declared parent: pointing a second one
    # there would give dbt two tests of one name (it names a test after its
    # arguments), so the stale render stays, named for a reviewer.
    checking = {
        index
        for index, _item, value in relationships
        if _same_reference(_reference_of(value), declared_ref)
    }
    rewritten: int | None = None
    left: list[str] = []
    for index, item, value in relationships:
        claim = claim_of(value)
        if claim is None or claim == new_claim:
            continue
        olds = {
            old.strip()
            for old in (prior, _reference_of(value))
            if old is not None and not _same_reference(old, declared_ref)
        }
        stale = {
            claim_id(model, "references", [column], {"references": old})
            for model in models
            for old in olds
        }
        if claim not in stale:
            continue
        # Another test already checking the declared parent (the test itself
        # may name it, its arguments edited by hand under the old claim).
        if (checking - {index}) or rewritten is not None:
            left.append(_reference_of(value) or sorted(olds)[0])
            continue
        if _paths(root, item) > 1 or _carries_anchor(root, item):
            continue
        updated = _respell_reference(text, locate, index, declared, new_claim)
        if updated is not None:
            text, rewritten = updated, index
    if not left:
        return text, None
    return text, (
        f"'{label}.{column}' lists the relationships test dex rendered for "
        f"references {', '.join(sorted(set(left)))} beside one that checks "
        f"{declared_ref}; it was left as written, so the build still tests the "
        "parent it names: remove it"
    )


def _tests_of(root: Any, locate: Any) -> Any:
    found = _child(locate(root), "data_tests") or _child(locate(root), "tests")
    return found[1] if found is not None else None


def _respell_reference(
    text: str, locate: Any, index: int, declared: Mapping[str, str], claim: str
) -> str | None:
    """``text`` with the ``to:``, ``field:`` and claim scalars of the located
    column's ``index``-th test, a ``relationships`` test, replaced, or ``None``
    where its shape is not the one Dex renders (arguments other than ``to``
    and ``field``, or a claim it cannot find).

    Each scalar keeps its quoting style; where the new value does not read
    back as written in that style (a comma in a flow list, a ``: ``), all
    three are written double-quoted instead."""

    item = _tests_of(_compose(text), locate).value[index]
    [(_name, body)] = item.value
    arguments = _child(body, "arguments")
    if arguments is None or not isinstance(arguments[1], yaml.MappingNode):
        return None
    keys = {_scalar_value(k) for k, _v in arguments[1].value}
    if keys != {"to", "field"}:
        return None
    targets: list[tuple[Any, str]] = []
    for key in ("to", "field"):
        node = _child(arguments[1], key)[1]  # type: ignore[index]
        if not isinstance(node, yaml.ScalarNode):
            return None
        targets.append((node, declared[key]))
    claim_node = None
    for holder in (_child(body, "config"), None):
        meta = _child(holder[1], "meta") if holder is not None else _child(body, "meta")
        dex = _child(meta[1], DEX_META_KEY) if meta is not None else None
        hit = _child(dex[1], CLAIM_KEY) if dex is not None else None
        if hit is not None and isinstance(hit[1], yaml.ScalarNode):
            claim_node = hit[1]
            break
    if claim_node is None:
        return None
    targets.append((claim_node, claim))
    expected = _node_value(item)
    [(name, body_value)] = expected.items()
    body_value["arguments"] = {**body_value["arguments"], **declared}
    config = body_value.get("config")
    for meta in (
        config.get("meta") if isinstance(config, dict) else None,
        body_value.get("meta"),
    ):
        dex = meta.get(DEX_META_KEY) if isinstance(meta, dict) else None
        if isinstance(dex, dict) and CLAIM_KEY in dex:
            dex[CLAIM_KEY] = claim
            break
    for quoted in (False, True):
        edits = [
            (node.start_mark.index, node.end_mark.index, _scalar(new, node, quoted))
            for node, new in targets
        ]
        candidate = splice(text, edits)
        try:
            tests = _tests_of(yaml.compose(candidate), locate)
        except yaml.YAMLError:
            continue
        if (
            tests is not None
            and index < len(tests.value)
            and _node_value(tests.value[index]) == {name: body_value}
        ):
            return candidate
    return None


def _scalar(value: str, node: Any, quoted: bool) -> str:
    """``value`` written in the style of the scalar ``node`` it replaces: plain
    stays plain and single-quoted stays single-quoted unless ``quoted`` asks
    for a double-quoted scalar, which reads back as written in any context."""

    if quoted or node.style == '"':
        return json.dumps(value)
    if node.style == "'":
        return "'" + value.replace("'", "''") + "'"
    return value


def _note_disagreement(
    text: str,
    locate: Any,
    label: str,
    column: str,
    rendered: Mapping[str, Any],
    notes: list[str] | None,
) -> None:
    note = _reference_disagreement(
        text, locate, label, column, rendered["dex"].get("references")
    )
    if note is not None and notes is not None and note not in notes:
        notes.append(note)


def _reference_disagreement(
    text: str, locate: Any, label: str, column: str, references: str | None
) -> str | None:
    """A warning where the located column declares ``references`` and lists a
    ``relationships`` test that checks another parent and none that checks it
    (#1490): Dex leaves a test it did not render as written, so dbt would test
    the parent the test names, not the one declared."""

    if references is None:
        return None
    node = locate(_compose(text))
    listed = _plain(node).get("data_tests") or _plain(node).get("tests") or []
    tests = [
        test
        for test in (listed if isinstance(listed, list) else [])
        if _listed_name(test) == "relationships"
    ]
    if not tests or any(
        _same_reference(_reference_of(test), references) for test in tests
    ):
        return None
    named = sorted(
        {_reference_of(test) or "a parent dex cannot read" for test in tests}
    )
    return (
        f"'{label}.{column}' declares references {references}, but the "
        f"relationships test it lists checks {', '.join(named)}, so the build "
        f"tests that parent and not {references}; dex rewrites only a test "
        "carrying the claim of the reference it replaced, and leaves this one as "
        "written (written by hand, or for another fact): point its `to:` and "
        "`field:` at the declared parent, or remove it so the next declaration "
        "renders the test"
    )


def _node_value(node: Any) -> Any:
    return yaml.safe_load(yaml.serialize(node))


def _matching(spec: Any, listed: list[Any]) -> Any:
    """The item of ``listed`` that :func:`_is_listed` matches ``spec`` to, or
    ``None``."""

    for test in listed:
        if _is_listed(spec, [test]):
            return test
    return None


def _is_listed(spec: Any, listed: list[Any]) -> bool:
    """Whether a test list already holds ``spec``.

    A built-in is matched by name, so a test the column lists under that name is
    left exactly as written (#1348). A generated test (#1449) is matched by its
    claim, wherever it was renamed, or by the same test with the same arguments,
    which dbt would build into the same node: one kind can check two facts on
    one model (two population filters), so its name alone says nothing.
    """

    if monitors_mod.is_monitor(spec):
        # A vendor monitor (#1482): its name, without the vendor's namespace,
        # and the timestamp column it watches.
        return any(monitors_mod.matches(spec, test) for test in listed)
    name = _spec_name(spec)
    if not gt.is_generated(spec):
        return any(_listed_name(test) == name for test in listed)
    claim = claim_of(spec)
    arguments = _arguments_of(spec)
    for test in listed:
        if claim is not None and claim_of(test) == claim:
            return True
        if _listed_name(test) == name and _arguments_of(test) == arguments:
            return True
    return False


def _listed_name(test: Any) -> str:
    if isinstance(test, str):
        return test
    if isinstance(test, Mapping) and len(test) == 1:
        return str(next(iter(test)))
    return ""


def _arguments_of(test: Any) -> dict[str, Any]:
    """A test's arguments, under ``arguments:`` or at the top of its body (the
    spelling before dbt 1.10), and nothing of its config, name or description."""

    if not isinstance(test, Mapping) or len(test) != 1:
        return {}
    body = next(iter(test.values()))
    if not isinstance(body, Mapping):
        return {}
    out = {
        key: value
        for key, value in body.items()
        if key not in ("arguments", "config", "name", "description", "meta", "tags")
    }
    nested = body.get("arguments")
    if isinstance(nested, Mapping):
        out.update(nested)
    return out


def _spec_name(spec: Any) -> str:
    return spec if isinstance(spec, str) else next(iter(spec))


# --- creating an entry ----------------------------------------------------------


def _default_schema_path(sql_path: str, model: str) -> str:
    """Where the scaffold would put ``model``'s YAML: beside its SQL, named for it."""

    directory = PurePosixPath(sql_path).parent if sql_path else PurePosixPath("models")
    return str(directory / f"{model}.yml")


def _with_entry(content: str | None, model: str) -> str:
    """``content`` holding an entry for ``model``, adding one only if it has none."""

    if content is None or not content.strip():
        return "version: 2\n\nmodels:\n" + _render_item({"name": model}, "  ")
    root = _compose(content)
    if _model_entry(root, model) is not None:
        return content
    models = _child(root, "models")
    if models is None or not _sequence(models[1]):
        if models is not None:
            raise RewriteError("its `models:` key holds no list to add an entry to")
        prefix = "" if content.endswith("\n") else "\n"
        return content + prefix + "models:\n" + _render_item({"name": model}, "  ")
    listed = models[1]
    if listed.flow_style:
        raise RewriteError("its `models:` list is written in flow style")
    first = listed.value[0]
    line_start = content.rfind("\n", 0, first.start_mark.index) + 1
    line = content[line_start : first.start_mark.index]
    dash_indent = line[: len(line) - len(line.lstrip(" "))]
    from .rewrite import _entry_span

    end = max(_entry_span(content, item)[1] for item in listed.value)
    at = before_trailing_blanks(content, end)
    prefix = "" if at == 0 or content[at - 1] == "\n" else "\n"
    return splice(
        content, [(at, at, prefix + _render_item({"name": model}, dash_indent))]
    )


def _ensure_column(text: str, model: str, column: str) -> str:
    """``text`` with a column entry for ``column`` under ``model``."""

    if _column_locator(model, column)(_compose(text)) is not None:
        return text
    anchored = column_anchor(text, model)
    if anchored is not None:
        at, indent = anchored
        bullet = indent[: len(indent) - len(indent.lstrip(" "))]
        return splice(text, [(at, at, _render_item({"name": column}, bullet))])
    return _set_key(
        text, lambda root: _model_entry(root, model), "columns", [{"name": column}]
    )


# --- YAML text ------------------------------------------------------------------


class _Dumper(yaml.SafeDumper):
    """Block YAML with sequences indented under their key, the way dbt docs read."""

    def increase_indent(self, flow: bool = False, indentless: bool = False) -> Any:
        return super().increase_indent(flow, False)


def _dump(value: Any, *, flow: bool = False) -> str:
    return yaml.dump(
        value,
        Dumper=_Dumper,
        default_flow_style=flow,
        sort_keys=False,
        allow_unicode=True,
        width=10_000,
    )


def _render_pair(key: str, value: Any, indent: str) -> str:
    return "".join(f"{indent}{line}\n" for line in _dump({key: value}).splitlines())


def _render_item(value: Any, dash_indent: str) -> str:
    return "".join(f"{dash_indent}{line}\n" for line in _dump([value]).splitlines())


def _flow(spec: Any) -> str:
    if isinstance(spec, str):
        return spec
    return _dump(spec, flow=True).strip()


# --- reading decisions back -----------------------------------------------------


def _carries_declaration(files: Mapping[str, str], model: str) -> bool:
    return any(
        isinstance(entry_meta(entry).get(DEX_META_KEY), dict)
        for _label, entry in _entries(files, {model})
    )


def _entries(
    files: Mapping[str, str], models: set[str]
) -> Iterable[tuple[str, dict[str, Any]]]:
    """``(name, entry)`` for each model entry ``models`` names.

    A version is read as dbt builds it (its effective entry, under its label),
    so a name a version answers to (the label, the bare versioned name, or the
    version's file stem) yields what that version declares (#895).
    """

    wanted = mv.expand(models, mv.cached_version_map(files))
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("models") or []:
            if not isinstance(entry, dict):
                continue
            for label, variant in mv.entry_variants(entry):
                if label in wanted:
                    yield label, variant


def decisions(files: Mapping[str, str], models: Iterable[str]) -> list[dict[str, Any]]:
    """Every assumption declared on ``models``, as the project's YAML records it.

    Read from ``config.meta.dex.assumptions`` rather than from any payload, so a
    plan, the apply that writes it and a later build all report the same list.
    Each vendor monitor Dex wrote from a declaration (#1482) is an entry too,
    read from the test's own ``config.meta.dex.monitor``: it names the
    ``monitor`` and the declaration ``field`` and carries no ``column``.
    """

    out: list[dict[str, Any]] = []
    for label, entry in _entries(files, set(models)):
        dex = entry_meta(entry).get(DEX_META_KEY)
        # The vendor monitors Dex wrote from the declaration (#1482), each
        # with the field it came from, read from the tests themselves, after
        # the model's own assumptions.
        monitored = monitors_mod.decisions(label, entry)
        if not isinstance(dex, dict):
            out.extend(monitored)
            continue
        for assumption in dex.get("assumptions") or []:
            if not isinstance(assumption, dict):
                continue
            out.append(
                {
                    "model": label,
                    "decision": assumption.get("decision"),
                    "chosen": assumption.get("chosen"),
                    "evidence": assumption.get("evidence"),
                    **(
                        {"column": assumption["column"]}
                        if isinstance(assumption.get("column"), str)
                        else {}
                    ),
                    **(
                        {"detail": assumption["detail"]}
                        if isinstance(assumption.get("detail"), str)
                        and assumption["detail"].strip()
                        else {}
                    ),
                }
            )
        out.extend(monitored)
    return out


def touched_models(edits: Iterable[PlanEdit], declared: Iterable[str] = ()) -> set[str]:
    """The models a set of edits writes SQL or YAML for, plus any declared."""

    models = set(declared)
    for edit in edits:
        if edit.op is not EditOp.UPSERT or edit.new_content is None:
            continue
        if edit.kind is EditKind.MODEL_SQL and edit.path.endswith(".sql"):
            models.add(PurePosixPath(edit.path).stem)
        elif edit.kind in (EditKind.SCHEMA_YML, EditKind.SEMANTIC_YML):
            for block in yaml_blocks(edit.new_content):
                if block.form == "yaml_model_entry":
                    models.add(block.name)
    return models
