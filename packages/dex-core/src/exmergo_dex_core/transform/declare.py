"""Declarations for models that already exist (#501): ``transform declare``.

A declaration (#491) is written for the models a plan creates or edits, and the
draft (#493) measures most of one from the cache and the SQL. A project that
predates both has no declarations, and nothing adds them unasked: on a project
of thousands of models an unrequested backfill is a diff nobody reviews. This is
the opt-in: select existing models, and one plan proposes what dex already
measured about each of them.

Three rules hold throughout:

- **Only what is absent.** A field the model's YAML already states is never
  proposed, so a model a human declared keeps every word of it, and a second run
  after the plan is applied proposes nothing for the same model.
- **Only facts that hold as a declaration.** The grain, a ``key`` or
  ``foreign_key`` role, a ``references`` that resolves to something in this
  project, and ``semi_additive`` for a running total. A unit shape is a
  hypothesis from a value range, and a profile with no NULL is not a rule that
  NULL never occurs, so both stay in ``data.declarations.<model>.drafted`` as
  evidence and are never written. Intent (description, population, assumptions)
  is never drafted; it comes from the payload or it is listed as missing.
- **Named, not scanned.** Everything here reads the repository and the cache. A
  relation the cache has not profiled is named with the command that would
  profile it, and nothing is opened to find out more.

Every selected model is either proposed or skipped with a reason, and the plan is
capped so a project-wide selector stays reviewable. Skipped models do not count
against the cap, so applying a plan and running the same selector again moves on
to the next batch.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from .. import model_scope
from .. import model_versions as mv
from . import declarations as declarations_mod
from . import pii_tags
from .declarations import Declaration, DeclarationError
from .rewrite import RewriteError

#: Models proposed per plan. A plan is a diff somebody reads; past a couple of
#: dozen models it stops being one.
MAX_MODELS = 25


@dataclass
class Selection:
    """The models a selector names, in the order they are considered."""

    models: list[str] = field(default_factory=list)
    skipped: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class Proposal:
    """What ``transform declare`` will write for one model, and why."""

    model: str
    path: str
    declaration: Declaration
    fields: dict[str, Any] = field(default_factory=dict)
    supplied: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"model": self.model, "path": self.path}
        out["fields"] = self.fields
        if self.supplied:
            out["supplied"] = self.supplied
        return out


@dataclass
class Outcome:
    proposals: list[Proposal] = field(default_factory=list)
    skipped: list[dict[str, Any]] = field(default_factory=list)
    elided: list[str] = field(default_factory=list)


# --- the selector -----------------------------------------------------------------


def select_models(
    view: Any, objects: Iterable[str] | None, root: Path | None = None
) -> Selection:
    """The models ``objects`` names, the way ``maintain verify`` reads them.

    Model names, repeatable and comma-separated, or in one quoted argument
    separated by spaces, case-insensitive; none at all selects every model. Read
    from the repository alone, so no compile is needed. Unlike ``verify``, a name
    that matches nothing is reported rather than dropped: a declaration that
    silently did not happen reads like one that did.
    """

    files = {path: source.content for path, source in view.files.items()}
    sql = _model_files(files, view.model_paths)
    vmap = mv.cached_version_map(files, view.model_paths)
    by_name = {Path(path).stem.lower(): Path(path).stem for path in sql}

    wanted = model_scope.model_names(objects)
    selection = Selection()
    names: list[str] = []
    if not wanted:
        # A version is declared under its label (#895), whichever file builds it.
        names = list(
            dict.fromkeys(mv.label_for_file(p, vmap) or Path(p).stem for p in sql)
        )
    else:
        for name in dict.fromkeys(wanted):
            labels = mv.resolve(name, vmap)
            if labels is not None:
                if not labels:
                    base = mv.split_label(name)[0]
                    model = mv.lookup(vmap, base)
                    listed = ", ".join(v.v for v in model.versions) if model else ""
                    selection.skipped.append(
                        {
                            "model": name,
                            "reason": "not_a_model",
                            "detail": (
                                f"'{base}' lists versions {listed}, and no version "
                                f"named by '{name}'"
                            ),
                        }
                    )
                names.extend(label for label in labels if label not in names)
                continue
            found = by_name.get(name.lower())
            if found is None:
                selection.skipped.append(_unmatched(name, view, root))
            elif found not in names:
                names.append(found)
    # An override of a model its package documents takes the package's YAML
    # entry, and dbt allows it no entry of its own, so nothing is proposed for
    # it (#1161).
    overrides = declarations_mod.package_documented_overrides(view, files, names)
    for name in names:
        override = overrides.get(name)
        if override is None:
            selection.models.append(name)
            continue
        selection.skipped.append(
            {
                "model": name,
                "reason": "package_documented",
                "missing": [],
                "detail": (
                    f"it overrides the model {override.package} documents in "
                    f"{override.package_entry}; dbt applies that entry to the "
                    "override and allows it no YAML entry of its own, so it "
                    "takes no declaration"
                ),
            }
        )
    return selection


def _model_files(files: Mapping[str, str], model_paths: Iterable[str]) -> list[str]:
    roots = [PurePosixPath(p) for p in model_paths]
    return sorted(
        path
        for path in files
        if PurePosixPath(path).suffix == ".sql"
        and any(root in PurePosixPath(path).parents for root in roots)
    )


def _unmatched(name: str, view: Any, root: Path | None) -> dict[str, Any]:
    if root is not None:
        for configured in view.model_paths:
            base = root / configured
            if not base.is_dir():
                continue
            for path in base.rglob("*.py"):
                if path.stem.lower() == name.lower():
                    return {
                        "model": name,
                        "reason": "python_model",
                        "detail": (
                            f"{path.relative_to(root).as_posix()} is a Python model; "
                            "dex drafts from SQL only"
                        ),
                    }
    where = ", ".join(view.model_paths)
    return {
        "model": name,
        "reason": "not_a_model",
        "detail": f"no model named '{name}' is defined under {where}",
    }


# --- what to propose --------------------------------------------------------------


def propose(
    view: Any,
    models: list[str],
    supplied: list[Declaration],
    *,
    draft: Callable[[str], tuple[dict[str, Any] | None, list[str]]],
    cap: int,
    render_tests: bool | list[str] = False,
    dialect: str | None = None,
    monitors: Any = None,
    monitor_domains: Any = None,
) -> Outcome:
    """Each model's proposal, or the reason it has none, up to ``cap`` proposals.

    ``draft`` returns one model's ``drafted``/``declared``/``missing`` entry for
    the project as it stands. ``supplied`` is the payload's own declarations,
    which win field by field over anything drafted and are considered first.
    ``monitors`` is the vendor monitors' gate (#1482), or ``None``: a model
    declared before ``monitors.vendor`` was set still owes its monitors.
    ``monitor_domains`` reads the cache's domains of its dimension columns
    (#1484).
    """

    files = {path: source.content for path, source in view.files.items()}
    by_model = {d.model.lower(): d for d in supplied}
    order = [m for m in models if m.lower() in by_model] + [
        m for m in models if m.lower() not in by_model
    ]
    outcome = Outcome()
    # The project as each accepted proposal leaves it, so two models declared in
    # one shared file are rendered one after the other, the way the plan will.
    rendered = dict(files)
    # The Elementary PII tag a model's personal-data columns owe (#1487), on
    # the same gate as the monitors, or ``None`` where none is written.
    tag_name = _pii_tag(monitors, files)

    for index, model in enumerate(order):
        given = by_model.get(model.lower())
        if len(outcome.proposals) >= cap and given is None:
            outcome.elided = order[index:]
            break
        entry, _warnings = draft(model)
        if entry is None and given is None:
            outcome.skipped.append(
                {
                    "model": model,
                    "reason": "sql_unreadable",
                    "detail": "dex could not read the model's SQL to draft from it",
                }
            )
            continue
        entry = entry or {"drafted": {}, "declared": {}, "missing": []}
        fields, payload = _absent_facts(entry, rendered, view)
        if given is not None:
            payload, supplied_fields = _merge(payload, given)
        else:
            supplied_fields = []
        if (
            not fields
            and not supplied_fields
            and not _owes_generated_tests(model, rendered, view, render_tests, dialect)
            and not _owes_monitors(
                model, rendered, view, monitors, dialect, monitor_domains
            )
            and not _owes_pii_tags(model, rendered, tag_name)
        ):
            # Whether anything would have been proposed had nothing been declared
            # yet: that separates a model already complete from one dex has no
            # measured fact for.
            candidates, _ = _absent_facts({**entry, "declared": {}}, rendered, view)
            outcome.skipped.append(
                _why_nothing(model, entry, complete=bool(candidates))
            )
            continue

        declaration = Declaration.model_validate({"model": model, **payload})
        sql_path = declarations_mod.model_sql_path(rendered, view.model_paths, model)
        path = declarations_mod.schema_path(
            rendered, model
        ) or declarations_mod._default_schema_path(sql_path or "", model)
        try:
            if given is None:
                # A drafted fact the declaration check would refuse is a draft
                # that does not fit this model, not a reason to refuse the batch.
                declarations_mod._check(
                    declaration,
                    rendered,
                    view,
                    cache=None,
                    pii_overrides=None,
                    dialect=dialect,
                )
            generated: list[dict[str, Any]] = []
            monitor_rows: list[dict[str, Any]] = []
            text = declarations_mod.render(
                rendered.get(path),
                declaration,
                render_tests=render_tests,
                generated=generated,
                dialect=dialect,
                outputs=declarations_mod.model_outputs(
                    rendered, view.model_paths, model, dialect=dialect
                ),
                joins=declarations_mod.read_model_joins(
                    rendered, view.model_paths, model, dialect
                ),
                history=declarations_mod.history_reader(view, rendered),
                monitors=monitors,
                monitor_rows=monitor_rows,
                monitor_domains=monitor_domains,
            )
            # The tests a references implies on its parent (#1457), which the
            # plan renders into the parent's entry: owed by this model as a
            # parent, or as a child naming one.
            referenced = declarations_mod.render_referenced_keys(
                {**rendered, path: text},
                view,
                [model],
                render_tests=render_tests,
                dialect=dialect,
                generated=generated,
            )
        except (RewriteError, DeclarationError) as exc:
            if given is not None and isinstance(exc, DeclarationError):
                raise
            outcome.skipped.append(
                {
                    "model": model,
                    "reason": "not_writable",
                    "detail": f"{path}: {exc}",
                }
            )
            continue
        tagged: list[dict[str, Any]] = []
        if tag_name is not None:
            text, tag_row = pii_tags.tag_entry(text, model, tag_name)
            tagged = [
                c for c in (tag_row or {}).get("columns", []) if c["status"] == "added"
            ]
            switch_owed = (
                tag_row is not None
                and pii_tags.switch_status(rendered.get("dbt_project.yml"))
                == pii_tags.SWITCH_ABSENT
            )
        else:
            switch_owed = False
        if text == rendered.get(path) and not referenced and not switch_owed:
            outcome.skipped.append(_why_nothing(model, entry, complete=True))
            continue
        rendered[path] = text
        rendered.update(referenced)
        added = [
            {k: row[k] for k in ("test", "column", "cadence", "claim")}
            # A test on another model (the parent a references names) says so.
            | ({"model": row["model"]} if row["model"] != model else {})
            for row in generated
            if row["status"] == "added"
        ]
        if added:
            # Not a measured fact: the tests the declared facts imply, which
            # `declarations.render_tests` turns on (#1449).
            fields = {
                **fields,
                "generated_tests": {
                    "value": added,
                    "evidence": "declared facts; declarations.render_tests",
                },
            }
        retired = [
            {k: row[k] for k in ("test", "column", "claim", "replaced_by", "reason")}
            for row in generated
            if row["status"] == "retired"
        ]
        if retired:
            # Not a measured fact: the generated tests the declared facts no
            # longer give, each replaced by the one they give now (#1551).
            fields = {
                **fields,
                "retired_tests": {
                    "value": retired,
                    "evidence": "declared facts; declarations.render_tests",
                },
            }
        watched = [
            {k: row[k] for k in ("test", "column", "arguments", "field")}
            for row in monitor_rows
            if row["status"] == "added"
        ]
        if watched:
            # The vendor monitors the declared time column implies, which
            # `monitors.vendor` turns on (#1482).
            fields = {
                **fields,
                "monitors": {
                    "value": watched,
                    "evidence": "declared facts; monitors.vendor",
                },
            }
        if tagged or switch_owed:
            # The Elementary tag each personal-data column owes, which
            # `monitors.vendor` turns on (#1487): not a measured fact either.
            fields = {
                **fields,
                "pii_tags": {
                    "value": {
                        "tag": tag_name,
                        "columns": [c["column"] for c in tagged],
                        "switch": switch_owed,
                    },
                    "evidence": "PII marks; monitors.vendor",
                },
            }
        outcome.proposals.append(
            Proposal(
                model=model,
                path=path,
                declaration=declaration,
                fields=fields,
                supplied=supplied_fields,
            )
        )
    return outcome


def _absent_facts(
    entry: dict[str, Any], files: Mapping[str, str], view: Any
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The drafted facts the model does not yet declare.

    Returns them twice: as evidence (``{value, evidence}`` per field, for the
    envelope) and as a declaration payload (plain values, for the plan).
    """

    drafted = entry.get("drafted") or {}
    declared = entry.get("declared") or {}
    stated = {
        name.lower(): (name, facts)
        for name, facts in (declared.get("columns") or {}).items()
    }
    evidence: dict[str, Any] = {}
    payload: dict[str, Any] = {}

    grain = drafted.get("grain") or {}
    if grain.get("value") and not declared.get("grain"):
        evidence["grain"] = {"value": grain["value"], "evidence": grain["evidence"]}
        payload["grain"] = list(grain["value"])

    columns_evidence: dict[str, Any] = {}
    columns_payload: dict[str, Any] = {}
    for name, facts in (drafted.get("columns") or {}).items():
        written_name, existing = stated.get(name.lower(), (name, {}))
        out_evidence: dict[str, Any] = {}
        out_payload: dict[str, Any] = {}
        role = (facts.get("role") or {}).get("value")
        if role and not existing.get("role"):
            out_evidence["role"] = facts["role"]
            out_payload["role"] = role
        effective_role = existing.get("role") or role
        reference = (facts.get("references") or {}).get("value")
        if (
            reference
            and not existing.get("references")
            and effective_role in (None, "foreign_key")
            and _resolves(reference, files, view)
        ):
            out_evidence["references"] = facts["references"]
            out_payload["references"] = reference
        additivity = (facts.get("additivity") or {}).get("value")
        if additivity and not existing.get("additivity"):
            out_evidence["additivity"] = facts["additivity"]
            out_payload["additivity"] = additivity
        if out_payload:
            columns_evidence[written_name] = out_evidence
            columns_payload[written_name] = out_payload
    if columns_payload:
        evidence["columns"] = columns_evidence
        payload["columns"] = columns_payload
    return evidence, payload


def _resolves(reference: str, files: Mapping[str, str], view: Any) -> bool:
    """Whether ``references`` names something a relationships test can ``ref()``.

    A join to a raw source table is verified evidence, but a declaration's
    ``references`` renders ``ref('<parent>')``, so it is proposed only once a
    model, seed or snapshot of this project, or of a package it installs
    (#1155), stands for the parent.
    """

    parent, _, column = reference.rpartition(".")
    if not parent or not column:
        return False
    if declarations_mod.model_sql_path(files, view.model_paths, parent) is not None:
        return True
    if declarations_mod._is_seed_or_snapshot(files, view, parent):
        return True
    from .package_targets import find_package_target

    packaged = find_package_target(
        view.root,
        parent,
        project_yml=files.get("dbt_project.yml"),
        manifest=getattr(view, "manifest", None),
    )
    return (
        packaged is not None
        and packaged.enabled
        and (packaged.columns is None or column.lower() in packaged.columns)
    )


def _owes_generated_tests(
    model: str,
    files: Mapping[str, str],
    view: Any,
    render_tests: bool | list[str],
    dialect: str | None = None,
) -> bool:
    """Whether the model's declared facts imply a generated test its YAML does
    not list yet, with ``render_tests`` turning it on (#1449): a model declared
    before the switch was on, which has no fact left to propose. Or one it lists
    that they no longer give and dex can retire (#1551)."""

    if render_tests is False or render_tests == []:
        return False
    sql_path = declarations_mod.model_sql_path(files, view.model_paths, model)
    path = declarations_mod.schema_path(files, model)
    if path is None or sql_path is None:
        return False
    generated: list[dict[str, Any]] = []
    try:
        declarations_mod.render(
            files.get(path),
            Declaration(model=model),
            render_tests=render_tests,
            generated=generated,
            dialect=dialect,
            outputs=declarations_mod.model_outputs(
                files, view.model_paths, model, dialect=dialect
            ),
            joins=declarations_mod.read_model_joins(
                files, view.model_paths, model, dialect
            ),
            history=declarations_mod.history_reader(view, files),
        )
    except (RewriteError, DeclarationError):
        return False
    # A superseded test dex can retire is owed too (#1551): a model whose lag
    # changed before retirement existed still runs the old test beside the new.
    if any(row["status"] in ("added", "retired") for row in generated):
        return True
    # What other models' references imply about this one (#1457): a parent
    # declared before the switch was on owes the test on its referenced key.
    referenced: list[dict[str, Any]] = []
    try:
        declarations_mod.render_referenced_keys(
            files,
            view,
            [model],
            render_tests=render_tests,
            dialect=dialect,
            generated=referenced,
        )
    except (RewriteError, DeclarationError):
        return False
    return any(row["status"] == "added" for row in referenced)


def _pii_tag(monitors: Any, files: Mapping[str, str]) -> str | None:
    """The tag a personal-data column owes, or ``None`` where the gate
    writes none (#1487)."""

    from .monitors import ELEMENTARY, NOT_INSTALLED

    if (
        monitors is None
        or monitors.vendor != ELEMENTARY
        or monitors.package == NOT_INSTALLED
    ):
        return None
    return pii_tags.project_tag(files.get("dbt_project.yml"))[0]


def _owes_pii_tags(model: str, files: Mapping[str, str], tag_name: str | None) -> bool:
    """Whether a model with no fact left to propose still owes its personal-data
    columns the Elementary tag (#1487)."""

    if tag_name is None:
        return False
    path = declarations_mod.schema_path(files, mv.split_label(model)[0])
    return path is not None and pii_tags.owes(
        files.get(path), model, files.get("dbt_project.yml")
    )


def _owes_monitors(
    model: str,
    files: Mapping[str, str],
    view: Any,
    monitors: Any,
    dialect: str | None = None,
    domains: Any = None,
) -> bool:
    """Whether the model's declaration gives a vendor monitor its YAML does not
    list yet, with the gate open (#1482): a model declared before
    ``monitors.vendor`` was set, which has no fact left to propose."""

    if monitors is None or not monitors.open:
        return False
    sql_path = declarations_mod.model_sql_path(files, view.model_paths, model)
    path = declarations_mod.schema_path(files, model)
    if path is None or sql_path is None:
        return False
    rows: list[dict[str, Any]] = []
    try:
        declarations_mod.render(
            files.get(path),
            Declaration(model=model),
            outputs=declarations_mod.model_outputs(
                files, view.model_paths, model, dialect=dialect
            ),
            dialect=dialect,
            monitors=monitors,
            monitor_rows=rows,
            monitor_domains=domains,
        )
    except (RewriteError, DeclarationError):
        return False
    return any(row["status"] == "added" for row in rows)


def unwritten_monitor_notes(
    models: Iterable[str],
    view: Any,
    monitors: Any,
    dialect: str | None = None,
    domains: Any = None,
) -> list[str]:
    """Why a monitor the declarations give was not written, for models with
    nothing left to propose (#1484): a dimension column the cache holds no
    count for is not owed, so the model is skipped, and only this note says
    which profile would settle it. Reads the repository and the cache only."""

    from .monitors import domain_note

    if monitors is None or not monitors.open or domains is None:
        return []
    files = {path: source.content for path, source in view.files.items()}
    rows: list[dict[str, Any]] = []
    for model in models:
        path = declarations_mod.schema_path(files, model)
        if path is None:
            continue
        try:
            declarations_mod.render(
                files.get(path),
                Declaration(model=model),
                outputs=declarations_mod.model_outputs(
                    files, view.model_paths, model, dialect=dialect
                ),
                dialect=dialect,
                monitors=monitors,
                monitor_rows=rows,
                monitor_domains=domains,
            )
        except (RewriteError, DeclarationError):
            continue
    note = domain_note(rows)
    return [note] if note is not None else []


def _merge(
    payload: dict[str, Any], given: Declaration
) -> tuple[dict[str, Any], list[str]]:
    """``payload`` with the supplied declaration laid over it, field by field."""

    stated = given.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
    stated.pop("model", None)
    merged = dict(payload)
    names: list[str] = []
    for key, value in stated.items():
        if key == "columns":
            columns = {k: dict(v) for k, v in (merged.get("columns") or {}).items()}
            lowered = {k.lower(): k for k in columns}
            for column, facts in value.items():
                target = lowered.get(column.lower(), column)
                columns.setdefault(target, {}).update(facts)
                names.extend(f"columns.{column}.{fact}" for fact in facts)
            merged["columns"] = columns
        else:
            merged[key] = value
            names.append(key)
    return merged, names


_NOT_PROFILED = "the cache has not profiled it"


def _why_nothing(
    model: str, entry: dict[str, Any], *, complete: bool = False
) -> dict[str, Any]:
    drafted = entry.get("drafted") or {}
    missing = list(entry.get("missing") or [])
    unprofiled = [
        i
        for i in drafted.get("inputs") or []
        if not i.get("profiled") and i.get("relation")
    ]
    out: dict[str, Any] = {"model": model}
    if complete:
        out["reason"] = "complete"
        out["detail"] = "the model already declares every fact dex can draft for it" + (
            "; intent nobody has supplied is listed under `missing`" if missing else ""
        )
    elif unprofiled:
        out["reason"] = "unprofiled_inputs"
        # The drafter's own reason where it says more than "not profiled": no
        # cache at all, or a name matching several relations.
        reasons = list(
            dict.fromkeys(i.get("reason") or _NOT_PROFILED for i in unprofiled)
        )
        # An input no command can profile (#893) is stated with its reason and
        # left out of the commands, rather than named with one that fails.
        commands = [i["command"] for i in unprofiled if i.get("command")]
        out["detail"] = (
            "nothing was drafted from "
            + ", ".join(i["relation"] for i in unprofiled)
            + ": "
            + "; ".join(reasons)
            + (
                ". Run " + ", ".join(f"`{c}`" for c in commands) + " and declare again"
                if commands
                else ""
            )
        )
        out["commands"] = commands
    elif drafted.get("incomplete"):
        out["reason"] = "sql_unreadable"
        out["detail"] = "; ".join(drafted["incomplete"])
    else:
        out["reason"] = "nothing_drafted"
        out["detail"] = (
            "the cache proves no key, verified join or running total for this "
            "model's columns, so there is no measured fact to propose"
        )
    if missing:
        out["missing"] = missing
    return out
