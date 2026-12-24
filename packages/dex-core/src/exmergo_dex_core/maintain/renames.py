"""A rename a person confirmed, handed back to reconcile (#2054).

A drop and an add of one type is what a rename looks like from metadata, and only a
person knows which it was. ``relation.old=new`` is their answer. It is held to the
stored drift report before anything is planned: the report has to say that column may
have been renamed, to that name, against the baseline reconcile reads. The edits are
then the ones any column rename needs (:mod:`..transform.propagate`), rooted at the
relation that changed.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from ..cache import match_identifier
from ..dbt_project import DbtProjectView, backed_relation_names
from ..errors import DexError, RequestError
from .advisory_codes import AdvisoryCode
from .covered import source_relations
from .drift import DriftFinding
from .drift_codes import DriftCode
from .reconcile import Proposal
from .snapshot import Snapshot

if TYPE_CHECKING:
    from ..transform.plans import PlanEdit

_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

#: How a connector stores a name written without quotes. One stored any other way
#: has to be quoted wherever it is read, which dex does not write.
_FOLDED: dict[str, Callable[[str], str]] = {
    "snowflake": str.upper,
    "postgres": str.lower,
    "redshift": str.lower,
}


class ConfirmedRename(NamedTuple):
    """One confirmed rename: its finding, and the drop and the add it explains."""

    finding: DriftFinding
    old: str
    new: str
    halves: tuple[DriftFinding, ...]

    @property
    def identifier(self) -> str:
        return self.finding.identifier or ""

    @property
    def finding_ids(self) -> list[str]:
        return [self.finding.finding_id, *(f.finding_id for f in self.halves)]

    @property
    def change(self) -> str:
        return f"{self.identifier}.{self.old} -> {self.new}"


class RenamePlan(NamedTuple):
    """What the confirmed renames ask of the project. ``view`` reads as the project
    will once ``edits`` are applied, for the rest of the drift to be planned over."""

    proposals: list[Proposal]
    edits: list[PlanEdit]
    warnings: list[str]
    view: Any
    #: The renames the project already reflects, or never named.
    absorbed: list[ConfirmedRename]


def confirm(
    given: Sequence[str], reported: Iterable[DriftFinding], drift_class: str | None
) -> list[ConfirmedRename]:
    """``given`` as the findings it answers. Raises ``RequestError`` for any that
    answers none, so a stale or mistyped confirmation plans nothing."""

    if drift_class not in (None, "schema"):
        raise RequestError(
            f"a rename is a schema finding, and only the {drift_class} axis was asked "
            "for. Nothing was planned; drop the class or name `schema`"
        )
    reported = list(reported)
    open_renames = [f for f in reported if f.code == "possible_rename"]
    confirmed: dict[str, ConfirmedRename] = {}
    problems: list[str] = []
    for text in given:
        try:
            rename = _confirm_one(text, open_renames, reported)
        except ValueError as exc:
            problems.append(str(exc))
            continue
        same = [
            c
            for c in confirmed.values()
            if c.identifier == rename.identifier
            and (c.old == rename.old) != (c.new == rename.new)
        ]
        if same:
            problems.append(
                f"'{text}' and {same[0].change} name one column twice; each old "
                "column has one new name"
            )
            continue
        confirmed[rename.finding.finding_id] = rename
    if problems:
        raise RequestError(
            "; ".join(problems)
            + ". Nothing was planned. Re-run `maintain check` if the report is out "
            "of date"
        )
    return list(confirmed.values())


def _confirm_one(
    text: str, open_renames: list[DriftFinding], reported: list[DriftFinding]
) -> ConfirmedRename:
    left, equals, new = (part.strip() for part in text.partition("="))
    relation, dot, old = left.rpartition(".")
    if not (equals and dot and relation and old and new):
        raise ValueError(
            f"'{text}' is not a rename: write it `<relation>.<old column>=<new column>`"
        )
    known = sorted({f.identifier for f in open_renames if f.identifier})
    matches = match_identifier(relation, known)
    on_column = [
        f
        for f in open_renames
        if f.identifier in matches
        and str(f.data.get("renamed_from")).casefold() == old.casefold()
    ]
    # Two columns that differ only in case are told apart by the exact spelling.
    exact = [f for f in on_column if f.data.get("renamed_from") == old]
    on_column = exact or on_column
    if not on_column:
        offered = "; ".join(f.detail for f in open_renames[:10]) or "none"
        raise ValueError(
            f"no possible rename of '{old}' on '{relation}' in the drift report "
            f"(it holds: {offered})"
        )
    if len(on_column) > 1:
        named = ", ".join(f"{f.identifier}.{f.data['renamed_from']}" for f in on_column)
        raise ValueError(f"'{left}' names more than one column: {named}")
    finding = on_column[0]
    candidates = finding.data.get("candidates") or [finding.data.get("renamed_to")]
    chosen = [c for c in candidates if c == new] or [
        c for c in candidates if str(c).casefold() == new.casefold()
    ]
    if len(chosen) != 1:
        raise ValueError(
            f"'{new}' is not a column '{old}' may have been renamed to on "
            f"{finding.identifier}: choose one of {', '.join(map(str, candidates))}"
        )
    was = str(finding.data["renamed_from"])
    sides = {("column_dropped", was), ("column_added", chosen[0])}
    return ConfirmedRename(
        finding=finding,
        old=was,
        new=chosen[0],
        halves=tuple(
            f
            for f in reported
            if f.identifier == finding.identifier and (f.code, f.column) in sides
        ),
    )


def plan_renames(
    renames: Sequence[ConfirmedRename],
    view: Any | None,
    snap: Snapshot,
    reported: Iterable[DriftFinding] = (),
) -> RenamePlan:
    """The edits each rename needs, one after the other. Pure: writes nothing.

    A rename Dex cannot write whole is written not at all, and comes back as an
    advisory with the reason. ``reported`` is the drift report, whose added columns
    are in the warehouse beside the baseline's.
    """

    from ..references import ReferenceIndex
    from ..transform.column_scope import selects_column
    from ..transform.propagate import NothingToRenameError, SourceColumn, propagate
    from .selection import with_edits

    proposals: list[Proposal] = []
    warnings: list[str] = []
    absorbed: list[ConfirmedRename] = []
    held: dict[str, PlanEdit] = {}
    known = {d.identifier: d for d in snap.warehouse.datasets}
    added = _added([*reported, *(half for r in renames for half in r.halves)])

    def refuse(rename: ConfirmedRename, code: AdvisoryCode, reason: str) -> None:
        proposals.append(
            Proposal.advisory(
                code=code,
                axis="schema",
                finding_code=rename.finding.code,
                identifier=rename.identifier,
                column=rename.new,
                action=(
                    f"the rename {rename.change} is confirmed and dex wrote no edit "
                    f"for it: {reason}"
                ),
                finding_ids=rename.finding_ids,
            )
        )

    for rename in renames:
        if not isinstance(view, DbtProjectView):
            refuse(
                rename,
                AdvisoryCode.PROJECT_NOT_EDITABLE,
                "there is no dbt project here that dex can edit. Update what reads "
                "the column wherever your models are defined",
            )
            continue
        try:
            _refuse_quoted(rename, snap.connector)
            names = _source_names(view, rename.identifier, known)
            columns = _columns_of(view, known, added)
            changed = propagate(
                view,
                Path(view.root),
                "column",
                rename.old,
                rename.new,
                source=SourceColumn(names=names, columns=columns),
            )
        except NothingToRenameError:
            absorbed.append(rename)
            continue
        except DexError as exc:
            refuse(rename, AdvisoryCode.RENAME_NOT_PLACED, str(exc))
            continue
        view = with_edits(view, changed.edits)
        held.update({edit.path: edit for edit in changed.edits})
        paths = [edit.path for edit in changed.edits]
        proposals.append(
            Proposal(
                axis="schema",
                kind="mechanical",
                finding_code=rename.finding.code,
                identifier=rename.identifier,
                column=rename.new,
                action=(
                    f"rename {rename.change} as confirmed, in the source, the models "
                    "reading it and what reads those; a model that gives the column "
                    "another name keeps it, and nothing below that model changes"
                ),
                paths=paths,
                finding_ids=rename.finding_ids,
            )
        )
        warnings.extend(changed.notes)
        if not selects_column(view, ReferenceIndex(view), names, rename.new, columns):
            warnings.append(
                f"the rename {rename.change} edits only declarations: no model reading "
                f"this relation selects '{rename.new}'. Add it to the staging model if "
                "the project should have it"
            )
        if changed.renamed_outputs:
            warnings.append(
                f"the rename {rename.change} changes an output column of "
                f"{', '.join(changed.renamed_outputs)}, which nothing in this project "
                "reads: check what does, a dashboard or an export, before applying it"
            )
        if changed.keeps_history:
            warnings.append(
                f"{', '.join(changed.keeps_history)} keep the old column in the table "
                f"already built, so the rename {rename.change} needs an incremental "
                "model rebuilt with `--full-refresh`; a snapshot starts a new column "
                "and its earlier rows keep the value under the old one"
            )
    return RenamePlan(proposals, list(held.values()), warnings, view, absorbed)


def without_edits(
    rename: ConfirmedRename, view: DbtProjectView, snap: Snapshot
) -> Proposal:
    """A confirmed rename whose old name the project does not use. That alone does not
    say the new one is read: the old one may have been taken out and not replaced."""

    from ..references import ReferenceIndex
    from ..transform.column_scope import selects_column

    known = {d.identifier: d for d in snap.warehouse.datasets}
    names = _source_names(view, rename.identifier, known)
    columns = _columns_of(view, known, _added(rename.halves))
    if not selects_column(view, ReferenceIndex(view), names, rename.new, columns):
        return Proposal.advisory(
            code=AdvisoryCode.RENAMED_COLUMN_NOT_READ,
            axis="schema",
            finding_code=rename.finding.code,
            identifier=rename.identifier,
            column=rename.new,
            action=(
                f"the rename {rename.change} is confirmed, and no model reading this "
                f"relation names '{rename.old}' or '{rename.new}'. If the project "
                f"should have the column, add '{rename.new}' to its staging model with "
                "`transform plan`; if not, there is nothing to edit"
            ),
            finding_ids=rename.finding_ids,
        )
    return Proposal.advisory(
        code=AdvisoryCode.ALREADY_REFLECTED,
        axis="schema",
        finding_code=rename.finding.code,
        identifier=rename.identifier,
        column=rename.new,
        action=(
            f"the rename {rename.change} is confirmed, and nothing the project reads "
            f"from this relation names '{rename.old}', so there is no edit to make. "
            "Re-run `maintain snapshot` to baseline it"
        ),
        finding_ids=rename.finding_ids,
    )


def held_in_layer(
    findings: Iterable[DriftFinding], renames: Sequence[ConfirmedRename]
) -> list[DriftFinding]:
    """The native semantic layer's findings whose removal would cut a member that
    was only renamed. A vendor computes one removal for a whole model, so every
    finding of that model is held with it. A model losing something because another
    one does is held too: its finding does not say which column started it."""

    findings = list(findings)
    gone = {(r.identifier.casefold(), r.old.casefold()) for r in renames}

    def model(finding: DriftFinding) -> tuple[Any, Any]:
        return finding.data.get("model_file"), finding.data.get("semantic_model")

    touched = {
        model(f)
        for f in findings
        if any(
            ((f.identifier or "").casefold(), str(column).casefold()) in gone
            for column in (f.column, f.data.get("declared_column"))
        )
    }
    return [
        f
        for f in findings
        if model(f) in touched
        or (touched and f.code == DriftCode.DECLARED_DEPENDENCY_DROPPED)
    ]


def layer_advisory(finding: DriftFinding) -> Proposal:
    return Proposal.advisory(
        code=AdvisoryCode.RENAME_NOT_PLACED,
        axis=finding.axis,
        finding_code=finding.code,
        identifier=finding.identifier,
        column=finding.column,
        action=(
            f"semantic model '{finding.data.get('semantic_model')}' "
            f"({finding.data.get('model_file')}) reads a column confirmed as renamed, "
            "or may depend on a model that does. dex does not rename a column in a "
            "native semantic layer and will not remove what reads it: point it at the "
            "new name in that file, then "
            "re-run `maintain check`"
        ),
        finding=finding,
    )


def _refuse_quoted(rename: ConfirmedRename, connector: str | None) -> None:
    fold = _FOLDED.get((connector or "").lower())
    if not _PLAIN.fullmatch(rename.new) or (fold and fold(rename.new) != rename.new):
        raise RequestError(
            f"'{rename.new}' has to be quoted wherever it is read, and dex renames "
            "only between names written without quotes. Make this edit by hand"
        )


def _source_names(
    view: DbtProjectView, identifier: str, known: Iterable[str]
) -> tuple[str, ...]:
    """The ``source.table`` names the project gives ``identifier``."""

    parts = identifier.casefold().split(".")
    table = parts[-1]
    schema = parts[-2] if len(parts) > 1 else None
    database = parts[-3] if len(parts) > 2 else None
    twins = [name for name in known if name.casefold().split(".")[-1] == table]
    named: list[str] = []
    compiled = {
        f"{node.get('source_name')}.{node.get('name')}": node
        for node in ((view.manifest or {}).get("sources") or {}).values()
    }
    for (source, entry), relation in source_relations(view).items():
        node = compiled.get(f"{source}.{entry}")
        if node is not None and "{" in relation.schema + relation.database:
            # dbt has already rendered what the YAML writes in Jinja.
            relation = relation._replace(
                database=str(node.get("database") or "").lower(),
                schema=str(node.get("schema") or "").lower(),
            )
        if relation.table != table:
            continue
        settled = "{" not in relation.schema + relation.database
        if settled:
            if schema is not None and relation.schema != schema:
                continue
            if relation.database and database and relation.database != database:
                continue
            settled = bool(relation.database) or not any(
                name.casefold() != identifier.casefold()
                and name.casefold().split(".")[-2:] == parts[-2:]
                for name in twins
            )
        if not settled:
            raise RequestError(
                f"source {source}.{entry} does not say which database and schema its "
                f"'{table}' is in, so it may or may not be {identifier}. Write them "
                "out, or run `dbt parse` so the manifest holds them, then reconcile "
                "again"
            )
        named.append(f"{source}.{entry}")
    if not named:
        if table in backed_relation_names(view):
            raise RequestError(
                f"this project builds {identifier} itself, so the change starts in "
                "that model: use `transform rename column <model>.<old> <new>`"
            )
        raise RequestError(f"no source in this project declares {identifier}")
    return tuple(sorted(named))


def _added(findings: Iterable[DriftFinding]) -> dict[str, set[str]]:
    added: dict[str, set[str]] = {}
    for finding in findings:
        if finding.code == DriftCode.COLUMN_ADDED and finding.identifier:
            added.setdefault(finding.identifier, set()).add(
                (finding.column or "").casefold()
            )
    return added


def _columns_of(
    view: DbtProjectView, known: dict[str, Any], added: dict[str, set[str]]
) -> Callable[[str], set[str] | None]:
    """Another source's columns, where the baseline holds them: those it was pinned
    with and those it has gained since, so neither name is taken for absent."""

    relations = {f"{s}.{t}": rel for (s, t), rel in source_relations(view).items()}

    def columns(name: str) -> set[str] | None:
        relation = relations.get(name)
        if relation is None:
            return None
        matches = match_identifier(f"{relation.schema}.{relation.table}", list(known))
        wanted = [p for p in relation if p]
        exact = [
            m for m in matches if m.casefold().split(".")[-len(wanted) :] == wanted
        ]
        if len(exact) != 1 or not known[exact[0]].columns:
            return None
        return {c.name.casefold() for c in known[exact[0]].columns} | added.get(
            exact[0], set()
        )

    return columns
