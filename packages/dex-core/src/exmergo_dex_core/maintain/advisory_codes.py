"""Published reasons an advisory proposal carries no edit. See the command contract
for stability."""

from __future__ import annotations

from enum import StrEnum, unique


@unique
class Needs(StrEnum):
    """What an advisory proposal is waiting for."""

    DECISION = "decision"
    EDIT = "edit"
    NOTHING = "nothing"


@unique
class AdvisoryCode(StrEnum):
    """Stable wire spelling and meaning of each reason, and what it ``needs``.

    ``decision``: a person has to settle something before any edit is right.
    ``edit``: what should change is known or knowable, and Dex cannot place or
    write it. ``nothing``: no edit is owed for this proposal.
    """

    needs: Needs
    description: str

    def __new__(
        cls, value: str, needs: Needs = Needs.DECISION, description: str = ""
    ) -> AdvisoryCode:
        member = str.__new__(cls, value)
        member._value_ = value
        member.needs = needs
        member.description = description
        return member

    RENAME_UNCONFIRMED = (
        "rename_unconfirmed",
        Needs.DECISION,
        "A dropped column may have been renamed. Confirm it with `--rename`, or "
        "treat it as a drop and an add.",
    )
    RENAMED_COLUMN_NOT_READ = (
        "renamed_column_not_read",
        Needs.DECISION,
        "The rename is confirmed, and the project names neither the old column nor "
        "the new one. Decide whether it should read it.",
    )
    RELATION_UNMODELED = (
        "relation_unmodeled",
        Needs.DECISION,
        "A new relation appeared. Decide whether it enters the project.",
    )
    RELATION_GONE = (
        "relation_gone",
        Needs.DECISION,
        "A relation the project or its semantic layer reads is gone. Repoint or "
        "retire what reads it.",
    )
    ORPHAN_UNCONFIRMED = (
        "orphan_unconfirmed",
        Needs.DECISION,
        "Nothing declares the relation any more. Confirm nothing reads it before "
        "dropping it.",
    )
    VOLUME_UNEXPLAINED = (
        "volume_unexplained",
        Needs.DECISION,
        "The row count moved. Decide whether the new volume is expected.",
    )
    CARDINALITY_UNEXPLAINED = (
        "cardinality_unexplained",
        Needs.DECISION,
        "A dimension's distinct count moved. Decide whether its population changed.",
    )
    GRAIN_UNDECIDED = (
        "grain_undecided",
        Needs.DECISION,
        "A key repeats. Deduplicate, or change the declared grain or key.",
    )
    JOIN_UNDECIDED = (
        "join_undecided",
        Needs.DECISION,
        "A join does not hold as declared or as measured. Decide which side is wrong.",
    )
    SEMANTIC_REFERENCE_UNDECIDED = (
        "semantic_reference_undecided",
        Needs.DECISION,
        "A semantic definition reads something that is gone. Decide what it "
        "should read.",
    )
    SEMANTIC_TYPE_UNDECIDED = (
        "semantic_type_undecided",
        Needs.DECISION,
        "A semantic declaration and the warehouse disagree on a type. Decide which "
        "is intended.",
    )
    DECLARATION_UNCONFIRMED = (
        "declaration_unconfirmed",
        Needs.DECISION,
        "A declared rule changed since the baseline. Confirm it or revert it.",
    )
    BASELINE_NOT_COMPARABLE = (
        "baseline_not_comparable",
        Needs.DECISION,
        "The semantic layer cannot be compared with the baseline. Review the change "
        "before accepting a new baseline.",
    )
    COLUMN_READ_BY_LOGIC = (
        "column_read_by_logic",
        Needs.DECISION,
        "The staging model's own logic depends on the column or the row grain. "
        "Decide what that logic becomes.",
    )
    PAYLOAD_PATH_UNDECIDED = (
        "payload_path_undecided",
        Needs.DECISION,
        "The shape of a watched JSON column moved. Decide what the models that read "
        "the path become.",
    )
    SCHEDULE_UNDECIDED = (
        "schedule_undecided",
        Needs.DECISION,
        "An orchestration definition was changed by a person. Keep it or hand it "
        "back to Dex.",
    )
    DEADLINE_UNDECIDED = (
        "deadline_undecided",
        Needs.DECISION,
        "Moving the trigger cannot meet the deadline. Revisit the deadline or the run.",
    )
    FINDING_UNREVIEWED = (
        "finding_unreviewed",
        Needs.DECISION,
        "Dex has no specific repair for this finding. Review it.",
    )

    TYPE_NOT_CANONICAL = (
        "type_not_canonical",
        Needs.EDIT,
        "A column changed type. The baseline holds the connector's spelling of a "
        "type, not a canonical one, so the finding does not determine the edit.",
    )
    PROJECT_NOT_EDITABLE = (
        "project_not_editable",
        Needs.EDIT,
        "There is no project here that Dex can edit.",
    )
    MODEL_NOT_FOUND = (
        "model_not_found",
        Needs.EDIT,
        "Dex found no staging model it can edit for the relation.",
    )
    MODEL_NOT_PLACED = (
        "model_not_placed",
        Needs.EDIT,
        "The project format keeps its staging model where Dex cannot author one.",
    )
    DECLARATION_NOT_PLACED = (
        "declaration_not_placed",
        Needs.EDIT,
        "Dex could not place the change in the YAML that declares the model.",
    )
    REWRITE_REFUSED = (
        "rewrite_refused",
        Needs.EDIT,
        "Dex could not rewrite the model's SQL or YAML without guessing.",
    )
    RENAME_NOT_PLACED = (
        "rename_not_placed",
        Needs.EDIT,
        "The rename is confirmed, and Dex could not write every edit it needs, so "
        "it wrote none.",
    )
    SEMANTIC_EDIT_NOT_PLACED = (
        "semantic_edit_not_placed",
        Needs.EDIT,
        "Dex could not write the change into the native semantic layer's file.",
    )
    SEMANTIC_PLAN_REFUSED = (
        "semantic_plan_refused",
        Needs.EDIT,
        "The native semantic layer's own validation refused the edit.",
    )
    SCHEDULE_NOT_DERIVED = (
        "schedule_not_derived",
        Needs.EDIT,
        "The schedule change was not planned. The result's warnings say why.",
    )
    REPORT_OUTDATED = (
        "report_outdated",
        Needs.EDIT,
        "The file changed after the drift report. Run the check again.",
    )
    FINDING_FIELDS_WITHHELD = (
        "finding_fields_withheld",
        Needs.EDIT,
        "Values-free mode left out fields the edit is built from.",
    )
    MEASUREMENT_MISSING = (
        "measurement_missing",
        Needs.EDIT,
        "The finding rests on a measurement that has not been made.",
    )

    ALREADY_REFLECTED = (
        "already_reflected",
        Needs.NOTHING,
        "The project already reflects the drift. Accept it into the baseline.",
    )
    COVERED_BY_PLAN = (
        "covered_by_plan",
        Needs.NOTHING,
        "Another plan in the same result holds the edit; `plan_id` names it.",
    )

    UNSPECIFIED = (
        "unspecified",
        Needs.DECISION,
        "A third-party provider proposed this and gave no code.",
    )


#: The code of an advisory that states a finding as it is, by finding code.
BY_FINDING: dict[str, AdvisoryCode] = {
    "table_added": AdvisoryCode.RELATION_UNMODELED,
    "table_dropped": AdvisoryCode.RELATION_GONE,
    "dangling_source": AdvisoryCode.RELATION_GONE,
    "declared_relation_missing": AdvisoryCode.RELATION_GONE,
    "orphan_relation": AdvisoryCode.ORPHAN_UNCONFIRMED,
    "possible_rename": AdvisoryCode.RENAME_UNCONFIRMED,
    "column_retyped": AdvisoryCode.TYPE_NOT_CANONICAL,
    "payload_path_added": AdvisoryCode.PAYLOAD_PATH_UNDECIDED,
    "payload_path_dropped": AdvisoryCode.PAYLOAD_PATH_UNDECIDED,
    "payload_path_retyped": AdvisoryCode.PAYLOAD_PATH_UNDECIDED,
    "payload_path_presence_fell": AdvisoryCode.PAYLOAD_PATH_UNDECIDED,
    "row_count_changed": AdvisoryCode.VOLUME_UNEXPLAINED,
    "dimension_cardinality_changed": AdvisoryCode.CARDINALITY_UNEXPLAINED,
    "key_lost_uniqueness": AdvisoryCode.GRAIN_UNDECIDED,
    "declared_grain_not_unique": AdvisoryCode.GRAIN_UNDECIDED,
    "join_cardinality_exceeded": AdvisoryCode.JOIN_UNDECIDED,
    "join_orphans_increased": AdvisoryCode.JOIN_UNDECIDED,
    "declared_join_orphans": AdvisoryCode.JOIN_UNDECIDED,
    "dangling_reference": AdvisoryCode.SEMANTIC_REFERENCE_UNDECIDED,
    "broken_relationship": AdvisoryCode.SEMANTIC_REFERENCE_UNDECIDED,
    "declared_column_missing": AdvisoryCode.SEMANTIC_REFERENCE_UNDECIDED,
    "declared_dependency_dropped": AdvisoryCode.SEMANTIC_REFERENCE_UNDECIDED,
    "declared_type_conflict": AdvisoryCode.SEMANTIC_TYPE_UNDECIDED,
    "declaration_added": AdvisoryCode.DECLARATION_UNCONFIRMED,
    "declaration_changed": AdvisoryCode.DECLARATION_UNCONFIRMED,
    "declaration_removed": AdvisoryCode.DECLARATION_UNCONFIRMED,
    "semantic_vendor_changed": AdvisoryCode.BASELINE_NOT_COMPARABLE,
    "semantic_format_changed": AdvisoryCode.BASELINE_NOT_COMPARABLE,
    "compiled_only_changed": AdvisoryCode.BASELINE_NOT_COMPARABLE,
}


def for_finding(code: str) -> AdvisoryCode:
    return BY_FINDING.get(code, AdvisoryCode.FINDING_UNREVIEWED)
