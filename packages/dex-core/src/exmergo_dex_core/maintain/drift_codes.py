"""Published built-in maintain findings. See the command contract for stability."""

from enum import StrEnum, unique


@unique
class DriftCode(StrEnum):
    """Stable wire spelling, category and meaning of each built-in finding."""

    category: str
    description: str

    def __new__(cls, value: str, category: str = "", description: str = ""):
        member = str.__new__(cls, value)
        member._value_ = value
        member.category = category
        member.description = description
        return member

    TABLE_ADDED = ("table_added", "Schema and volume", "A warehouse relation appeared.")
    TABLE_DROPPED = (
        "table_dropped",
        "Schema and volume",
        "A baseline relation disappeared.",
    )
    ORPHAN_RELATION = (
        "orphan_relation",
        "Schema and volume",
        "A previously built relation remains without a backing model or source.",
    )
    COLUMN_ADDED = ("column_added", "Schema and volume", "A relation gained a column.")
    COLUMN_DROPPED = (
        "column_dropped",
        "Schema and volume",
        "A relation lost a column.",
    )
    POSSIBLE_RENAME = (
        "possible_rename",
        "Schema and volume",
        "A dropped column has a plausible replacement.",
    )
    COLUMN_RETYPED = (
        "column_retyped",
        "Schema and volume",
        "A column's reported type changed.",
    )
    NULLABILITY_CHANGED = (
        "nullability_changed",
        "Schema and volume",
        "A column's nullability changed.",
    )
    DANGLING_SOURCE = (
        "dangling_source",
        "Schema and volume",
        "A dbt source no longer resolves in the warehouse.",
    )
    MODEL_ADDED = ("model_added", "Schema and volume", "A dbt model appeared.")
    MODEL_REMOVED = ("model_removed", "Schema and volume", "A dbt model disappeared.")
    MODEL_CHANGED = (
        "model_changed",
        "Schema and volume",
        "A model's fingerprint changed.",
    )
    ROW_COUNT_CHANGED = (
        "row_count_changed",
        "Schema and volume",
        "A relation's row count crossed a drift threshold.",
    )
    DECLARED_COLUMN_MISSING = (
        "declared_column_missing",
        "Schema and volume",
        "A native semantic declaration names a missing column.",
    )
    DECLARED_DEPENDENCY_DROPPED = (
        "declared_dependency_dropped",
        "Schema and volume",
        "A dependency of a native declaration disappeared.",
    )
    DECLARED_RELATION_MISSING = (
        "declared_relation_missing",
        "Schema and volume",
        "A native semantic declaration names a missing relation.",
    )
    DECLARED_TYPE_CONFLICT = (
        "declared_type_conflict",
        "Schema and volume",
        "A native declaration and warehouse column have incompatible types.",
    )

    KEY_LOST_UNIQUENESS = (
        "key_lost_uniqueness",
        "Grain and completeness",
        "A previously unique key now has duplicates.",
    )
    DECLARED_GRAIN_NOT_UNIQUE = (
        "declared_grain_not_unique",
        "Grain and completeness",
        "Rows repeat at the declared grain.",
    )
    JOIN_CARDINALITY_EXCEEDED = (
        "join_cardinality_exceeded",
        "Grain and completeness",
        "Join keys repeat on a side declared unique by the relationship cardinality.",
    )
    JOIN_ORPHANS_INCREASED = (
        "join_orphans_increased",
        "Grain and completeness",
        "The unmatched share of a join rose by any amount over its baseline.",
    )
    DECLARED_JOIN_ORPHANS = (
        "declared_join_orphans",
        "Grain and completeness",
        "A declared join has too many unmatched keys.",
    )
    NO_ROWS = (
        "no_rows",
        "Grain and completeness",
        "An empty relation prevents measuring null fractions.",
    )
    FULLY_NULL_COLUMN = (
        "fully_null_column",
        "Grain and completeness",
        "Every row has a null in the column.",
    )
    MOSTLY_NULL_COLUMN = (
        "mostly_null_column",
        "Grain and completeness",
        "The column's null fraction crosses the warning threshold.",
    )

    DEFINITION_ADDED = (
        "definition_added",
        "Semantic definitions and declarations",
        "A semantic definition appeared.",
    )
    DEFINITION_REMOVED = (
        "definition_removed",
        "Semantic definitions and declarations",
        "A baseline definition is absent from the current read. "
        "Check reader warnings before inferring deletion.",
    )
    DEFINITION_CHANGED = (
        "definition_changed",
        "Semantic definitions and declarations",
        "An existing semantic definition changed.",
    )
    COMPILED_ONLY_CHANGED = (
        "compiled_only_changed",
        "Semantic definitions and declarations",
        "A compiled definition changed and its structure cannot be compared.",
    )
    DANGLING_REFERENCE = (
        "dangling_reference",
        "Semantic definitions and declarations",
        "A semantic reference no longer resolves.",
    )
    BROKEN_RELATIONSHIP = (
        "broken_relationship",
        "Semantic definitions and declarations",
        "A semantic relationship names a missing model or column.",
    )
    SEMANTIC_VENDOR_CHANGED = (
        "semantic_vendor_changed",
        "Semantic definitions and declarations",
        "The semantic provider changed across snapshots.",
    )
    SEMANTIC_FORMAT_CHANGED = (
        "semantic_format_changed",
        "Semantic definitions and declarations",
        "The semantic representation changed and prevents direct comparison.",
    )
    DIMENSION_CARDINALITY_CHANGED = (
        "dimension_cardinality_changed",
        "Semantic definitions and declarations",
        "A dimension's distinct count crossed a drift threshold.",
    )
    DECLARATION_ADDED = (
        "declaration_added",
        "Semantic definitions and declarations",
        "A model or column gained a declaration.",
    )
    DECLARATION_REMOVED = (
        "declaration_removed",
        "Semantic definitions and declarations",
        "A model or column lost a declaration.",
    )
    DECLARATION_CHANGED = (
        "declaration_changed",
        "Semantic definitions and declarations",
        "A declaration field was added, removed or changed.",
    )

    PROJECT_DOES_NOT_COMPILE = (
        "project_does_not_compile",
        "Project verification",
        "dbt could not compile the project.",
    )
    NODE_FAILED = ("node_failed", "Project verification", "A dbt node failed.")
    NODE_SKIPPED = (
        "node_skipped",
        "Project verification",
        "A node was skipped during execution.",
    )
    NODE_WARNED = (
        "node_warned",
        "Project verification",
        "A dbt node finished with a warning.",
    )
    NO_RELATION = (
        "no_relation",
        "Project verification",
        "A model has no corresponding warehouse relation.",
    )
    COLUMN_MISSING = (
        "column_missing",
        "Project verification",
        "A documented column is absent from the built relation.",
    )
    COLUMN_UNDECLARED = (
        "column_undeclared",
        "Project verification",
        "A built column is absent from the column declaration.",
    )
    COLUMN_TYPE_MISMATCH = (
        "column_type_mismatch",
        "Project verification",
        "A built column's type disagrees with its declaration.",
    )
    GRAIN_BROKEN = (
        "grain_broken",
        "Project verification",
        "A model violates its expected grain.",
    )
    ROW_LOSS = (
        "row_loss",
        "Project verification",
        "A model lost rows relative to its driving input.",
    )
    ROW_FANOUT = (
        "row_fanout",
        "Project verification",
        "A model multiplied rows relative to its driving input.",
    )
    FOREIGN_KEY_ORPHANS = (
        "foreign_key_orphans",
        "Project verification",
        "A foreign key has unmatched references.",
    )
    JOIN_NO_MATCH = (
        "join_no_match",
        "Project verification",
        "No eligible row matched the join.",
    )
    JOIN_ZERO_OVERLAP = (
        "join_zero_overlap",
        "Project verification",
        "The unmatched share reached the severe join threshold.",
    )
    JOIN_ORPHANS = (
        "join_orphans",
        "Project verification",
        "Unmatched rows violate the join policy or warning threshold.",
    )
    JOIN_FIELD_ALL_NULL = (
        "join_field_all_null",
        "Project verification",
        "A field supplied by a join is entirely null.",
    )
    JOIN_FIELD_NEWLY_NULL = (
        "join_field_newly_null",
        "Project verification",
        "A joined field is entirely null after a previous profile found values.",
    )

    ADDITIVITY_CONTRADICTED = (
        "additivity_contradicted",
        "Declared facts and history",
        "A declared additive measure behaves like a balance or running total.",
    )
    UNIT_OUT_OF_RANGE = (
        "unit_out_of_range",
        "Declared facts and history",
        "A fraction falls outside 0 to 1, or all observed percentages "
        "fall within 0 to 1 and may use the wrong scale.",
    )
    POPULATION_CONTRADICTED = (
        "population_contradicted",
        "Declared facts and history",
        "Rows violate a declared population filter.",
    )
    PARENT_POPULATION_MISSING = (
        "parent_population_missing",
        "Declared facts and history",
        "Expected parent keys are absent from the model.",
    )
    PARENT_POPULATION_UNEXPECTED = (
        "parent_population_unexpected",
        "Declared facts and history",
        "Model keys are absent from the declared parent.",
    )
    POPULATION_DELTA = (
        "population_delta",
        "Declared facts and history",
        "Comparison with an inferred parent found a population difference to resolve.",
    )
    FRESHNESS_EXCEEDED = (
        "freshness_exceeded",
        "Declared facts and history",
        "The latest observation exceeds the allowed lag.",
    )
    DEADLINE_MISSED = (
        "deadline_missed",
        "Declared facts and history",
        "The model missed its declared freshness deadline.",
    )
    TEMPORAL_TRANSITION_COUNT_MISMATCH = (
        "temporal_transition_count_mismatch",
        "Declared facts and history",
        "A transition count disagrees with the declared history.",
    )
    TEMPORAL_LATEST_TRANSITION_MISMATCH = (
        "temporal_latest_transition_mismatch",
        "Declared facts and history",
        "The latest target transition time disagrees with history.",
    )
    TEMPORAL_FIRST_ATTAINMENT_MISMATCH = (
        "temporal_first_attainment_mismatch",
        "Declared facts and history",
        "The first target attainment time disagrees with history.",
    )
    TEMPORAL_POPULATION_MISSING = (
        "temporal_population_missing",
        "Declared facts and history",
        "Expected history entities are missing from the model.",
    )
    TEMPORAL_POPULATION_UNEXPECTED = (
        "temporal_population_unexpected",
        "Declared facts and history",
        "The model includes entities outside the history population.",
    )
    TEMPORAL_PROVENANCE_CONTRADICTED = (
        "temporal_provenance_contradicted",
        "Declared facts and history",
        "The timestamp source conflicts with the declared time basis.",
    )

    DEADLINE_UNREACHABLE = (
        "deadline_unreachable",
        "Orchestration",
        "The schedule cannot meet a declared deadline.",
    )
    ORCHESTRATION_UNLOADABLE = (
        "orchestration_unloadable",
        "Orchestration",
        "The orchestration code location failed to load.",
    )
    ROOT_UNTRIGGERED = (
        "root_untriggered",
        "Orchestration",
        "A root asset lacks a trigger.",
    )
    SCHEDULE_ENTRY_DANGLING = (
        "schedule_entry_dangling",
        "Orchestration",
        "A schedule entry references a missing target.",
    )
    DEADLINE_AT_RISK = (
        "deadline_at_risk",
        "Orchestration",
        "The observed timing puts a deadline at risk.",
    )
    DEADLINE_UNCHECKED = (
        "deadline_unchecked",
        "Orchestration",
        "A deadline risk assessment could not be completed.",
    )
    ORCHESTRATION_DEFINITION_CHANGED = (
        "orchestration_definition_changed",
        "Orchestration",
        "An orchestration definition changed since the snapshot.",
    )
    ORCHESTRATION_STALE = (
        "orchestration_stale",
        "Orchestration",
        "The schedule no longer matches the declarations.",
    )
    SCHEDULE_HAND_EDITED = (
        "schedule_hand_edited",
        "Orchestration",
        "A generated schedule entry was edited by hand.",
    )
