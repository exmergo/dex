"""Published built-in maintain findings. See the command contract for stability."""

from enum import StrEnum, unique


@unique
class DriftCode(StrEnum):
    """Stable wire spelling, category, meaning and identity of each built-in
    finding.

    ``identity`` names the fields that say which finding this is, beside its axis
    and code: ``finding_id`` is computed from them (:mod:`.finding_identity`).
    They say what diverged, never by how much.
    """

    category: str
    description: str
    identity: tuple[str, ...]

    def __new__(
        cls,
        value: str,
        category: str = "",
        description: str = "",
        identity: tuple[str, ...] = (),
    ):
        member = str.__new__(cls, value)
        member._value_ = value
        member.category = category
        member.description = description
        member.identity = identity
        return member

    TABLE_ADDED = (
        "table_added",
        "Schema and volume",
        "A warehouse relation appeared.",
        ("identifier",),
    )
    TABLE_DROPPED = (
        "table_dropped",
        "Schema and volume",
        "A baseline relation disappeared.",
        ("identifier",),
    )
    ORPHAN_RELATION = (
        "orphan_relation",
        "Schema and volume",
        "A previously built relation remains without a backing model or source.",
        ("identifier",),
    )
    COLUMN_ADDED = (
        "column_added",
        "Schema and volume",
        "A relation gained a column.",
        ("identifier", "column"),
    )
    COLUMN_DROPPED = (
        "column_dropped",
        "Schema and volume",
        "A relation lost a column.",
        ("identifier", "column"),
    )
    POSSIBLE_RENAME = (
        "possible_rename",
        "Schema and volume",
        "A dropped column has a plausible replacement.",
        ("identifier", "data.renamed_from"),
    )
    COLUMN_RETYPED = (
        "column_retyped",
        "Schema and volume",
        "A column's reported type changed.",
        ("identifier", "column"),
    )
    PAYLOAD_PATH_ADDED = (
        "payload_path_added",
        "Schema and volume",
        "A path appeared in a watched JSON column, or came back after its stop was "
        "accepted.",
        ("identifier", "column", "data.path"),
    )
    PAYLOAD_PATH_DROPPED = (
        "payload_path_dropped",
        "Schema and volume",
        "A path of a watched JSON column is gone, or none of the rows added "
        "since the baseline hold it.",
        ("identifier", "column", "data.path"),
    )
    PAYLOAD_PATH_RETYPED = (
        "payload_path_retyped",
        "Schema and volume",
        "The JSON types at a path of a watched column changed, or none of the rows "
        "added since the baseline hold one of them.",
        ("identifier", "column", "data.path"),
    )
    PAYLOAD_PATH_PRESENCE_FELL = (
        "payload_path_presence_fell",
        "Schema and volume",
        "A path of a watched JSON column is held by half the rows expected, or fewer.",
        ("identifier", "column", "data.path"),
    )
    NULLABILITY_CHANGED = (
        "nullability_changed",
        "Schema and volume",
        "A column's nullability changed.",
        ("identifier", "column"),
    )
    DANGLING_SOURCE = (
        "dangling_source",
        "Schema and volume",
        "A dbt source no longer resolves in the warehouse.",
        ("identifier",),
    )
    MODEL_ADDED = (
        "model_added",
        "Schema and volume",
        "A dbt model appeared.",
        ("identifier",),
    )
    MODEL_REMOVED = (
        "model_removed",
        "Schema and volume",
        "A dbt model disappeared.",
        ("identifier",),
    )
    MODEL_CHANGED = (
        "model_changed",
        "Schema and volume",
        "A model's fingerprint changed.",
        ("identifier",),
    )
    ROW_COUNT_CHANGED = (
        "row_count_changed",
        "Schema and volume",
        "A relation's row count crossed a drift threshold.",
        ("identifier",),
    )
    DECLARED_COLUMN_MISSING = (
        "declared_column_missing",
        "Schema and volume",
        "A native semantic declaration names a missing column.",
        (
            "data.semantic_model",
            "data.declared_column",
            "data.declared_member",
            "element",
            "data.key_columns",
        ),
    )
    DECLARED_DEPENDENCY_DROPPED = (
        "declared_dependency_dropped",
        "Schema and volume",
        "A dependency of a native declaration disappeared.",
        ("data.semantic_model", "identifier"),
    )
    DECLARED_RELATION_MISSING = (
        "declared_relation_missing",
        "Schema and volume",
        "A native semantic declaration names a missing relation.",
        ("data.semantic_model", "element"),
    )
    DECLARED_TYPE_CONFLICT = (
        "declared_type_conflict",
        "Schema and volume",
        "A native declaration and warehouse column have incompatible types.",
        (
            "data.semantic_model",
            "data.declared_column",
            "data.declared_member",
            "element",
        ),
    )

    KEY_LOST_UNIQUENESS = (
        "key_lost_uniqueness",
        "Grain and completeness",
        "A previously unique key now has duplicates.",
        ("identifier", "key"),
    )
    DECLARED_GRAIN_NOT_UNIQUE = (
        "declared_grain_not_unique",
        "Grain and completeness",
        "Rows repeat at the declared grain.",
        ("identifier", "key"),
    )
    JOIN_CARDINALITY_EXCEEDED = (
        "join_cardinality_exceeded",
        "Grain and completeness",
        "Join keys repeat on a side declared unique by the relationship cardinality.",
        (
            "identifier",
            "key",
            "data.relationship",
            "data.model",
            "data.to_model",
            "data.side_model",
        ),
    )
    JOIN_ORPHANS_INCREASED = (
        "join_orphans_increased",
        "Grain and completeness",
        "The unmatched share of a join rose by any amount over its baseline.",
        ("identifier", "join"),
    )
    DECLARED_JOIN_ORPHANS = (
        "declared_join_orphans",
        "Grain and completeness",
        "A declared join has too many unmatched keys.",
        ("identifier", "join"),
    )
    NO_ROWS = (
        "no_rows",
        "Grain and completeness",
        "An empty relation prevents measuring null fractions.",
        ("identifier",),
    )
    FULLY_NULL_COLUMN = (
        "fully_null_column",
        "Grain and completeness",
        "Every row has a null in the column.",
        ("identifier", "column"),
    )
    MOSTLY_NULL_COLUMN = (
        "mostly_null_column",
        "Grain and completeness",
        "The column's null fraction crosses the warning threshold.",
        ("identifier", "column"),
    )

    DEFINITION_ADDED = (
        "definition_added",
        "Semantic definitions and declarations",
        "A semantic definition appeared.",
        ("data.kind", "data.name"),
    )
    DEFINITION_REMOVED = (
        "definition_removed",
        "Semantic definitions and declarations",
        "A baseline definition is absent from the current read. "
        "Check reader warnings before inferring deletion.",
        ("data.kind", "data.name"),
    )
    DEFINITION_CHANGED = (
        "definition_changed",
        "Semantic definitions and declarations",
        "An existing semantic definition changed.",
        ("data.kind", "data.name"),
    )
    COMPILED_ONLY_CHANGED = (
        "compiled_only_changed",
        "Semantic definitions and declarations",
        "A compiled definition changed and its structure cannot be compared.",
        ("data.kind", "data.name"),
    )
    DANGLING_REFERENCE = (
        "dangling_reference",
        "Semantic definitions and declarations",
        "A semantic reference no longer resolves.",
        (
            "data.semantic_model",
            "data.role",
            "data.name",
            "data.columns",
            "data.metric",
            "data.missing_measure",
            "data.missing_metric",
        ),
    )
    BROKEN_RELATIONSHIP = (
        "broken_relationship",
        "Semantic definitions and declarations",
        "A semantic relationship names a missing model or column.",
        ("data.relationship", "data.semantic_model"),
    )
    SEMANTIC_VENDOR_CHANGED = (
        "semantic_vendor_changed",
        "Semantic definitions and declarations",
        "The semantic provider changed across snapshots.",
        (),
    )
    SEMANTIC_FORMAT_CHANGED = (
        "semantic_format_changed",
        "Semantic definitions and declarations",
        "The semantic representation changed and prevents direct comparison.",
        ("data.path",),
    )
    DIMENSION_CARDINALITY_CHANGED = (
        "dimension_cardinality_changed",
        "Semantic definitions and declarations",
        "A dimension's distinct count crossed a drift threshold.",
        ("data.semantic_model", "data.dimension"),
    )
    DECLARATION_ADDED = (
        "declaration_added",
        "Semantic definitions and declarations",
        "A model or column gained a declaration.",
        ("data.layer", "identifier", "column"),
    )
    DECLARATION_REMOVED = (
        "declaration_removed",
        "Semantic definitions and declarations",
        "A model or column lost a declaration.",
        ("data.layer", "identifier", "column"),
    )
    DECLARATION_CHANGED = (
        "declaration_changed",
        "Semantic definitions and declarations",
        "A declaration field was added, removed or changed.",
        ("data.layer", "identifier", "column", "data.field"),
    )

    PROJECT_DOES_NOT_COMPILE = (
        "project_does_not_compile",
        "Project verification",
        "dbt could not compile the project.",
        (),
    )
    NODE_FAILED = (
        "node_failed",
        "Project verification",
        "A dbt node failed.",
        ("identifier", "data.unique_id"),
    )
    NODE_SKIPPED = (
        "node_skipped",
        "Project verification",
        "A node was skipped during execution.",
        ("identifier", "data.unique_id"),
    )
    NODE_WARNED = (
        "node_warned",
        "Project verification",
        "A dbt node finished with a warning.",
        ("identifier", "data.unique_id"),
    )
    NO_RELATION = (
        "no_relation",
        "Project verification",
        "A model has no corresponding warehouse relation.",
        ("identifier",),
    )
    COLUMN_MISSING = (
        "column_missing",
        "Project verification",
        "A documented column is absent from the built relation.",
        ("identifier",),
    )
    COLUMN_UNDECLARED = (
        "column_undeclared",
        "Project verification",
        "A built column is absent from the column declaration.",
        ("identifier",),
    )
    COLUMN_TYPE_MISMATCH = (
        "column_type_mismatch",
        "Project verification",
        "A built column's type disagrees with its declaration.",
        ("identifier",),
    )
    GRAIN_BROKEN = (
        "grain_broken",
        "Project verification",
        "A model violates its expected grain.",
        ("identifier", "key", "data.source"),
    )
    ROW_LOSS = (
        "row_loss",
        "Project verification",
        "A model lost rows relative to its driving input.",
        ("identifier",),
    )
    ROW_FANOUT = (
        "row_fanout",
        "Project verification",
        "A model multiplied rows relative to its driving input.",
        ("identifier",),
    )
    FOREIGN_KEY_ORPHANS = (
        "foreign_key_orphans",
        "Project verification",
        "A foreign key has unmatched references.",
        ("identifier", "column", "data.to_model", "data.to_column"),
    )
    JOIN_NO_MATCH = (
        "join_no_match",
        "Project verification",
        "No eligible row matched the join.",
        ("identifier", "join", "data.side", "join_input"),
    )
    JOIN_ZERO_OVERLAP = (
        "join_zero_overlap",
        "Project verification",
        "The unmatched share reached the severe join threshold.",
        ("identifier", "join", "data.side", "join_input"),
    )
    JOIN_ORPHANS = (
        "join_orphans",
        "Project verification",
        "Unmatched rows violate the join policy or warning threshold.",
        ("identifier", "join", "data.side", "join_input"),
    )
    JOIN_FIELD_ALL_NULL = (
        "join_field_all_null",
        "Project verification",
        "A field supplied by a join is entirely null.",
        ("identifier", "column"),
    )
    JOIN_FIELD_NEWLY_NULL = (
        "join_field_newly_null",
        "Project verification",
        "A joined field is entirely null after a previous profile found values.",
        ("identifier", "column"),
    )

    ADDITIVITY_CONTRADICTED = (
        "additivity_contradicted",
        "Declared facts and history",
        "A declared additive measure behaves like a balance or running total.",
        ("identifier", "column"),
    )
    RANGE_OUT_OF_BOUNDS = (
        "range_out_of_bounds",
        "Declared facts and history",
        "Non-null rows fall outside a declared range.",
        ("identifier", "column"),
    )
    METRIC_OUT_OF_BOUNDS = (
        "metric_out_of_bounds",
        "Declared facts and history",
        "A metric's value over its declared period is outside its declared limit.",
        ("identifier",),
    )
    UNIT_OUT_OF_RANGE = (
        "unit_out_of_range",
        "Declared facts and history",
        "A fraction falls outside 0 to 1, or all observed percentages "
        "fall within 0 to 1 and may use the wrong scale.",
        ("identifier", "column"),
    )
    DATE_FORMAT_MISMATCH = (
        "date_format_mismatch",
        "Declared facts and history",
        "Non-null text is not a date in the column's declared format.",
        ("identifier", "column"),
    )
    POPULATION_CONTRADICTED = (
        "population_contradicted",
        "Declared facts and history",
        "Rows violate a declared population filter.",
        ("identifier", "column", "data.includes", "data.excludes"),
    )
    PARENT_POPULATION_MISSING = (
        "parent_population_missing",
        "Declared facts and history",
        "Expected parent keys are absent from the model.",
        ("identifier",),
    )
    PARENT_POPULATION_UNEXPECTED = (
        "parent_population_unexpected",
        "Declared facts and history",
        "Model keys are absent from the declared parent.",
        ("identifier",),
    )
    POPULATION_DELTA = (
        "population_delta",
        "Declared facts and history",
        "Comparison with an inferred parent found a population difference to resolve.",
        ("identifier",),
    )
    FRESHNESS_EXCEEDED = (
        "freshness_exceeded",
        "Declared facts and history",
        "The latest observation exceeds the allowed lag.",
        ("identifier", "column"),
    )
    DEADLINE_MISSED = (
        "deadline_missed",
        "Declared facts and history",
        "The model missed its declared freshness deadline.",
        ("identifier", "column"),
    )
    FUTURE_VALUES = (
        "future_values",
        "Declared facts and history",
        "Values are later than the warehouse's clock in a column declared "
        "`not_future`.",
        ("identifier", "column"),
    )
    RAW_LOG_COLUMN_MISSING = (
        "raw_log_column_missing",
        "Declared facts and history",
        "A declared raw log names a column its relation does not have.",
        ("identifier", "column", "data.field"),
    )
    RAW_LOG_KEY_NULL = (
        "raw_log_key_null",
        "Declared facts and history",
        "Rows of a declared raw log have no record key.",
        ("identifier", "column"),
    )
    RAW_LOG_LOAD_STALE = (
        "raw_log_load_stale",
        "Declared facts and history",
        "A raw log's latest complete load is older than its declared limit, or it "
        "has none. A load that starts ahead of the clock does not count.",
        ("identifier",),
    )
    TEMPORAL_TRANSITION_COUNT_MISMATCH = (
        "temporal_transition_count_mismatch",
        "Declared facts and history",
        "A transition count disagrees with the declared history.",
        ("identifier",),
    )
    TEMPORAL_LATEST_TRANSITION_MISMATCH = (
        "temporal_latest_transition_mismatch",
        "Declared facts and history",
        "The latest target transition time disagrees with history.",
        ("identifier",),
    )
    TEMPORAL_FIRST_ATTAINMENT_MISMATCH = (
        "temporal_first_attainment_mismatch",
        "Declared facts and history",
        "The first target attainment time disagrees with history.",
        ("identifier",),
    )
    TEMPORAL_POPULATION_MISSING = (
        "temporal_population_missing",
        "Declared facts and history",
        "Expected history entities are missing from the model.",
        ("identifier",),
    )
    TEMPORAL_POPULATION_UNEXPECTED = (
        "temporal_population_unexpected",
        "Declared facts and history",
        "The model includes entities outside the history population.",
        ("identifier",),
    )
    TEMPORAL_PROVENANCE_CONTRADICTED = (
        "temporal_provenance_contradicted",
        "Declared facts and history",
        "The timestamp source conflicts with the declared time basis.",
        ("identifier",),
    )

    DEADLINE_UNREACHABLE = (
        "deadline_unreachable",
        "Orchestration",
        "The schedule cannot meet a declared deadline.",
        ("identifier",),
    )
    ORCHESTRATION_UNLOADABLE = (
        "orchestration_unloadable",
        "Orchestration",
        "The orchestration code location failed to load.",
        ("identifier",),
    )
    ROOT_UNTRIGGERED = (
        "root_untriggered",
        "Orchestration",
        "A root asset lacks a trigger.",
        ("identifier",),
    )
    AIRFLOW_DEPENDENCY_REFUSED = (
        "airflow_dependency_refused",
        "Orchestration",
        "A dependency the Airflow renderer refuses, so no DAG loads.",
        ("identifier", "data.upstream"),
    )
    AIRFLOW_PARTITIONS_REFUSED = (
        "airflow_partitions_refused",
        "Orchestration",
        "A partitioned model the Airflow renderer refuses, so no DAG loads.",
        ("identifier",),
    )
    SCHEDULE_ENTRY_DANGLING = (
        "schedule_entry_dangling",
        "Orchestration",
        "A schedule entry references a missing target.",
        ("identifier", "data.kind"),
    )
    DEADLINE_AT_RISK = (
        "deadline_at_risk",
        "Orchestration",
        "The observed timing puts a deadline at risk.",
        ("identifier",),
    )
    DEADLINE_UNCHECKED = (
        "deadline_unchecked",
        "Orchestration",
        "A deadline risk assessment could not be completed.",
        ("identifier",),
    )
    ORCHESTRATION_DEFINITION_CHANGED = (
        "orchestration_definition_changed",
        "Orchestration",
        "An orchestration definition changed since the snapshot.",
        ("identifier",),
    )
    ORCHESTRATION_STALE = (
        "orchestration_stale",
        "Orchestration",
        "The schedule no longer matches the declarations.",
        ("identifier", "data.kind"),
    )
    SCHEDULE_HAND_EDITED = (
        "schedule_hand_edited",
        "Orchestration",
        "A generated schedule entry was edited by hand.",
        ("identifier", "data.kind"),
    )
