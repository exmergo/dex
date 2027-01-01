"""Explore: cumulative and snapshot measure detection (issue #219).

A numeric column holding a running total or a point-in-time snapshot (a
season-to-date score, a subscription's current MRR, an account balance, an
inventory level) profiles identically to one holding a per-row increment:
same type, same null fraction, same uniqueness, same min/max shape. Summing
it across rows is a common and severely damaging misreading, and it is
detectable from data.

The signal: within an entity (a repeating, id-shaped column that is not
itself the table's own key) ordered by a temporal column, a cumulative or
snapshot measure almost never decreases from one observation to the next. A
per-row increment, by contrast, has natural ups and downs. Measuring that
needs a real scan (a window function over the table), so this sits on the
gated side of the free-versus-gated split: opt-in via ``--check-cumulative``,
priced and confirmed the same way ``--verify`` prices relationship overlap
probes. The base profile always completes and is returned first; this runs
as a second, individually skippable phase against what the base scan already
proved, never blocking it.

Only fractions and observation counts ever leave the engine. The probe is
aggregate-only (``COUNT``/``CASE WHEN``); no row's measure value is ever
projected, only compared and counted.
"""

from __future__ import annotations

from typing import Any, NamedTuple

from ..adapters.base import Adapter, is_temporal_type
from ..cache import ColumnProfile, Dataset
from .profile import is_numeric_type
from .relationships import is_id_shaped

# A fraction of within-entity consecutive decreases at or below this, over
# enough observations, is read as "does not decrease" -- strong evidence of a
# cumulative or snapshot measure -- rather than "happened not to decrease
# yet". Small non-zero values still qualify: a snapshot can fall (a balance
# after a withdrawal, MRR after a downgrade) without being a per-row
# increment; what a genuine increment has that a snapshot does not is *many*
# decreases, not zero exactly.
_DECREASE_FRACTION_CEILING = 0.05
# Below this many within-entity observations there is not enough evidence
# either way; the column is skipped rather than reported on a handful of
# rows. Mirrors this codebase's other "not enough evidence, fail closed"
# floors (e.g. the temporal-alignment and heterogeneous-key checks).
_MIN_OBSERVATIONS = 20
MIN_OBSERVATIONS = _MIN_OBSERVATIONS
# Barely-decreasing is not enough on its own (#1862). A flat per-row amount
# whose price stepped up once (59 to 63, say) has only increases among its
# within-entity changes -- one per entity that spans the step -- and a 0/1 flag
# that flips 0 to 1 and stays there does the same. Neither accumulates: no
# entity ever builds the value up step by step. So a measure also needs
# accumulation evidence within at least one entity: several successive
# increases, over several distinct values. Three of each is the smallest count
# that cannot be one price step or one flag flip, and every genuine running
# total in the fixtures clears it by an order of magnitude.
_MIN_INCREASES_PER_ENTITY = 3
MIN_INCREASES_PER_ENTITY = _MIN_INCREASES_PER_ENTITY
_MIN_DISTINCT_PER_ENTITY = 3
MIN_DISTINCT_PER_ENTITY = _MIN_DISTINCT_PER_ENTITY


class CumulativeFraction(NamedTuple):
    """One measure's probe result: the decrease fraction and how many
    within-entity changes it was measured over, plus the accumulation
    evidence :func:`reads_cumulative` judges beside them (#1862) -- how often
    the value rose, and, within a single entity, how many distinct values it
    took and how many increases it showed there (``max_increases_per_entity``
    keeps its name, now read as the increases of the qualifying entity). The
    evidence fields are ``None`` where a caller supplied only a fraction and
    an observation count (the shape this module returned before the
    accumulation check), so such a result is judged on the fraction alone, as
    it always was."""

    fraction: float
    observations: int
    increases: int | None = None
    max_distinct_per_entity: int | None = None
    max_increases_per_entity: int | None = None
    accumulates_per_entity: int | None = None


class CumulativeCandidate(NamedTuple):
    """One (entity, temporal) pair this dataset's shape supports, and every
    eligible measure column paired with it. Only one pair is ever chosen per
    dataset; see :func:`find_candidate`."""

    entity: str
    temporal: str
    measures: list[str]


def _is_single_column_key(col: ColumnProfile) -> bool:
    return bool(col.is_unique) and col.null_fraction in (0.0, None)


def _is_entity_key(col: ColumnProfile) -> bool:
    """An id-shaped column that is *not itself, alone,* a proven key: a
    partition of exactly one row per key could never show a within-entity
    sequence, so a real entity key must repeat.

    Deliberately not excluded for merely appearing in some *composite* proven
    key: an entity column commonly pairs with the measure itself to look
    "unique" (a snapshot that keeps changing per entity rarely repeats a
    value), which is a coincidence of the data, not evidence the entity
    column fails to repeat on its own.
    """

    if col.pii is not None:
        return False
    if not is_id_shaped(col.name):
        return False
    return not _is_single_column_key(col)


def _is_temporal_candidate(col: ColumnProfile) -> bool:
    return col.pii is None and is_temporal_type(col.data_type)


def _is_measure_candidate(col: ColumnProfile) -> bool:
    """A numeric, non-key, non-id-shaped, non-PII column: the acceptance
    criterion's auto-increment id is excluded here (it is a proven
    single-column key, whatever its name), and an ordinary foreign key is
    excluded by shape (id-shaped names are never measures). Not excluded for
    merely appearing in a composite key, for the same reason
    :func:`_is_entity_key` is not: pairing with the entity is the coincidence
    a real running total or snapshot produces, not disqualifying evidence.
    """

    if col.pii is not None:
        return False
    if not is_numeric_type(col.data_type):
        return False
    if is_id_shaped(col.name):
        return False
    return not _is_single_column_key(col)


def find_candidate(dataset: Dataset) -> tuple[CumulativeCandidate | None, list[str]]:
    """The one (entity, temporal) pair this dataset's shape supports, paired
    with every eligible measure column, or ``None`` when an entity key or a
    temporal column is missing outright -- the acceptance criterion that a
    table lacking either is skipped, not silently reported as clean.

    Returns ``(candidate, notes)``: ``notes`` states the skip when there is
    one, and names any additional entity/temporal candidate this dataset had
    that was not tested, so narrowing to one pair is never silent.

    Where more than one entity or temporal candidate exists, the pair that is
    also the table's own proven composite key wins -- the strongest possible
    evidence that this table really is one row per entity per period.
    Failing that, the first of each, in column order.
    """

    entities = [c.name for c in dataset.columns if _is_entity_key(c)]
    temporals = [c.name for c in dataset.columns if _is_temporal_candidate(c)]

    if not entities or not temporals:
        missing = []
        if not entities:
            missing.append("entity key")
        if not temporals:
            missing.append("temporal column")
        return None, [
            "cumulative-measure check skipped: no "
            + " or ".join(missing)
            + " found; detecting a running total needs both"
        ]

    composite_pair = next(
        (
            (e, t)
            for key in dataset.composite_keys
            for e in entities
            for t in temporals
            if e in key and t in key
        ),
        None,
    )
    entity, temporal = composite_pair or (entities[0], temporals[0])

    measures = [
        c.name
        for c in dataset.columns
        if c.name not in (entity, temporal) and _is_measure_candidate(c)
    ]

    notes: list[str] = []
    skipped_entities = [e for e in entities if e != entity]
    skipped_temporals = [t for t in temporals if t != temporal]
    if skipped_entities or skipped_temporals:
        skipped = ", ".join(skipped_entities + skipped_temporals)
        notes.append(
            f"cumulative-measure check tested only {entity} x {temporal}; "
            f"also eligible but not tested: {skipped}"
        )
    if not measures:
        notes.append(
            f"cumulative-measure check skipped: {entity} x {temporal} has an "
            "entity key and a temporal column but no eligible numeric "
            "measure column"
        )
        return None, notes
    return CumulativeCandidate(entity, temporal, measures), notes


def probe_sql(identifier: str, candidate: CumulativeCandidate) -> str:
    """Aggregate-only SQL (DuckDB-flavored; transpiled per dialect by
    :func:`probe_statements`) computing, for every measure in one pass, the
    fraction of within-entity consecutive observations where the value
    decreased, ignoring ties, beside the accumulation evidence (#1862): how
    often it rose, and the most increases and distinct values any one entity
    shows. The per-entity grouping is what separates a running total, which
    builds up step by step inside an entity, from a flat amount that stepped
    once or a 0/1 flag, which no entity ever accumulates; the per-entity
    columns carry an ``e_`` prefix so the outer ``SUM``/``MAX`` never read a
    same-named alias as a nested aggregate on ClickHouse. Never projects a
    measure's own value: each is only compared, inside a ``CASE WHEN``, to
    its own lag, or counted distinct."""

    table = _quote_identifier(identifier)
    entity = _quote_part(candidate.entity)
    temporal = _quote_part(candidate.temporal)

    lag_cols = [f"{entity} AS dex_entity"]
    per_entity = []
    totals = []
    for i, measure in enumerate(candidate.measures):
        m = _quote_part(measure)
        cur, prev = f"m_{i}", f"p_{i}"
        lag_cols.append(
            f"{m} AS {cur}, LAG({m}) OVER (PARTITION BY {entity} "
            f"ORDER BY {temporal}) AS {prev}"
        )
        per_entity.append(
            f"COUNT(CASE WHEN {prev} IS NOT NULL AND {cur} IS NOT NULL "
            f"AND {cur} != {prev} THEN 1 END) AS obs_{i}, "
            f"COUNT(CASE WHEN {prev} IS NOT NULL AND {cur} IS NOT NULL "
            f"AND {cur} < {prev} THEN 1 END) AS dec_{i}, "
            f"COUNT(CASE WHEN {prev} IS NOT NULL AND {cur} IS NOT NULL "
            f"AND {cur} > {prev} THEN 1 END) AS e_inc_{i}, "
            f"COUNT(DISTINCT {cur}) AS e_distinct_{i}, "
            f"CASE WHEN COUNT(CASE WHEN {prev} IS NOT NULL AND {cur} IS NOT NULL "
            f"AND {cur} > {prev} THEN 1 END) >= {_MIN_INCREASES_PER_ENTITY} "
            f"AND COUNT(DISTINCT {cur}) >= {_MIN_DISTINCT_PER_ENTITY} "
            f"THEN 1 ELSE 0 END AS e_accum_{i}"
        )
        totals.append(
            f"SUM(obs_{i}) AS obs_{i}, SUM(dec_{i}) AS dec_{i}, "
            f"SUM(inc_{i}) AS inc_{i}, MAX(e_inc_{i}) AS max_inc_{i}, "
            f"MAX(e_distinct_{i}) AS max_distinct_{i}, "
            f"SUM(e_accum_{i}) AS accumulates_{i}"
        )

    return (
        "WITH lagged AS (SELECT "  # noqa: S608
        + ", ".join(lag_cols)
        + f" FROM {table}), per_entity AS (SELECT dex_entity, "
        + ", ".join(per_entity)
        + " FROM lagged GROUP BY dex_entity) SELECT "
        + ", ".join(totals)
        + " FROM per_entity"
    )


def probe_statements(
    datasets_and_candidates: list[tuple[Dataset, CumulativeCandidate]], dialect: str
) -> list[str]:
    """The exact SQL :func:`measure_fractions` will run, one statement per
    dataset, in the adapter's dialect. Exists so a billed caller can dry-run
    the probes for a cost estimate before confirming the spend."""

    return [
        _transpile_probe(probe_sql(dataset.identifier, candidate), dialect)
        for dataset, candidate in datasets_and_candidates
    ]


def _count_or_none(values: dict[str, Any], key: str) -> int | None:
    value = values.get(key)
    return int(value) if value is not None else None


def measure_fractions(
    adapter: Adapter,
    identifier: str,
    candidate: CumulativeCandidate,
    *,
    timeout_seconds: float = 30.0,
) -> dict[str, CumulativeFraction]:
    """Run one probe and return, per measure, its decrease fraction, its
    within-entity observation count and the accumulation evidence beside
    them. A measure with zero within-entity observations (every row is its
    entity's first, or every prior value was null) is omitted rather than
    reported at a meaningless 0/0."""

    sql = _transpile_probe(probe_sql(identifier, candidate), adapter.dialect)
    result = adapter.run_query(sql, max_rows=1, timeout_seconds=timeout_seconds)
    # The probe's aliases are authored lower case, but some connectors fold
    # unquoted result columns to upper case. Normalize once here so both the
    # counts and the #1862 accumulation evidence survive the round trip: a
    # missing evidence field would silently restore the old verdict.
    values = {
        str(column).lower(): value
        for column, value in zip(result.columns, result.cells[0], strict=True)
    }
    fractions: dict[str, CumulativeFraction] = {}
    for i, measure in enumerate(candidate.measures):
        obs = int(values[f"obs_{i}"] or 0)
        if obs <= 0:
            continue
        decreases = int(values[f"dec_{i}"] or 0)
        fractions[measure] = CumulativeFraction(
            decreases / obs,
            obs,
            increases=_count_or_none(values, f"inc_{i}"),
            max_distinct_per_entity=_count_or_none(values, f"max_distinct_{i}"),
            max_increases_per_entity=_count_or_none(values, f"max_inc_{i}"),
            accumulates_per_entity=_count_or_none(values, f"accumulates_{i}"),
        )
    return fractions


#: What every cumulative note says right after the measure's name. The note
#: is the cache's only record of the finding, so :func:`cumulative_columns`
#: reads it back by this marker rather than by a second copy of the sentence.
CUMULATIVE_NOTE_MARKER = " looks cumulative or a point-in-time snapshot:"


def cumulative_columns(data_quality: list[str]) -> set[str]:
    """The measures a dataset's ``data_quality`` notes record as cumulative."""

    return {
        note.split(CUMULATIVE_NOTE_MARKER, 1)[0]
        for note in data_quality
        if CUMULATIVE_NOTE_MARKER in note
    }


def reads_cumulative(
    fraction: float,
    observations: int,
    increases: int | None = None,
    max_distinct_per_entity: int | None = None,
    max_increases_per_entity: int | None = None,
    accumulates_per_entity: int | None = None,
) -> bool | None:
    """The detector's verdict on one measure's probe result: ``True`` for a
    running total or snapshot, ``False`` for a per-row increment, and ``None``
    when there are too few within-entity observations to say either. One
    function so the profile note and `maintain verify`'s additivity check
    (#496) can never disagree about what the same fractions mean.

    Barely decreasing is necessary but no longer sufficient (#1862): where
    the accumulation evidence was measured, some one entity must show at
    least :data:`MIN_INCREASES_PER_ENTITY` increases over at least
    :data:`MIN_DISTINCT_PER_ENTITY` distinct values, however many entities
    each stepped once. Where no entity does, the evidence cannot tell a
    stepped flat amount or a seldom-changing balance from a running total,
    so the verdict is ``None`` rather than ``False``: the caller leaves the
    claim unchecked instead of counting it as passed. A caller that measured
    only a fraction and a count passes no evidence and is judged on the
    fraction alone, as before.

    The qualifying entity is the one the probe counted in
    ``accumulates_per_entity`` (both thresholds met in that same entity);
    when a caller supplies only the older maxima, a lone entity can be the
    witness only if its own ``increases`` clears the bar, so split maxima
    from different entities cannot combine into a verdict."""

    if observations < _MIN_OBSERVATIONS:
        return None
    if fraction > _DECREASE_FRACTION_CEILING:
        return False
    accumulation_measured = (
        accumulates_per_entity is not None
        or increases is not None
        or max_distinct_per_entity is not None
        or max_increases_per_entity is not None
    )
    if not accumulation_measured:
        return True
    if accumulates_per_entity is not None:
        return True if accumulates_per_entity > 0 else None
    if (
        max_increases_per_entity is not None
        and max_increases_per_entity >= _MIN_INCREASES_PER_ENTITY
        and max_distinct_per_entity is not None
        and max_distinct_per_entity >= _MIN_DISTINCT_PER_ENTITY
        and increases is not None
        and increases >= max_increases_per_entity
    ):
        return True
    return None


def _probe_parts(
    result: CumulativeFraction | tuple[Any, ...],
) -> CumulativeFraction:
    """One probe result as a :class:`CumulativeFraction`: itself when it
    already is one, else a legacy ``(fraction, observations)`` pair -- or a
    longer tuple in the same field order -- with the remaining evidence
    unknown."""

    if isinstance(result, CumulativeFraction):
        return result
    values = tuple(result)
    return CumulativeFraction(
        float(values[0]),
        int(values[1]),
        increases=int(values[2]) if len(values) > 2 and values[2] is not None else None,
        max_distinct_per_entity=(
            int(values[3]) if len(values) > 3 and values[3] is not None else None
        ),
        max_increases_per_entity=(
            int(values[4]) if len(values) > 4 and values[4] is not None else None
        ),
        accumulates_per_entity=(
            int(values[5]) if len(values) > 5 and values[5] is not None else None
        ),
    )


def cumulative_verdict(result: CumulativeFraction | tuple[Any, ...]) -> bool | None:
    """The verdict on one already-probed measure, whether the caller holds
    a :class:`CumulativeFraction` or a legacy fraction-and-count pair."""

    parts = _probe_parts(result)
    return reads_cumulative(
        parts.fraction,
        parts.observations,
        increases=parts.increases,
        max_distinct_per_entity=parts.max_distinct_per_entity,
        max_increases_per_entity=parts.max_increases_per_entity,
        accumulates_per_entity=parts.accumulates_per_entity,
    )


def cumulative_measure_notes(
    candidate: CumulativeCandidate,
    fractions: dict[str, CumulativeFraction | tuple[Any, ...]],
) -> list[str]:
    """A data-quality observation per measure that never (or almost never)
    decreases within an entity over time: the consequence named, never a
    value. Silent for a measure with too little evidence, one whose
    decreases are too common to read as a running total, or one that never
    accumulates within an entity (#1862: a flat amount that stepped once, a
    0/1 flag)."""

    notes = []
    for measure in candidate.measures:
        result = fractions.get(measure)
        if result is None:
            continue
        parts = _probe_parts(result)
        fraction, observations = parts.fraction, parts.observations
        if not cumulative_verdict(parts):
            continue
        notes.append(
            f"{measure}{CUMULATIVE_NOTE_MARKER} over "
            f"{observations} consecutive observations within "
            f"{candidate.entity}, ordered by {candidate.temporal}, only "
            f"{fraction:.1%} decreased; summing it across rows multiplies "
            "the true value -- take the latest value per entity, or "
            "difference consecutive values to recover the increment"
        )
    return notes


def _transpile_probe(sql: str, dialect: str) -> str:
    """Render the DuckDB-flavored probe in the active connector's dialect.
    Identity on DuckDB itself, matching ``relationships._transpile_probe``."""

    if dialect == "duckdb":
        return sql
    import sqlglot

    if dialect != "clickhouse":
        return sqlglot.transpile(sql, read="duckdb", write=dialect)[0]
    return (
        sqlglot.parse_one(sql, read="duckdb")
        .transform(_clickhouse_lag)
        .sql(dialect="clickhouse")
    )


def _clickhouse_lag(node):
    """ClickHouse has no ``LAG``; its ``lagInFrame`` reads only inside the
    frame, and fills the first row of a partition with the type's default
    (``0``) rather than NULL, which would count every entity's first row as an
    observation. So the frame is spelled out, and the value made nullable with
    an explicit NULL default, keeping the probe's ``IS NOT NULL`` test honest."""

    from sqlglot import exp

    if isinstance(node, exp.Window) and isinstance(node.this, exp.Lag):
        node.set(
            "this",
            exp.Anonymous(
                this="lagInFrame",
                expressions=[
                    exp.Anonymous(this="toNullable", expressions=[node.this.this]),
                    exp.Literal.number(1),
                    exp.Null(),
                ],
            ),
        )
        node.set(
            "spec",
            exp.WindowSpec(
                kind="ROWS",
                start="UNBOUNDED",
                start_side="PRECEDING",
                end="CURRENT ROW",
            ),
        )
    return node


def _quote_identifier(identifier: str) -> str:
    return ".".join(_quote_part(p) for p in identifier.split("."))


def _quote_part(name: str) -> str:
    escaped = name.replace('"', '""')
    return f'"{escaped}"'
