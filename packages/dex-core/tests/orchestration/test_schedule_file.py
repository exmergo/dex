"""``dex_schedule.yml`` version 1: what loads and what refuses, offline (#1720).

No Dagster and no dbt: the reader is stdlib and PyYAML, so these run in the
ordinary unit suite. Each refusal the issue lists is a pair: the file built to
break it, which must refuse naming the entry, and the same file with the fault
removed, which must load.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core.orchestration_schedule import (
    ScheduleFileError,
    load_schedule,
    read_schedule,
)

from .fixture import SCHEDULE_TEXT

HEAD = "version: 1\nentries:\n"


def _entry(body: str) -> str:
    return HEAD + body


PAIRS = [
    # (case, breaks, holds, what the refusal says)
    (
        "an unknown version",
        SCHEDULE_TEXT.replace("version: 1", "version: 2", 1),
        SCHEDULE_TEXT,
        "is version 2; this release reads version 1 only",
    ),
    (
        "a later version with a key of its own",
        SCHEDULE_TEXT.replace("version: 1", "version: 2", 1) + "defaults: {tz: UTC}\n",
        SCHEDULE_TEXT,
        "is version 2; this release reads version 1 only",
    ),
    (
        "freshness on a source entry",
        _entry(
            "  - source: shop.shipments\n    trigger: observation\n"
            "    probe: {rung: metadata}\n"
            "    freshness: {kind: materialized_within, fail_window: 30s}\n"
        ),
        _entry(
            "  - source: shop.shipments\n    trigger: observation\n"
            "    probe: {rung: metadata}\n"
        ),
        "source shop.shipments: a source entry takes no freshness",
    ),
    (
        "a tz on a source entry",
        _entry("  - source: shop.shipments\n    trigger: none\n    tz: UTC\n"),
        _entry("  - source: shop.shipments\n    trigger: none\n"),
        "source shop.shipments: a source entry takes no tz",
    ),
    (
        "a version written as text",
        SCHEDULE_TEXT.replace("version: 1", "version: '1'", 1),
        SCHEDULE_TEXT,
        "this release reads version 1 only",
    ),
    (
        "an unknown trigger",
        _entry("  - model: a\n    trigger: hourly\n"),
        _entry("  - model: a\n    trigger: none\n"),
        "model a: trigger 'hourly' is not one this version reads",
    ),
    (
        "an unknown freshness kind",
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_soon, fail_window: 6h}\n"
        ),
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h}\n"
        ),
        "model a: freshness kind 'materialized_soon'",
    ),
    (
        "materialized_by without deadline_cron",
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
            "    freshness: {kind: materialized_by, lower_bound_delta: 2h}\n"
        ),
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
            "    freshness: {kind: materialized_by, lower_bound_delta: 2h,"
            ' deadline_cron: "0 7 * * *"}\n'
        ),
        "model a: materialized_by needs a deadline_cron",
    ),
    (
        "freshness.tz",
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h, tz: UTC}\n"
        ),
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h}\n"
        ),
        "model a: freshness carries no tz",
    ),
    (
        "freshness.timezone",
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h,"
            " timezone: UTC}\n"
        ),
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h}\n"
        ),
        "model a: freshness carries no tz",
    ),
    (
        "on_cron without tz",
        _entry('  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n'),
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
        ),
        "model a: on_cron needs a tz",
    ),
    (
        "on_cron without cron",
        _entry("  - model: a\n    trigger: on_cron\n    tz: UTC\n"),
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
        ),
        "model a: on_cron needs a cron",
    ),
    (
        "tz on a downstream entry",
        _entry("  - model: a\n    trigger: downstream\n    tz: UTC\n"),
        _entry("  - model: a\n    trigger: downstream\n"),
        "model a: a downstream entry takes no tz",
    ),
    (
        "tz on an observation entry",
        _entry(
            "  - source: shop.orders\n    trigger: observation\n    tz: UTC\n"
            "    probe: {rung: metadata}\n"
        ),
        _entry(
            "  - source: shop.orders\n    trigger: observation\n"
            "    probe: {rung: metadata}\n"
        ),
        "source shop.orders: a observation entry takes no tz",
    ),
    (
        "a non-IANA zone",
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: CET+1\n'
        ),
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: CET\n'
        ),
        "model a: tz: timezone 'CET+1' is not an IANA time zone name",
    ),
    (
        "observation without a probe",
        _entry("  - source: shop.orders\n    trigger: observation\n"),
        _entry(
            "  - source: shop.orders\n    trigger: observation\n"
            "    probe: {rung: metadata}\n"
        ),
        "source shop.orders: an observation entry names its probe",
    ),
    (
        "a template anywhere in the file",
        _entry("  - model: a\n    trigger: none\n    not_carried: ['{{ x }}']\n"),
        _entry("  - model: a\n    trigger: none\n    not_carried: [freshness.days]\n"),
        "line 5 holds '{{'",
    ),
    (
        "a template in a comment",
        _entry("  # {{ env.DBT_TARGET }}\n  - model: a\n    trigger: none\n"),
        _entry("  # the target\n  - model: a\n    trigger: none\n"),
        "line 3 holds '{{'",
    ),
    (
        "a key written twice",
        _entry("  - model: a\n    trigger: none\n    trigger: downstream\n"),
        _entry("  - model: a\n    trigger: none\n"),
        "the key 'trigger' is written twice",
    ),
    (
        "a model named twice",
        _entry(
            "  - model: a\n    trigger: none\n  - model: a\n    trigger: downstream\n"
        ),
        _entry(
            "  - model: a\n    trigger: none\n  - model: b\n    trigger: downstream\n"
        ),
        "model a has two entries",
    ),
    (
        "a key this version does not read",
        _entry("  - model: a\n    trigger: none\n    priority: high\n"),
        _entry("  - model: a\n    trigger: none\n"),
        "model a has a key this version does not read: priority",
    ),
    (
        "a source triggered on a cron",
        _entry(
            '  - source: shop.orders\n    trigger: on_cron\n    cron: "0 5 * * *"\n'
            "    tz: UTC\n"
        ),
        _entry("  - source: shop.orders\n    trigger: none\n"),
        "source shop.orders: a source takes trigger observation or none",
    ),
    (
        "a model observed",
        _entry("  - model: a\n    trigger: observation\n    probe: {rung: metadata}\n"),
        _entry("  - model: a\n    trigger: downstream\n"),
        "model a: a model takes trigger on_cron or downstream or none",
    ),
    (
        "partitions with a key this version does not read",
        _entry("  - model: a\n    trigger: none\n    partitions: {kind: daily}\n"),
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: day, start: '2026-01-01'}\n"
        ),
        "model a's partitions has a key this version does not read: kind",
    ),
    (
        "partitions at a grain this version does not read",
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: week, start: '2026-01-01'}\n"
        ),
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: hour, start: '2026-01-01'}\n"
        ),
        "model a: partitions grain 'week' is not one this version reads",
    ),
    (
        "partitions starting on no calendar day",
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: day, start: '2026-02-30'}\n"
        ),
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: day, start: 2026-02-28}\n"
        ),
        "model a: partitions start '2026-02-30' is not a calendar day",
    ),
    (
        "partitions starting at a time of day",
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: hour, start: '2026-01-01 05:00'}\n"
        ),
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: hour, start: '2026-01-01'}\n"
        ),
        "model a: partitions start is a day, written YYYY-MM-DD",
    ),
    (
        "partitions on a source entry",
        _entry(
            "  - source: shop.shipments\n    trigger: none\n"
            "    partitions: {grain: day, start: '2026-01-01'}\n"
        ),
        _entry("  - source: shop.shipments\n    trigger: none\n"),
        "source shop.shipments: a source entry takes no partitions",
    ),
    (
        "a scan probe with no column",
        _entry(
            "  - source: shop.orders\n    trigger: observation\n"
            "    probe: {rung: scan}\n"
        ),
        _entry(
            "  - source: shop.orders\n    trigger: observation\n"
            "    probe: {rung: scan, column: placed_at}\n"
        ),
        "source shop.orders: a scan probe names the column it reads",
    ),
    (
        "declaration evidence with no field",
        _entry("  - model: a\n    trigger: none\n    evidence: {kind: declaration}\n"),
        _entry(
            "  - model: a\n    trigger: none\n"
            "    evidence:\n"
            "      {kind: declaration, field: freshness.max_lag, basis: capture}\n"
        ),
        "model a: declaration evidence names the field",
    ),
    (
        "a duration that is not one",
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: soon}\n"
        ),
        _entry(
            "  - model: a\n    trigger: downstream\n"
            "    freshness: {kind: materialized_within, fail_window: 6h, margin: 30m}\n"
        ),
        "model a: freshness.fail_window 'soon' is not a duration",
    ),
    (
        "a job with no cron",
        SCHEDULE_TEXT + "jobs:\n  - name: checks\n    tz: UTC\n    select: tag:x\n",
        SCHEDULE_TEXT
        + 'jobs:\n  - name: checks\n    cron: "0 3 * * *"\n    tz: UTC\n'
        + "    select: tag:x\n",
        "job checks needs a cron",
    ),
]


@pytest.mark.parametrize(
    ("breaks", "fragment"),
    [(p[1], p[3]) for p in PAIRS],
    ids=[p[0] for p in PAIRS],
)
def test_the_break_case_refuses_naming_the_entry(breaks, fragment):
    with pytest.raises(ScheduleFileError) as raised:
        load_schedule(breaks)
    assert fragment in str(raised.value)


@pytest.mark.parametrize("holds", [p[2] for p in PAIRS], ids=[p[0] for p in PAIRS])
def test_the_hold_case_loads(holds):
    assert load_schedule(holds).version == 1


def test_the_fixtures_schedule_reads_whole():
    schedule = load_schedule(SCHEDULE_TEXT)
    names = [(e.kind, e.name, e.trigger) for e in schedule.entries]
    assert names == [
        ("model", "stg_orders", "on_cron"),
        ("model", "stg_shipments", "on_cron"),
        ("model", "stg_order_items", "downstream"),
        ("model", "order_item_lines", "on_cron"),
        ("source", "shop.shipments", "observation"),
    ]
    shipments = schedule.entries[1]
    assert shipments.tz == "Europe/Rome"
    assert shipments.freshness is not None
    assert (
        shipments.freshness.deadline_cron,
        shipments.freshness.lower_bound_delta,
    ) == (
        "0 7 * * *",
        7200,
    )
    assert shipments.evidence == {
        "kind": "declaration",
        "field": "freshness.deadline",
        "basis": "business",
    }


def test_each_entry_keeps_its_text_as_written():
    schedule = load_schedule(SCHEDULE_TEXT)
    for entry in schedule.entries:
        assert entry.text in SCHEDULE_TEXT
        assert entry.text.startswith(f"  - {entry.kind}: {entry.name}\n")
    # Every line of the file below `entries:` belongs to exactly one entry.
    assert (
        "".join(e.text for e in schedule.entries)
        == SCHEDULE_TEXT.split("entries:\n", 1)[1]
    )


def test_a_missing_file_is_refused_naming_it(tmp_path):
    with pytest.raises(ScheduleFileError, match=r"no dex_schedule.yml at"):
        read_schedule(tmp_path / "dex_schedule.yml")


def test_a_file_that_exists_is_read(tmp_path):
    path = tmp_path / "dex_schedule.yml"
    path.write_text(SCHEDULE_TEXT, encoding="utf-8")
    assert len(read_schedule(path).entries) == 5


# --- CodeRabbit's review of #1785 ---------------------------------------------------


def test_a_dotted_version_label_is_read_as_dbt_writes_it():
    schedule = load_schedule(_entry("  - model: orders.v1.1\n    trigger: none\n"))
    assert schedule.entries[0].name == "orders.v1.1"


def test_a_version_label_that_is_not_one_is_refused():
    with pytest.raises(ScheduleFileError, match="version's label"):
        load_schedule(_entry("  - model: orders.vx\n    trigger: none\n"))


def test_a_sequence_as_a_mapping_key_is_refused_by_line():
    with pytest.raises(ScheduleFileError, match="line 3: a mapping key is a sequence"):
        load_schedule(_entry("  - ? [model, a]\n    : x\n"))


def test_a_crlf_file_keeps_its_line_endings_and_its_own_digest(tmp_path):
    lf, crlf = tmp_path / "lf.yml", tmp_path / "crlf.yml"
    lf.write_bytes(SCHEDULE_TEXT.encode())
    crlf.write_bytes(SCHEDULE_TEXT.replace("\n", "\r\n").encode())
    read_lf, read_crlf = read_schedule(lf), read_schedule(crlf)
    assert read_crlf.entries[0].text.endswith("\r\n")
    assert read_lf.entries[0].text.endswith("}\n")
    assert read_lf.sha256 != read_crlf.sha256


def test_two_flow_entries_on_one_line_keep_their_own_text():
    schedule = load_schedule(
        "version: 1\nentries: [{model: a, trigger: none}, {model: b, trigger: none}]\n"
    )
    assert [e.text for e in schedule.entries] == [
        "{model: a, trigger: none}",
        "{model: b, trigger: none}",
    ]


def test_aliased_values_under_freshness_are_refused_without_walking_them():
    import time

    # Inside the freshness block, each key references the one before twice:
    # walking every nested value visits about 2**23 leaves before the unknown
    # keys are refused.
    keys = ["l0: &l0 [1, 1]"] + [
        f"l{i}: &l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, 23)
    ]
    text = _entry(
        "  - model: a\n    trigger: downstream\n"
        "    freshness: {kind: materialized_within, fail_window: 6h, "
        + ", ".join(keys)
        + "}\n"
    )
    started = time.perf_counter()
    with pytest.raises(ScheduleFileError, match="does not read: l0"):
        load_schedule(text)
    assert time.perf_counter() - started < 1.0


# --- an aliased value is never formatted (#1785's second review) ----------------------


def _chain(depth: int) -> list[str]:
    """``depth`` anchors, each doubling the one before: ``*l{depth-1}`` is
    2**depth items, written in ``depth`` short lines."""

    return ["&l0 [x, x]"] + [f"&l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, depth)]


def _refused_quickly(text: str) -> str:
    import time

    started = time.perf_counter()
    with pytest.raises(ScheduleFileError) as raised:
        load_schedule(text)
    assert time.perf_counter() - started < 1.0
    message = str(raised.value)
    assert "'x'" not in message  # the expansion is never repeated
    return message


def test_an_aliased_freshness_kind_is_refused_without_formatting_it():
    anchors = ", ".join(f"a{i}: {a}" for i, a in enumerate(_chain(24)))
    message = _refused_quickly(
        _entry(
            "  - model: a\n    trigger: downstream\n"
            f"    freshness: {{{anchors}, kind: *l23}}\n"
        )
    )
    assert "freshness kind a list, where a name belongs" in message


def test_an_aliased_evidence_field_is_refused_without_formatting_it():
    message = _refused_quickly(
        _entry(
            "  - model: a\n    trigger: none\n"
            f"    evidence: {{kind: default, field: [{', '.join(_chain(24))}]}}\n"
        )
    )
    assert "evidence field is text, not a list" in message


def test_an_aliased_version_is_refused_without_formatting_it():
    message = _refused_quickly(
        "entries:\n  - model: a\n    trigger: none\n"
        f"    evidence: {{kind: default, field: x, note: [{', '.join(_chain(24))}]}}\n"
        "version: *l23\n"
    )
    assert "is version a list, where a name belongs" in message


def test_a_zone_that_is_not_text_is_refused_without_formatting_it():
    message = _refused_quickly(
        _entry(
            '  - model: a\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: [x]\n'
        )
    )
    assert "tz is an IANA time zone name, written as text, not a list" in message


def test_a_name_that_is_a_name_is_still_shown_as_written():
    message = _refused_quickly(_entry("  - model: a\n    trigger: hourly\n"))
    assert "trigger 'hourly' is not one this version reads" in message


# --- the final pass before merge ------------------------------------------------------


def test_a_key_a_version_1_file_does_not_read_is_still_refused():
    with pytest.raises(ScheduleFileError, match="the file has a key this version"):
        load_schedule(SCHEDULE_TEXT + "defaults: {tz: UTC}\n")


def test_partitions_are_read_onto_the_entry():
    """A model entry's ``partitions`` (#1738), its column included, and an
    unquoted start YAML reads as a date."""

    (first, second) = load_schedule(
        _entry(
            "  - model: a\n    trigger: none\n"
            "    partitions: {grain: day, start: 2026-01-01, column: loaded_at}\n"
            "  - model: b\n    trigger: none\n"
        )
    ).entries
    assert first.partitions is not None
    assert (first.partitions.grain, first.partitions.start) == ("day", "2026-01-01")
    assert first.partitions.column == "loaded_at"
    assert second.partitions is None


def test_a_quoted_column_name_is_read_as_written():
    """A column a declaration accepts (a quoted output with a space) loads as
    the partitions' column; a line break or an empty name does not."""

    (entry,) = load_schedule(
        _entry(
            "  - model: a\n    trigger: none\n"
            '    partitions: {grain: day, start: "2026-01-01", column: "event time"}\n'
        )
    ).entries
    assert entry.partitions is not None and entry.partitions.column == "event time"
    for bad in ('"a\\nb"', '" "'):
        with pytest.raises(ScheduleFileError, match="partitions column"):
            load_schedule(
                _entry(
                    "  - model: a\n    trigger: none\n"
                    "    partitions: {grain: day, start: '2026-01-01', "
                    f"column: {bad}}}\n"
                )
            )
