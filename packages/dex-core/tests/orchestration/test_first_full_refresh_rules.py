"""The first full refresh's rule, read without dbt (#1740).

:func:`~exmergo_dex_core.dagster.ejected.check_first_build` and what it reads,
over a stand-in for Dagster's step context and for the dbt resource, so each
branch is pinned without a warehouse. The orchestration fixture's
``test_first_full_refresh.py`` and ``test_first_full_refresh_inputs.py`` run
the same rule on real Dagster and real dbt.
"""

from __future__ import annotations

import io
import json
import os
import re
from dataclasses import dataclass, field
from typing import Any

import pytest

dg = pytest.importorskip("dagster")

from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY  # noqa: E402

from exmergo_dex_core.dagster.ejected import (  # noqa: E402
    RELATIONS_MARKER,
    PartitionedRunConfig,
    PartitionedRunRefusedError,
    PartitionGroup,
    _read_invocation,
    check_first_build,
    full_range,
    full_refresh_refusal,
    read_relations,
    refresh_args,
    relations_macro_defined,
)
from exmergo_dex_core.errors import DexError  # noqa: E402
from exmergo_dex_core.orchestration_schedule import RELATIONS_MACRO  # noqa: E402

MODEL = "model.shop.fct_events"
OTHER = "model.shop.fct_clicks"
DAILY = dg.DailyPartitionsDefinition(start_date="2026-01-01", timezone="UTC")
HOURLY = dg.HourlyPartitionsDefinition(start_date="2026-12-01-00:00", timezone="UTC")
# The macro where the plan writes it: the file named after it.
MANIFEST = {
    "macros": {
        "macro.shop.dex_relations_exist": {
            "name": RELATIONS_MACRO,
            "original_file_path": f"macros/{RELATIONS_MACRO}.sql",
        }
    }
}


def _answer(found: dict[str, bool]) -> str:
    return f"{RELATIONS_MARKER} {json.dumps(found)}"


# --- the answer line ---------------------------------------------------------------


def test_the_answer_is_read_among_other_log_lines() -> None:
    messages = [
        "Running with dbt=1.12.5",
        None,
        f"reading relations; the answer line reads {RELATIONS_MARKER} {{}}",
        _answer({MODEL: True, OTHER: False}),
        "done",
    ]
    assert read_relations(messages, [MODEL, OTHER]) == {MODEL: True, OTHER: False}


def test_a_text_log_lines_timestamp_is_read_past() -> None:
    line = f"21:58:18  {_answer({MODEL: False})}"
    assert read_relations([line], [MODEL]) == {MODEL: False}
    coloured = f"\x1b[0m21:58:18.123  {_answer({MODEL: True})}"
    assert read_relations([coloured], [MODEL]) == {MODEL: True}


@pytest.mark.parametrize(
    ("messages", "fragment"),
    [
        ([], "logged no answer"),
        (["nothing here"], "logged no answer"),
        ([_answer({MODEL: True}), _answer({MODEL: True})], "logged 2 answers"),
        ([f"{RELATIONS_MARKER} {{not json}}"], "not JSON"),
        ([_answer({})], "a relation type, null, or true/false for each"),
        ([_answer({MODEL: 1})], "a relation type, null, or true/false for each"),
        (
            [_answer({MODEL: "yes it is"})],
            "a relation type, null, or true/false for each",
        ),
        (
            [_answer({MODEL: ""})],
            "a relation type, null, or true/false for each",
        ),
        (
            [_answer({MODEL: True, OTHER: "table"})],
            "a relation type, null, or true/false for each",
        ),
        (
            [_answer({MODEL: True, OTHER: True})],
            "a relation type, null, or true/false for each",
        ),
        ([f"{RELATIONS_MARKER} [true]"], "logged no answer"),
    ],
)
def test_any_other_answer_refuses_the_run(messages: list, fragment: str) -> None:
    with pytest.raises(PartitionedRunRefusedError, match=fragment) as refused:
        read_relations(messages, [MODEL])
    # The macro's own text is never repeated.
    assert "not json" not in str(refused.value)
    assert "yes it is" not in str(refused.value)


def test_every_refusal_is_a_dex_error() -> None:
    assert issubclass(PartitionedRunRefusedError, DexError)


# --- the range ---------------------------------------------------------------------


def test_the_whole_range_is_the_first_through_the_latest_partition() -> None:
    from .partition_runs import frozen_clock

    with frozen_clock():
        keys = DAILY.get_partition_keys()
        assert full_range(DAILY) == (keys[0], keys[-1])
        hours = HOURLY.get_partition_keys()
        assert full_range(HOURLY) == (hours[0], hours[-1])
        assert full_range(HOURLY)[0] == "2026-12-01-00:00"


def test_a_definition_with_no_partition_yet_has_no_range() -> None:
    future = dg.DailyPartitionsDefinition(start_date="2999-01-01", timezone="UTC")
    assert full_range(future) is None
    refused = full_refresh_refusal(("2999-01-01", "2999-01-01"), None)
    assert refused is not None and "whole range" in refused


@pytest.mark.parametrize("definition", [DAILY, HOURLY], ids=["day", "hour"])
def test_only_the_whole_range_takes_the_flag(definition) -> None:
    keys = definition.get_partition_keys()
    whole = (keys[0], keys[-1])
    assert full_refresh_refusal(whole, whole) is None
    for selected in ((keys[0], keys[0]), (keys[-1], keys[-1]), (keys[0], keys[-2])):
        refused = full_refresh_refusal(selected, whole)
        assert refused is not None
        assert f"{selected[0]}...{selected[1]}" in refused
        assert f"{whole[0]}...{whole[1]}" in refused


def test_two_groups_each_judge_by_their_own_definition() -> None:
    daily, hourly = full_range(DAILY), full_range(HOURLY)
    assert daily is not None and hourly is not None
    assert full_refresh_refusal(hourly, hourly) is None
    assert full_refresh_refusal(daily, daily) is None
    assert full_refresh_refusal(daily, hourly) is not None


# --- the macro ---------------------------------------------------------------------


def test_the_macro_is_found_by_its_name_in_any_file() -> None:
    assert relations_macro_defined(MANIFEST)
    moved = {
        "macros": {
            "macro.shop.dex_relations_exist": {
                "name": RELATIONS_MACRO,
                "original_file_path": "macros/ops/relation_reads.sql",
            }
        }
    }
    assert relations_macro_defined(moved)
    renamed = {"macros": {"macro.shop.other": {"name": "other"}}}
    assert not relations_macro_defined(renamed)
    assert not relations_macro_defined({})


# --- the run -----------------------------------------------------------------------


@dataclass
class _Range:
    start: str
    end: str


@dataclass
class _Spec:
    key: Any
    metadata: dict[str, Any]


@dataclass
class _AssetsDef:
    partitions_def: Any
    specs: list[_Spec]


@dataclass
class _OpContext:
    op_config: Any = None


@dataclass
class _Log:
    lines: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def info(self, text: str) -> None:
        self.lines.append(text)

    def warning(self, text: str) -> None:
        self.warnings.append(text)


@dataclass
class _Context:
    """What :func:`check_first_build` and :func:`refresh_args` read of
    Dagster's step context."""

    assets_def: _AssetsDef
    selected_asset_keys: set
    keys: tuple[str, str] | None
    config: Any = None
    log: _Log = field(default_factory=_Log)
    run_id: str = "the-run-id"

    @property
    def has_partition_key(self) -> bool:
        return self.keys is not None and self.keys[0] == self.keys[1]

    @property
    def has_partition_key_range(self) -> bool:
        return self.keys is not None

    @property
    def partition_key_range(self) -> _Range:
        assert self.keys is not None
        return _Range(*self.keys)

    @property
    def partition_time_window(self) -> Any:
        assert self.keys is not None
        definition = self.assets_def.partitions_def
        start = definition.time_window_for_partition_key(self.keys[0]).start
        end = definition.time_window_for_partition_key(self.keys[1]).end
        return dg.TimeWindow(start, end)

    @property
    def op_execution_context(self) -> _OpContext:
        return _OpContext(self.config)


class _Event:
    def __init__(self, msg: str) -> None:
        self.raw_event = {"info": {"msg": msg}}


class _Invocation:
    def __init__(self, lines: list[str], ok: bool) -> None:
        self._lines, self._ok = lines, ok

    def stream_raw_events(self):
        return (_Event(line) for line in self._lines)

    def is_successful(self) -> bool:
        return self._ok


@dataclass
class _Dbt:
    """dbt, answering ``run-operation`` with ``lines``."""

    lines: list[str]
    ok: bool = True
    calls: list[list[str]] = field(default_factory=list)

    def cli(self, args, raise_on_error=True):
        assert raise_on_error is False
        self.calls.append(list(args))
        return _Invocation(self.lines, self.ok)


GROUP = PartitionGroup(grain="day", start="2026-01-01", unique_ids=(MODEL,), select="x")


def _context(keys, *, definition=DAILY, selected=True, config=None) -> _Context:
    key = dg.AssetKey("fct_events")
    spec = _Spec(key=key, metadata={DAGSTER_DBT_UNIQUE_ID_METADATA_KEY: MODEL})
    return _Context(
        assets_def=_AssetsDef(partitions_def=definition, specs=[spec]),
        selected_asset_keys={key} if selected else set(),
        keys=keys,
        config=config,
    )


def _check(context, dbt, *, full_refresh=False, manifest=MANIFEST) -> None:
    check_first_build(
        context, GROUP, full_refresh=full_refresh, manifest=manifest, dbt=dbt
    )


def test_a_run_with_no_partition_reads_nothing() -> None:
    dbt = _Dbt([])
    _check(_context(None), dbt, full_refresh=True, manifest={})
    assert dbt.calls == []


def test_a_run_of_checks_alone_reads_nothing() -> None:
    dbt = _Dbt([])
    _check(_context(("2026-03-05", "2026-03-05"), selected=False), dbt, manifest={})
    assert dbt.calls == []


def test_the_flag_over_a_narrow_range_is_refused_before_any_dbt() -> None:
    from .partition_runs import frozen_clock

    dbt = _Dbt([_answer({MODEL: False})])
    with frozen_clock():
        first, last = full_range(DAILY)
        with pytest.raises(
            PartitionedRunRefusedError, match=re.escape(f"{first}...{last}")
        ):
            _check(_context((last, last)), dbt, full_refresh=True)
    assert dbt.calls == []


def test_a_missing_macro_is_refused_before_any_dbt() -> None:
    dbt = _Dbt([_answer({MODEL: True})])
    with pytest.raises(PartitionedRunRefusedError, match=RELATIONS_MACRO) as refused:
        _check(_context(("2026-03-05", "2026-03-05")), dbt, manifest={"macros": {}})
    assert "dex transform plan" in str(refused.value)
    assert dbt.calls == []


def test_the_relation_read_is_one_run_operation_over_the_selected_models() -> None:
    dbt = _Dbt([_answer({MODEL: True})])
    _check(_context(("2026-03-05", "2026-03-05")), dbt)
    (call,) = dbt.calls
    assert call[:2] == ["run-operation", RELATIONS_MACRO]
    assert json.loads(call[call.index("--args") + 1]) == {"unique_ids": [MODEL]}


def test_dbt_failing_inside_the_read_refuses_the_run() -> None:
    dbt = _Dbt(["Compilation Error: secret detail"], ok=False)
    with pytest.raises(
        PartitionedRunRefusedError, match="dbt failed inside"
    ) as refused:
        _check(_context(("2026-03-05", "2026-03-05")), dbt)
    assert "secret detail" not in str(refused.value)


def test_a_never_built_model_without_the_flag_is_refused_naming_it() -> None:
    from .partition_runs import frozen_clock

    dbt = _Dbt([_answer({MODEL: False})])
    with frozen_clock():
        first, last = full_range(DAILY)
        with pytest.raises(PartitionedRunRefusedError) as refused:
            _check(_context(("2026-03-05", "2026-03-05")), dbt)
    message = str(refused.value)
    assert "fct_events was never built" in message
    assert "full_refresh: true" in message
    assert f"{first}...{last}" in message


def test_a_never_built_model_with_the_flag_over_the_whole_range_proceeds() -> None:
    from .partition_runs import frozen_clock

    dbt = _Dbt([_answer({MODEL: False})])
    with frozen_clock():
        _check(_context(full_range(DAILY)), dbt, full_refresh=True)
    assert len(dbt.calls) == 1


def test_a_built_model_proceeds_without_the_flag() -> None:
    dbt = _Dbt([_answer({MODEL: True})])
    _check(_context(("2026-03-05", "2026-03-05")), dbt)
    assert len(dbt.calls) == 1


# --- the flag reaching dbt ---------------------------------------------------------


def test_the_flag_reaches_dbt_only_on_a_partitioned_run() -> None:
    on = {"full_refresh": True}
    assert refresh_args(_context(full_range(DAILY), config=on)) == ["--full-refresh"]
    assert refresh_args(_context(full_range(DAILY), config={})) == []
    assert refresh_args(_context(full_range(DAILY), config=None)) == []
    # No partition (a job of checks): no flag, whatever the config says.
    assert refresh_args(_context(None, config=on)) == []


def test_the_run_config_defaults_to_no_refresh() -> None:
    assert PartitionedRunConfig().full_refresh is False
    assert PartitionedRunConfig(full_refresh=True).full_refresh is True


# --- what the review asked of the rule ---------------------------------------------


def test_latest_is_read_at_the_runs_start_not_the_steps() -> None:
    """A run created before a partition boundary and started after it is
    judged on the range it was launched over."""

    from datetime import UTC, datetime

    created = datetime(2026, 3, 5, 23, 59, 50, tzinfo=UTC)
    assert full_range(DAILY, created) == ("2026-01-01", "2026-03-04")
    hourly = dg.HourlyPartitionsDefinition(
        start_date="2026-03-05-00:00", timezone="UTC"
    )
    assert full_range(hourly, datetime(2026, 3, 5, 10, 59, 50, tzinfo=UTC)) == (
        "2026-03-05-00:00",
        "2026-03-05-09:00",
    )


def test_the_runs_start_is_read_from_dagsters_run_record() -> None:
    from datetime import UTC, datetime

    from exmergo_dex_core.dagster.ejected import run_started

    created = datetime(2026, 3, 5, 23, 59, 50)

    class _Record:
        create_timestamp = created

    class _Instance:
        def get_run_record_by_id(self, run_id):
            assert run_id == "r1"
            return _Record()

    class _Run:
        run_id = "r1"

    class _WithRecord:
        instance = _Instance()
        run = _Run()

    assert run_started(_WithRecord()) == created.replace(tzinfo=UTC)
    # No record to read: the clock, as before.
    assert run_started(object()) is None


def test_the_read_passes_the_builds_vars_and_reads_at_info() -> None:
    dbt = _Dbt([_answer({MODEL: True})])
    check_first_build(
        _context(("2026-03-05", "2026-03-05")),
        GROUP,
        full_refresh=False,
        manifest=MANIFEST,
        dbt=dbt,
        build_flags=["--vars", '{"region": "emea"}'],
    )
    (call,) = dbt.calls
    assert call[call.index("--vars") + 1] == '{"region": "emea"}'
    assert call[call.index("--log-level") + 1] == "info"
    assert "--no-quiet" in call


def test_the_builds_last_vars_are_the_ones_passed() -> None:
    from exmergo_dex_core.dagster.ejected import read_args

    assert read_args(["build", "--vars", "{a: 1}", "--vars", "{b: 2}"]) == [
        "--vars",
        "{b: 2}",
    ]
    assert read_args(["build", "--vars={c: 3}"]) == ["--vars", "{c: 3}"]
    assert read_args(["build"]) == []


def test_the_read_takes_the_builds_connection_flags_and_nothing_build_only() -> None:
    from exmergo_dex_core.dagster.ejected import read_args

    args = [
        "build",
        "--select",
        "fct_events",
        "--full-refresh",
        "--profile",
        "other",
        "-t",
        "dev",
        "--target=prod",
        "--profiles-dir",
        "/etc/dbt",
        "--vars",
        "{a: 1}",
    ]
    assert read_args(args) == [
        "--vars",
        "{a: 1}",
        "--profile",
        "other",
        "--target",
        "prod",
        "--profiles-dir",
        "/etc/dbt",
    ]


@dataclass
class _DbtByTarget:
    """dbt whose model exists only in the targets ``built_in``: each
    ``run-operation`` answers for the ``--target`` it was passed."""

    built_in: frozenset[str]
    calls: list[list[str]] = field(default_factory=list)

    def cli(self, args, raise_on_error=True):
        assert raise_on_error is False
        self.calls.append(list(args))
        flags = _read_flags(args)
        target = flags.get("--target", "the profile's default")
        return _Invocation([_answer({MODEL: target in self.built_in})], True)


def _read_flags(args) -> dict[str, str]:
    from exmergo_dex_core.dagster.ejected import read_args

    found = read_args(list(args))
    return dict(zip(found[::2], found[1::2], strict=True))


def test_a_model_built_only_in_the_builds_target_reads_as_built() -> None:
    from exmergo_dex_core.dagster.ejected import read_args

    dbt = _DbtByTarget(built_in=frozenset({"prod"}))
    check_first_build(
        _context(("2026-03-05", "2026-03-05")),
        GROUP,
        full_refresh=False,
        manifest=MANIFEST,
        dbt=dbt,
        build_flags=read_args(["build", "--target", "prod"]),
    )
    (call,) = dbt.calls
    assert call[call.index("--target") + 1] == "prod"


def test_a_model_absent_from_the_builds_target_reads_as_never_built() -> None:
    from exmergo_dex_core.dagster.ejected import read_args

    dbt = _DbtByTarget(built_in=frozenset())
    with pytest.raises(PartitionedRunRefusedError, match="never built"):
        check_first_build(
            _context(("2026-03-05", "2026-03-05")),
            GROUP,
            full_refresh=False,
            manifest=MANIFEST,
            dbt=dbt,
            build_flags=read_args(["build", "--target", "prod"]),
        )


def test_a_never_built_version_is_named_by_its_label() -> None:
    versioned = "model.shop.fct_events.v2"
    manifest = {
        **MANIFEST,
        "nodes": {versioned: {"name": "fct_events", "version": 2}},
    }
    group = PartitionGroup(
        grain="day", start="2026-01-01", unique_ids=(versioned,), select="x"
    )
    key = dg.AssetKey("fct_events_v2")
    context = _Context(
        assets_def=_AssetsDef(
            partitions_def=DAILY,
            specs=[
                _Spec(key=key, metadata={DAGSTER_DBT_UNIQUE_ID_METADATA_KEY: versioned})
            ],
        ),
        selected_asset_keys={key},
        keys=("2026-03-05", "2026-03-05"),
    )
    with pytest.raises(PartitionedRunRefusedError, match=r"fct_events\.v2 was never"):
        check_first_build(
            context,
            group,
            full_refresh=False,
            manifest=manifest,
            dbt=_Dbt([_answer({versioned: False})]),
        )


def test_a_run_queued_past_midnight_keeps_its_launched_range() -> None:
    """The whole range as it stood when the run was created takes the flag,
    though a partition boundary passed before the step started."""

    from datetime import UTC, datetime

    created = datetime(2026, 3, 5, 23, 59, 50, tzinfo=UTC)

    class _Record:
        create_timestamp = created

    class _Instance:
        def get_run_record_by_id(self, run_id):
            return _Record()

    class _Run:
        run_id = "r1"

    context = _context(("2026-01-01", "2026-03-04"))
    context.instance = _Instance()  # type: ignore[attr-defined]
    context.run = _Run()  # type: ignore[attr-defined]
    dbt = _Dbt([_answer({MODEL: False})])
    _check(context, dbt, full_refresh=True)
    assert len(dbt.calls) == 1
    # Read on today's clock instead, the same range is refused.
    with pytest.raises(
        PartitionedRunRefusedError, match=re.escape("2026-01-01...2026-03-04")
    ):
        _check(_context(("2026-01-01", "2026-03-04")), _Dbt([]), full_refresh=True)


# --- the read's job environment (#1921) --------------------------------------------


class _StreamingInvocation:
    """An invocation whose events are produced when they are streamed, as
    dbt's are when it runs."""

    def __init__(self, events) -> None:
        self._events = events

    def stream_raw_events(self):
        return self._events()

    def is_successful(self) -> bool:
        return True


@dataclass
class _DbtBySchema:
    """dbt whose model exists only in the schemas ``built_in``: each
    ``run-operation`` answers for the schema a profile reading
    ``env_var('ORCHESTRATOR', 'local')`` names in the environment dbt starts
    in, read when the invocation streams."""

    built_in: frozenset[str]
    seen: list[dict[str, str | None]] = field(default_factory=list)

    def cli(self, args, raise_on_error=True):
        assert raise_on_error is False

        def events():
            self.seen.append(
                {name: os.environ.get(name) for name in ("ORCHESTRATOR", "JOB_RUN_ID")}
            )
            schema = os.environ.get("ORCHESTRATOR", "local")
            yield _Event(_answer({MODEL: schema in self.built_in}))

        return _StreamingInvocation(events)


def test_a_model_built_in_the_job_environments_schema_reads_as_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A profile naming its schema from ``ORCHESTRATOR``: the model an
    earlier run built where the build writes (``dagster``) is found by the
    read, and one partition proceeds."""

    monkeypatch.delenv("ORCHESTRATOR", raising=False)
    monkeypatch.delenv("JOB_RUN_ID", raising=False)
    dbt = _DbtBySchema(built_in=frozenset({"dagster"}))

    _check(_context(("2026-03-05", "2026-03-05")), dbt)

    assert dbt.seen == [{"ORCHESTRATOR": "dagster", "JOB_RUN_ID": "the-run-id"}]
    # Restored after the read, as after the build: neither variable is left.
    assert "ORCHESTRATOR" not in os.environ
    assert "JOB_RUN_ID" not in os.environ


def test_a_model_absent_from_the_job_environments_schema_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same profile with the model only where an unset ``ORCHESTRATOR``
    points (``local``, the decoy): the read looks where the build writes,
    finds nothing, and refuses naming the flag and the whole range."""

    from .partition_runs import frozen_clock

    monkeypatch.setenv("ORCHESTRATOR", "local")
    monkeypatch.setenv("JOB_RUN_ID", "an-outer-run")
    dbt = _DbtBySchema(built_in=frozenset({"local"}))
    with frozen_clock():
        first, last = full_range(DAILY)
        with pytest.raises(PartitionedRunRefusedError) as refused:
            _check(_context(("2026-03-05", "2026-03-05")), dbt)

    message = str(refused.value)
    assert "fct_events was never built" in message
    assert "full_refresh: true" in message
    assert f"{first}...{last}" in message
    assert dbt.seen == [{"ORCHESTRATOR": "dagster", "JOB_RUN_ID": "the-run-id"}]
    # Restored after the refusal too: what the process held stands again.
    assert os.environ["ORCHESTRATOR"] == "local"
    assert os.environ["JOB_RUN_ID"] == "an-outer-run"


# --- models configured full_refresh: false (#1913) ---------------------------------


def test_a_built_model_with_full_refresh_false_warns_on_full_refresh() -> None:
    """An already-built model whose effective manifest config sets
    ``full_refresh: false`` proceeds on a whole-range full refresh and logs
    a warning naming it, because dbt ignores ``--full-refresh``."""

    from .partition_runs import frozen_clock

    manifest = {
        **MANIFEST,
        "nodes": {
            MODEL: {"name": "fct_events", "config": {"full_refresh": False}},
        },
    }
    dbt = _Dbt([_answer({MODEL: "table"})])
    with frozen_clock():
        context = _context(full_range(DAILY))
        _check(context, dbt, full_refresh=True, manifest=manifest)

    assert len(dbt.calls) == 1
    assert len(context.log.warnings) == 1
    warning = context.log.warnings[0]
    assert "fct_events" in warning
    assert "full_refresh: false" in warning


def test_a_never_built_model_with_full_refresh_false_does_not_warn() -> None:
    """A never-built model has no relation to keep, so dbt builds the whole
    range from scratch even with ``full_refresh: false``."""

    from .partition_runs import frozen_clock

    manifest = {
        **MANIFEST,
        "nodes": {
            MODEL: {"name": "fct_events", "config": {"full_refresh": False}},
        },
    }
    dbt = _Dbt([_answer({MODEL: None})])
    with frozen_clock():
        context = _context(full_range(DAILY))
        _check(context, dbt, full_refresh=True, manifest=manifest)

    assert context.log.warnings == []


def test_a_built_model_with_full_refresh_false_is_silent_without_flag() -> None:
    manifest = {
        **MANIFEST,
        "nodes": {
            MODEL: {"name": "fct_events", "config": {"full_refresh": False}},
        },
    }
    dbt = _Dbt([_answer({MODEL: "table"})])
    context = _context(("2026-03-05", "2026-03-05"))
    _check(context, dbt, full_refresh=False, manifest=manifest)

    assert context.log.warnings == []


def test_only_built_models_with_full_refresh_false_are_named_by_label() -> None:
    from .partition_runs import frozen_clock

    versioned = "model.shop.fct_events.v2"
    normal = "model.shop.fct_clicks"
    unbuilt = "model.shop.fct_orders"
    manifest = {
        **MANIFEST,
        "nodes": {
            versioned: {
                "name": "fct_events",
                "version": 2,
                "config": {"full_refresh": False},
            },
            normal: {"name": "fct_clicks", "config": {"full_refresh": True}},
            unbuilt: {"name": "fct_orders", "config": {"full_refresh": False}},
        },
    }
    group = PartitionGroup(
        grain="day",
        start="2026-01-01",
        unique_ids=(versioned, normal, unbuilt),
        select="x",
    )
    keys = {
        dg.AssetKey("fct_events_v2"): versioned,
        dg.AssetKey("fct_clicks"): normal,
        dg.AssetKey("fct_orders"): unbuilt,
    }
    specs = [
        _Spec(key=k, metadata={DAGSTER_DBT_UNIQUE_ID_METADATA_KEY: uid})
        for k, uid in keys.items()
    ]
    dbt = _Dbt([_answer({versioned: "table", normal: "table", unbuilt: None})])
    with frozen_clock():
        context = _Context(
            assets_def=_AssetsDef(partitions_def=DAILY, specs=specs),
            selected_asset_keys=set(keys),
            keys=full_range(DAILY),
        )
        check_first_build(context, group, full_refresh=True, manifest=manifest, dbt=dbt)

    assert len(context.log.warnings) == 1
    warning = context.log.warnings[0]
    assert "fct_events.v2" in warning
    assert "fct_clicks" not in warning
    assert "fct_orders" not in warning


def test_a_built_model_that_leaves_full_refresh_unset_does_not_warn() -> None:
    from .partition_runs import frozen_clock

    manifest = {
        **MANIFEST,
        "nodes": {MODEL: {"name": "fct_events", "config": {"full_refresh": None}}},
    }
    dbt = _Dbt([_answer({MODEL: "table"})])
    with frozen_clock():
        context = _context(full_range(DAILY))
        _check(context, dbt, full_refresh=True, manifest=manifest)
    assert context.log.warnings == []


def test_a_view_with_full_refresh_false_does_not_warn() -> None:
    """dbt replaces a view with a table even when ``full_refresh: false``."""

    from .partition_runs import frozen_clock

    manifest = {
        **MANIFEST,
        "nodes": {MODEL: {"name": "fct_events", "config": {"full_refresh": False}}},
    }
    dbt = _Dbt([_answer({MODEL: "view"})])
    with frozen_clock():
        context = _context(full_range(DAILY))
        _check(context, dbt, full_refresh=True, manifest=manifest)
    assert context.log.warnings == []


# --- v2 relation types (#1925) -----------------------------------------------------


def test_read_relations_accepts_v2_relation_types_and_null() -> None:
    third = "model.shop.fct_orders"
    payload = {MODEL: "table", OTHER: "view", third: None}
    assert read_relations([_answer(payload)], list(payload)) == payload


def test_a_view_without_the_flag_is_refused_naming_it() -> None:
    dbt = _Dbt([_answer({MODEL: "view"})])
    with pytest.raises(PartitionedRunRefusedError, match=r"fct_events \(is a view\)"):
        _check(_context(("2026-03-05", "2026-03-05")), dbt)


def test_a_table_without_the_flag_proceeds_silently() -> None:
    dbt = _Dbt([_answer({MODEL: "table"})])
    context = _context(("2026-03-05", "2026-03-05"))
    _check(context, dbt)
    assert context.log.warnings == []


def test_a_view_with_the_flag_over_the_whole_range_proceeds_and_logs() -> None:
    from .partition_runs import frozen_clock

    dbt = _Dbt([_answer({MODEL: "view"})])
    with frozen_clock():
        context = _context(full_range(DAILY))
        _check(context, dbt, full_refresh=True)
    assert any("never built" in line for line in context.log.lines)


def test_a_missing_v2_relation_keeps_no_relation_message() -> None:
    dbt = _Dbt([_answer({MODEL: None})])
    with pytest.raises(PartitionedRunRefusedError, match="no relation on this target"):
        _check(_context(("2026-03-05", "2026-03-05")), dbt)


def test_a_v1_boolean_answer_keeps_behavior_and_warns() -> None:
    dbt_ok = _Dbt([_answer({MODEL: True})])
    context_ok = _context(("2026-03-05", "2026-03-05"))
    _check(context_ok, dbt_ok)
    assert any(
        "dex transform macro dex_relations_exist" in w for w in context_ok.log.warnings
    )

    dbt_missing = _Dbt([_answer({MODEL: False})])
    context_missing = _context(("2026-03-05", "2026-03-05"))
    with pytest.raises(PartitionedRunRefusedError, match="no relation on this target"):
        _check(context_missing, dbt_missing)
    assert any(
        "dex transform macro dex_relations_exist" in w
        for w in context_missing.log.warnings
    )


# --- keeping dbt run-operation output off stdout (#1913) ---------------------------


class _FakeProcess:
    def __init__(self, raw_lines: list[bytes], returncode: int = 0) -> None:
        self.stdout = io.BytesIO(b"".join(raw_lines))
        self.returncode = returncode

    def poll(self) -> int:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        return self.returncode

    def terminate(self) -> None:
        pass

    def kill(self) -> None:
        pass


class _ProcessInvocation:
    """A ``DbtCliInvocation`` stand-in backed by a subprocess pipe whose
    ``stream_raw_events()`` echoes to stdout as dagster-dbt does."""

    def __init__(self, raw_lines: list[bytes], returncode: int = 0) -> None:
        self.process = _FakeProcess(raw_lines, returncode=returncode)
        self._returncode = returncode
        self.streamed = False

    def stream_raw_events(self):
        import sys

        self.streamed = True
        for raw in self.process.stdout:
            text = raw.decode("utf-8").strip()
            try:
                parsed = json.loads(text)
            except ValueError:
                sys.stdout.write(text + "\n")
                continue
            sys.stdout.write(parsed["info"]["msg"] + "\n")
            yield _Event(parsed["info"]["msg"])

    def is_successful(self) -> bool:
        return self._returncode == 0


@dataclass
class _ProcessDbt:
    raw_lines: list[bytes]
    returncode: int = 0
    invocations: list[_ProcessInvocation] = field(default_factory=list)

    def cli(self, args, raise_on_error=True):
        assert raise_on_error is False
        inv = _ProcessInvocation(self.raw_lines, returncode=self.returncode)
        self.invocations.append(inv)
        return inv


def _json_event(msg: str, *, level: str = "info") -> bytes:
    return (json.dumps({"info": {"msg": msg, "level": level}}) + "\n").encode("utf-8")


def test_the_relation_read_writes_nothing_to_stdout(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Neither parsed dbt JSON events nor unparsed stdout lines from
    ``dbt run-operation`` reach the step's stdout (#1913)."""

    dbt = _ProcessDbt(
        [
            b"plugin banner printed outside json\n",
            _json_event("Running with dbt=1.12.5"),
            _json_event(_answer({MODEL: True})),
        ]
    )

    _check(_context(("2026-03-05", "2026-03-05")), dbt)

    captured = capsys.readouterr()
    assert captured.out == ""
    assert not dbt.invocations[0].streamed


def test_a_dbt_error_event_refuses_without_echoing_to_stdout(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An error event in dbt's JSON log fails the read even if the process
    exits 0, and none of dbt's text reaches stdout or the failure message."""

    dbt = _ProcessDbt(
        [
            _json_event("secret database error detail", level="error"),
            _json_event(_answer({MODEL: True})),
        ],
        returncode=0,
    )

    with pytest.raises(PartitionedRunRefusedError, match="dbt failed inside") as err:
        _check(_context(("2026-03-05", "2026-03-05")), dbt)

    assert "secret database error detail" not in str(err.value)
    assert capsys.readouterr().out == ""


def test_dbt_exiting_nonzero_refuses_the_run() -> None:
    dbt = _ProcessDbt([_json_event(_answer({MODEL: True}))], returncode=1)
    with pytest.raises(PartitionedRunRefusedError, match="dbt failed inside"):
        _check(_context(("2026-03-05", "2026-03-05")), dbt)


def test_a_cancelled_read_stops_dbt() -> None:
    class _Cancelled(io.BytesIO):
        def __iter__(self):
            raise KeyboardInterrupt

    stopped = []
    invocation = _ProcessInvocation([])
    invocation.process.stdout = _Cancelled()
    invocation.process.poll = lambda: None
    invocation.process.terminate = lambda: stopped.append(True)
    with pytest.raises(KeyboardInterrupt):
        _read_invocation(invocation)
    assert stopped == [True]
