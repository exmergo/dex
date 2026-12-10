"""What a MotherDuck instance bills, and what a command against it will cost.

Shared by the MotherDuck adapter (live, billed reads, #822) and ``dex mirror``
(#1793), and deliberately import-light: the mirror's writer and its tests read
this module without pulling a connector in.

MotherDuck bills two ways. A ``pulse`` instance bills per query, in Compute
Units, with a one CU-second minimum per query and no cooldown. Every other size
bills wall clock per second while the instance is up, with a one-minute minimum
and a billed cooldown tail after the last query. The instance size cannot be
discovered with a read-scaling token, so it is declared in ``.dex/config.yml``
as a committed cost boundary, the way a pinned Snowflake warehouse is.

The rates below are starting points named as constants, measured on a live
account (2026-12): a 110.7 MB copy took 6.1 s of Pulse server execution and
157 s on the clock, so a copy is download-bound and is priced from transfer
bytes at :data:`DOWNLOAD_BYTES_PER_SECOND`, while a scan is priced from scanned
bytes at :data:`SCAN_BYTES_PER_SECOND`. Both err high on purpose.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

#: The instance sizes MotherDuck sells, smallest first.
INSTANCES = ("pulse", "standard", "jumbo", "mega", "giga")

#: Default billed cooldown per size, in seconds. Pulse has none.
DEFAULT_COOLDOWN_SECONDS: dict[str, int] = {
    "pulse": 0,
    "standard": 60,
    "jumbo": 60,
    "mega": 300,
    "giga": 600,
}

#: The configurable cooldown range on a wall-clock size.
COOLDOWN_RANGE = (60, 86400)

#: us-east-1 list price per instance-hour, the dollar translation used where
#: ``compute_unit_price_usd`` is unset. Giga takes the fees addendum's higher
#: rate rather than the pricing page's, so the translation errs high.
HOURLY_USD: dict[str, float] = {
    "pulse": 0.60,
    "standard": 2.40,
    "jumbo": 4.80,
    "mega": 12.00,
    "giga": 36.00,
}

#: Bytes a wall-clock instance scans per second, for pricing a live statement.
SCAN_BYTES_PER_SECOND = 200 * 1024 * 1024
#: Bytes a Pulse instance scans per CU-second, for pricing a live statement.
PULSE_SCAN_BYTES_PER_SECOND = 200 * 1024 * 1024
#: Storage bytes a copy moves to this machine per wall-clock second. A copy is
#: download-bound, so this, not the scan rate, prices ``dex mirror``. Measured
#: end to end on the wall clock (2026-12): 84 MB of storage in 157 s, about
#: 0.55 MB/s, and 1.5 MB in 2.5 s, about 0.6 MB/s. The 18 MB/s the same copy
#: reached on the server is not what a copy waits for. Set lower so the
#: estimate errs high.
DOWNLOAD_BYTES_PER_SECOND = 512 * 1024
#: Wall-clock seconds each copy spends before its first byte arrives (attach,
#: planning, the round trip), added to every table's line.
COPY_OVERHEAD_SECONDS = 2.0

#: A wall-clock size bills at least this many seconds per command.
WALL_CLOCK_MINIMUM_SECONDS = 60.0
#: A Pulse instance bills at least one CU-second per query.
PULSE_STATEMENT_MINIMUM_SECONDS = 1.0

#: The line the cooldown tail is priced under, beside the per-table lines.
COOLDOWN_LINE = "(instance cooldown)"
#: The line that tops a wall-clock command up to the one-minute minimum.
MINIMUM_LINE = "(one-minute minimum)"

#: The two environment variables the MotherDuck extension reads a token from.
TOKEN_VARIABLES = ("MOTHERDUCK_TOKEN", "motherduck_token")

#: A database name Dex will put after ``md:``: a plain identifier, so nothing
#: in config can smuggle a connection option, a share URL or a path in.
DATABASE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

#: Schemas that are never a source: MotherDuck's own catalog and Dex's mirror
#: bookkeeping.
HIDDEN_SCHEMAS = ("md_information_schema", "_dex_mirror")


#: DuckDB's storage block size. ``pragma_storage_info`` names the blocks a
#: table's segments sit in but not their bytes, so a table's compressed size is
#: its distinct blocks times this: exact for a large table, high for a small one
#: that shares a block.
BLOCK_SIZE_BYTES = 262144

#: The catalog statement that reads a table's compressed bytes. Takes the
#: quoted three-part name as its one parameter. ``count`` in the storage info is
#: a value count per segment, not bytes, so it is never summed for size.
STORAGE_BYTES_SQL = (
    "SELECT COUNT(DISTINCT block_id) FILTER (WHERE block_id >= 0) "
    "+ COALESCE(SUM(len(additional_block_ids)), 0) "
    "FROM pragma_storage_info(?)"
)


def token_present(environ: Mapping[str, str]) -> bool:
    """Whether either token variable is set and non-empty. Without one the
    extension starts an interactive browser login, so Dex refuses first."""

    return any(environ.get(name, "").strip() for name in TOKEN_VARIABLES)


def connection_string(database: str, version: str) -> str:
    """The live read target: one database, nothing else attached, local file
    reads disabled, and Dex's queries tagged in MotherDuck's history."""

    agent = re.sub(r"[^A-Za-z0-9._-]", "_", f"dex/{version}")
    return f"md:{database}?attach_mode=single&saas_mode=true&custom_user_agent={agent}"


def cooldown_for(instance: str, cooldown_seconds: int | None) -> int:
    """The billed cooldown tail: the configured one, else the size's default."""

    if instance == "pulse":
        return 0
    if cooldown_seconds is not None:
        return int(cooldown_seconds)
    return DEFAULT_COOLDOWN_SECONDS[instance]


def scan_rate(instance: str) -> float:
    """Bytes one second of compute scans on this size."""

    return PULSE_SCAN_BYTES_PER_SECOND if instance == "pulse" else SCAN_BYTES_PER_SECOND


def statement_seconds(scan_bytes: float | None, instance: str) -> float:
    """The estimate for one live statement that scans this many bytes: the
    bytes over the size's scan rate, never under one second (a Pulse query's
    one CU-second minimum, and a round trip's worth on a wall-clock size).
    Nothing the command owes beyond its statements is in it: the cooldown is
    quoted once per command, by the handshake."""

    return max(
        PULSE_STATEMENT_MINIMUM_SECONDS, float(scan_bytes or 0) / scan_rate(instance)
    )


def billed(seconds: float, instance: str) -> float:
    """What one statement bills, from its measured wall time: on a pulse
    instance at least one CU-second per query."""

    if instance == "pulse":
        return max(PULSE_STATEMENT_MINIMUM_SECONDS, seconds)
    return seconds


def tail_seconds(instance: str, cooldown_seconds: int | None) -> float:
    """What a wall-clock instance bills after a command's last statement at the
    least: its cooldown. Pulse has none."""

    return float(cooldown_for(instance, cooldown_seconds))


def minimum_top_up(instance: str, spent: float, tail: float) -> float:
    """What tops a wall-clock command up to the one-minute minimum, given the
    statement seconds and the tail it already bills. Zero on pulse."""

    if instance == "pulse":
        return 0.0
    return max(0.0, WALL_CLOCK_MINIMUM_SECONDS - (spent + tail))


def bill_tail(
    gate: object, instance: str, cooldown_seconds: int | None, spent: float
) -> float:
    """Settle what a wall-clock instance bills beyond a command's statements,
    as ledger lines of their own: the cooldown tail after the last one, and the
    top-up to the one-minute minimum. Returns what it booked. A pulse instance
    bills neither."""

    if instance == "pulse":
        return 0.0
    tail = tail_seconds(instance, cooldown_seconds)
    if tail:
        gate.record_billed(tail, job_id=COOLDOWN_LINE)  # type: ignore[attr-defined]
    short = minimum_top_up(instance, spent, tail)
    if short > 0:
        gate.record_billed(short, job_id=MINIMUM_LINE)  # type: ignore[attr-defined]
    return tail + short


@dataclass(frozen=True)
class Estimate:
    """A priced command: compute-seconds per line, and the total."""

    lines: dict[str, float]
    total: float


def price(
    statement_bytes: Mapping[str, float],
    *,
    instance: str,
    cooldown_seconds: int | None,
    bytes_per_second: float,
    per_statement_seconds: float = 0.0,
) -> Estimate:
    """Price one command of statements, each keyed by what it reads.

    On Pulse each statement bills at least one CU-second and there is no tail.
    On every other size the statements are summed, the cooldown is added as a
    line of its own (stated, never hidden), and the command is floored at the
    one-minute minimum, also as a line of its own.
    """

    lines: dict[str, float] = {}
    if instance == "pulse":
        for key, size in statement_bytes.items():
            lines[key] = max(
                PULSE_STATEMENT_MINIMUM_SECONDS,
                float(size) / bytes_per_second + per_statement_seconds,
            )
        return Estimate(lines, sum(lines.values()))
    for key, size in statement_bytes.items():
        lines[key] = float(size) / bytes_per_second + per_statement_seconds
    tail = cooldown_for(instance, cooldown_seconds)
    if tail:
        lines[COOLDOWN_LINE] = float(tail)
    total = sum(lines.values())
    if total < WALL_CLOCK_MINIMUM_SECONDS:
        lines[MINIMUM_LINE] = WALL_CLOCK_MINIMUM_SECONDS - total
        total = WALL_CLOCK_MINIMUM_SECONDS
    return Estimate(lines, total)


def dollars(
    seconds: float, instance: str, compute_unit_price_usd: float | None
) -> float:
    """A dollar translation of compute-seconds: the configured price per
    compute-unit hour where set, else the us-east-1 hourly list price."""

    hourly = (
        compute_unit_price_usd
        if compute_unit_price_usd is not None
        else HOURLY_USD[instance]
    )
    return round(seconds / 3600.0 * hourly, 6)


def describe(
    estimate: Estimate, *, instance: str, compute_unit_price_usd: float | None
) -> dict[str, object]:
    """The estimate as a confirmation payload reads it."""

    return {
        "estimated_seconds": round(estimate.total, 3),
        "per_table_seconds": {
            key: round(value, 3) for key, value in estimate.lines.items()
        },
        "instance": instance,
        "estimated_usd": dollars(estimate.total, instance, compute_unit_price_usd),
        "hint": (
            f"re-run with --confirm --budget <compute-seconds> (at least "
            f"{max(1, int(estimate.total + 0.999))})"
        ),
    }
