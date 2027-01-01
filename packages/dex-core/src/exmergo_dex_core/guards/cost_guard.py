"""Connector-aware cost gating: the preflight-before-spend rule.

Cost is surfaced as a preflight estimate before any spend, and nothing that spends
runs without explicit confirmation. The check order is deliberate:

1. Over-ceiling blocks first, so a blown budget can never be pushed through with
   ``--confirm``.
2. A billed paradigm (bytes-scanned, compute-time, DB load) with no ceiling at all
   is refused: nothing runs without a ceiling.
3. An unconfirmed command on a billed paradigm raises
   :class:`ConfirmationRequiredError` carrying the cost, which the command layer
   maps to a ``needs_confirmation`` envelope.
4. A confirmed, budgeted command in a project that has never decided whether the
   *day's* total is bounded raises
   :class:`SessionCeilingDecisionRequiredError`, a subclass of the above, so the
   default state of every new project is a decision made once rather than a
   warning repeated forever (issue #283). Last, because it is the only check
   whose ask is worth making after the cost has been agreed to, and because the
   cost ask can then carry its suggestion as advice.

``FREE_LOCAL`` (DuckDB) skips step 3 (issue #197): the confirm handshake exists to
gate spend, and a connector that cannot bill has none to gate, so asking for
confirmation there confirms nothing and trains a caller to click through a
handshake that, on every other connector, does. It still skips the ceiling
requirement in step 2, for the same reason (the spend is always zero, so a
numeric budget is meaningless), and DuckDB resource bounds (memory, threads,
read-only) are enforced by the adapter, not here. Billed paradigms are
unaffected: both steps still bind exactly as before.

**The cumulative ceiling is settled against the ledger, so admitting a command
has to be atomic with booking its headroom.** Reading the day's spend and then
deciding leaves a window in which a second command reads the same number and
decides the same way, and both are then legal individually and wrong together.
So an admitted command writes a reservation at its estimate before it runs and
releases it when it settles, both under the store's spend lock. See
:meth:`CostGate.settle` for what an interrupted command leaves behind.
"""

from __future__ import annotations

import hashlib
import math
import statistics
import uuid
from collections.abc import Callable, Collection, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ..envelope import Cost, EstimateQuality, Paradigm, estimate_quality_given
from ..errors import DexError
from ..results import ConfirmationRequest
from ..session_cap import SessionCeilingCap


class CostGuardError(DexError):
    """Base for every cost-guard refusal.

    Every refusal carries the :class:`Cost` it refused on, so the transport layer
    can report the paradigm, the estimate, and the ceiling that bound rather than
    a message the caller has to parse. One attribute on the base rather than one
    per subclass: the boundary reads ``exc.cost`` without knowing which refusal
    it caught.
    """

    def __init__(self, message: str, *, cost: Cost | None = None):
        super().__init__(message)
        self.cost = cost


class OverCeilingError(CostGuardError):
    """The estimate exceeds the ceiling; confirmation cannot override this."""


class CeilingRequiredError(CostGuardError):
    """A billed paradigm was invoked with no ceiling; nothing runs without one."""


class SpendLockTimeoutError(CostGuardError):
    """The spend-admission lock could not be taken, so nothing was admitted.

    A refusal rather than a proceed-anyway, because the lock is the thing that
    makes the cumulative ceiling bind: running without it is the defect this
    guard exists to close. It is also the recoverable kind of refusal, since
    whatever holds the lock is a billed command that will finish.
    """


class LedgerUnreadableError(CostGuardError):
    """The spend ledger could not be read, so billed work was not admitted.

    Fails closed for the same reason :class:`SpendLockTimeoutError` does: the
    day's spend is what the cumulative ceiling is measured against, and admitting
    work against a reading nobody took would put a number in the envelope that no
    ceiling stands behind. Recoverable, because the backend is the thing that is
    unwell rather than the command.

    Only billed admission raises this. A command that cannot spend has no stake
    in the ledger and must not inherit its availability, which is why the day's
    spend is read where work is admitted rather than where the gate is built.
    """


class ConfirmationRequiredError(CostGuardError):
    """The command would spend but was not confirmed, so nothing ran.

    Raised by the gate with just the preflight :class:`Cost`, which is all the
    gate knows. The command layer catches it, attaches ``request`` (the
    agent-facing payload: the estimate in the connector's own unit, the
    per-table breakdown, the hint naming what to re-issue with), and re-raises
    the same exception. One class for one event, enriched as it travels: a
    second class at the command layer would mean two things to catch and two
    things to confuse.

    Not to be confused with :class:`OverCeilingError` or
    :class:`CeilingRequiredError`: confirmation cannot override either.
    """

    # Narrower than the base's optional: this refusal is always raised from a
    # priced gate, so callers read `exc.cost.estimate` without a None check.
    cost: Cost

    def __init__(self, cost: Cost, message: str | None = None):
        super().__init__(
            message
            or (
                "confirmation required: re-run with --confirm (and a --budget "
                "on billed connectors) after reviewing the cost estimate"
            ),
            cost=cost,
        )
        # Starts as just the cost, which is all the gate knows; the command layer
        # replaces it with the full agent-facing payload on the way out. Never
        # None, so a caller can always read it.
        self.request = ConfirmationRequest(cost=cost)


class SessionCeilingDecisionRequiredError(ConfirmationRequiredError):
    """The project has never decided whether the day's total spend is bounded.

    A subclass of :class:`ConfirmationRequiredError` because it is the same
    event in the same channel: a priced ask, nothing spent, recoverable by
    re-issuing the command with one more flag. Every boundary that already turns
    an unmet confirmation into a ``needs_confirmation`` envelope therefore turns
    this one into one too, and a host that catches the base class keeps working
    without knowing this exists.

    Distinct as a class for the one thing that differs: what re-issuing takes.
    The cost ask is answered by ``--confirm --budget``, this one by
    ``--session-ceiling <value>`` or ``--no-session-ceiling``, and the command
    layer has to build a different payload for it.

    ``suggested`` is the starting point the ask names, derived from this
    command's own estimate (see :func:`suggested_session_ceiling`).
    """

    def __init__(self, cost: Cost, *, suggested: float):
        super().__init__(
            cost,
            "no cumulative spend ceiling has been decided for this project: "
            "budget.session_ceiling is unset in .dex/config.yml, so nothing "
            "bounds the day's total across commands. Re-run with "
            f"--session-ceiling {suggested:.0f} to set one, or with "
            "--no-session-ceiling to record that this project runs without "
            "one. You are asked once either way",
        )
        self.suggested = suggested


#: What the one-time ask suggests, as a multiple of the asking command's own
#: estimate. Small on purpose: the number has to be plausible enough to accept
#: unread and loose enough that accepting it does not refuse the next few
#: commands, and a day that runs several commands the size of this one is the
#: shape of an ordinary session. It is a starting point the caller overrides by
#: passing their own number, never a recommendation dex stands behind.
SUGGESTED_SESSION_CEILING_MULTIPLE = 5.0


def suggested_session_ceiling(estimate: float) -> float:
    """The cumulative ceiling the one-time ask names, in the paradigm's own unit.

    Derived from the command in hand rather than from a table of per-connector
    defaults, because the one number dex can honestly reason from is what this
    caller's own work costs: a byte figure that suits a warehouse of ten tables
    is meaningless against one of ten thousand, and a default that fits neither
    would be refused or ignored on its first day.
    """

    return float(math.ceil(estimate * SUGGESTED_SESSION_CEILING_MULTIPLE))


def session_ceiling_undecided(
    paradigm: Paradigm,
    session_ceiling: float | None,
    *,
    declined: bool,
    config_path: Path | None,
    estimate: float,
) -> bool:
    """Whether a billed command has to stop and ask for a cumulative ceiling
    (issue #283).

    ``budget.ceiling`` is refused when missing and ``budget.session_ceiling`` is
    only warned about, and the gap between those two defensible positions is
    where an unbounded day lives. The warning was accurate, well worded, and
    attached to the default state of every new project, which is the condition
    under which warnings stop being read: five billed commands can run bound by
    their per-command caps alone, each carrying the same sentence, with the
    aggregate bounded by nothing. So the default becomes a decision, asked once.

    Four conditions narrow it to exactly that:

    - A billed paradigm with no cumulative ceiling set. ``FREE_LOCAL`` bills
      nothing, so there is no day's total for a cap to bound.
    - The decision was never recorded. Set a ceiling or decline one and this is
      permanently quiet in that project; nothing here re-opens a settled
      decision.
    - There is a committed ``.dex/config.yml`` to record it in. An ad-hoc read
      has nowhere to write an answer, so asking would be asking a question the
      caller cannot answer, and it keeps the warning instead.
    - The command actually priced something. A zero estimate bills nothing and
      gives the ask no honest starting point to name, so the project is asked by
      the next command that does price work.
    """

    return (
        paradigm is not Paradigm.FREE_LOCAL
        and session_ceiling is None
        and not declined
        and config_path is not None
        and estimate > 0
    )


def ledger_field(paradigm: Paradigm) -> str:
    """The ledger key actual spend is recorded under, per paradigm.

    Module level because the session-budget read has to name the same key the
    write will use, and that read happens while building the gate, before there
    is a gate to ask.
    """

    return (
        "billed_seconds"
        if paradigm in (Paradigm.COMPUTE_TIME, Paradigm.DB_LOAD)
        else "billed_bytes"
    )


def spend_field(paradigm: Paradigm) -> str:
    """The envelope key actual spend is reported under, per paradigm.

    Deliberately not :func:`ledger_field`'s spelling: the ledger writes
    ``billed_bytes`` and the envelope reports ``bytes_billed``, and both are
    load-bearing where they are. Module level for the same reason as its
    sibling, so a settlement outside the gate reports the key the gate would.
    """

    return (
        "seconds_billed"
        if paradigm in (Paradigm.COMPUTE_TIME, Paradigm.DB_LOAD)
        else "bytes_billed"
    )


def utc_day_start() -> str:
    """The cutoff the cumulative session budget settles against: today, UTC.

    Module level for :func:`ledger_field`'s reason, and one more: the gate reads
    the day's spend against this cutoff while being built, and ``transform
    build`` settles its own ledger entry outside any gate. Two spellings of
    "today" would put two commands on different days at a UTC boundary.
    """

    return (
        datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()
    )


UPTIME_LINE = "(warehouse uptime)"
"""The line of a per-table estimate that carries a warehouse's uptime overhead
(Snowflake's resume minimum and idle tail): one line, added once per command by
the handshake that shows the estimate, never folded into a statement's price."""

LEDGER_ENTRY_KINDS = ("reservation", "settlement", "release")
"""Every kind a ledger row may declare, and there are no others.

A closed vocabulary because the ledger is an artifact other tooling reads, and
the field a reader filters on to get settled spend has to mean one thing. See
:func:`ledger_row` for the shape the kind sits in.
"""


def ledger_row(
    *,
    connector: str,
    command: str | None,
    entry: str,
    field: str,
    amount: float,
    reservation_id: str | None = None,
    estimate: float | None = None,
    job_id: str | None = None,
    statement_sha256: str | None = None,
    warehouse_claim: dict | None = None,
    operation_ids: list[str] | None = None,
) -> dict:
    """One row of the spend ledger, in the one shape every row has.

    Module level for :func:`ledger_field`'s reason and its corollary: ``transform
    build`` settles outside any gate, so the shape cannot live on the gate or a
    build would write a row that only resembles the others. It resembled them
    closely enough to read as the same record and differed in exactly the way
    that matters, carrying no ``reservation_id`` at all, so a reader joining
    settlements on that key skipped or mis-joined every build.

    **Every key is present on every row, null where it does not apply.** An
    absent key and a null one are different claims: absent says nothing, null
    says this row has no reservation, no estimate, no job. A reservation and a
    release therefore carry ``estimate``, ``job_id`` and ``statement_sha256`` as
    nulls, which no reader has to know about (``spend_total`` sums one numeric
    key and ignores the rest) and which makes the file parse to a stable schema
    for anything that reads it as a table.

    ``amount`` is signed: a release is a reservation with the sign flipped, and
    the three kinds net to actual spend precisely because nothing clamps it.

    ``warehouse_claim`` is what one command claimed of a compute-time
    warehouse's current resume cycle (its name, ``resumed_on``, the epoch end of
    the command's last statement, its AUTO_SUSPEND and what a suspend did), on
    a zero-amount settlement row. The next command that finds the warehouse in
    the same cycle reads it back to charge only what it adds (issue #664).

    ``operation_ids`` is what one row that settles many statements carries in
    place of ``job_id``: the warehouse's identifier of each statement of a dbt
    run whose adapter reported one (issue #585).

    Raises on a kind outside :data:`LEDGER_ENTRY_KINDS`. Every call site passes a
    literal, so this can only fire on a writer being added, which is the moment
    the vocabulary needs defending.
    """

    if entry not in LEDGER_ENTRY_KINDS:
        raise ValueError(
            f"{entry!r} is not a spend-ledger entry kind; the vocabulary is "
            f"closed to {', '.join(LEDGER_ENTRY_KINDS)}"
        )
    return {
        "at": datetime.now(UTC).isoformat(),
        "connector": connector,
        "command": command,
        "entry": entry,
        "reservation_id": reservation_id,
        field: float(amount),
        "estimate": estimate,
        "job_id": job_id,
        "statement_sha256": statement_sha256,
        "warehouse_claim": warehouse_claim,
        "operation_ids": operation_ids,
    }


def no_session_ceiling_warning(
    paradigm: Paradigm, session_ceiling: float | None, *, declined: bool = False
) -> list[str]:
    """The warning a billed command carries when no cumulative cap is set.

    A warning rather than a refusal, deliberately: the per-command ceiling is
    refused when missing because nothing should run unbudgeted, but refusing the
    cumulative one would break every existing user who never set it. The
    asymmetry that made this worth surfacing is that both halves look equally
    enforced from outside, so an unset ``session_ceiling`` reads as a cap that
    bound rather than one that never existed.

    It survives the one-time ask (issue #283) unchanged, including for a project
    that answered it by declining: what the caller needs to know on a result is
    that the day's total was bounded by nothing, and that is equally true either
    way. ``declined`` only names *why* it is unset, so a reader can tell a
    project that decided this from one that was never asked, and so the sentence
    does not keep proposing a decision that has already been made.

    Module level rather than only a :class:`CostGate` method because ``transform
    build`` prices itself outside the gate on the degraded-pricing path and has
    to reach the same sentence; two spellings would drift.
    """

    if paradigm is Paradigm.FREE_LOCAL or session_ceiling is not None:
        return []
    decided = (
        " This project recorded that choice deliberately "
        "(budget.session_ceiling_declined), so nothing will ask again; set "
        "budget.session_ceiling to bound the day."
        if declined
        else ""
    )
    return [
        "no cumulative spend ceiling: budget.session_ceiling is unset in "
        ".dex/config.yml, so this command was bound by its own budget alone and "
        "nothing bounds the day's total across commands. Config is read from "
        "this repo root only, so a ceiling set in another root does not apply "
        f"here.{decided}"
    ]


def unserialized_ledger_warning(
    paradigm: Paradigm, session_ceiling: float | None, serialized: bool
) -> list[str]:
    """The warning a billed command carries when its store cannot serialize the
    spend admission.

    Only when a cumulative ceiling is actually set: with none, there is nothing
    for the lock to protect and :func:`no_session_ceiling_warning` is already
    saying the more useful thing. Both shipped backends implement the lock, so
    this is silent unless a host selected a backend of its own.

    A warning rather than a refusal, which is the same call made for an unset
    cumulative ceiling: refusing would break a host whose backend predates the
    capability, and the reservation still narrows the race from the length of a
    warehouse query to the microseconds around the ledger read.

    Module level beside its siblings for the reason this file already documents:
    ``transform build`` prices itself outside the gate and has to reach the same
    sentence.
    """

    if paradigm is Paradigm.FREE_LOCAL or session_ceiling is None or serialized:
        return []
    return [
        "the cumulative spend ceiling is advisory on this cache backend: it "
        "does not implement the optional spend lock, so two overlapping billed "
        "commands can be admitted against the same headroom and the day's total "
        "can exceed budget.session_ceiling. Select a backend that implements it "
        "(both backends dex ships do), or run billed commands one at a time"
    ]


#: How many recent settled commands a calibration is drawn from. Recent rather
#: than all-time on purpose: the ratio of estimate to actual is a property of
#: the tables a project queries and the way they are partitioned and clustered,
#: and both move. Eight is enough for a median to mean something and short
#: enough to follow the project rather than its history.
CALIBRATION_WINDOW = 8

#: The fewest settled commands a ratio may be drawn from. Two points are a line
#: through two points, not a distribution, and a refusal that quotes one has
#: dressed a coincidence up as evidence. Below this the refusal says it has no
#: ratio, which is a worse answer to have and a better one to give.
CALIBRATION_MINIMUM = 3


@dataclass(frozen=True)
class Calibration:
    """How past estimates on one connector compared with what settled.

    ``median``, ``low`` and ``high`` are fractions of the estimate (0.69 means
    the command billed 69% of what it was priced at), over ``samples`` commands.
    The median rather than the mean because the distribution is skewed and
    thin: one command whose estimate was nearly exact sits beside one that
    scanned a tenth of its upper bound, and eight samples are few enough that a
    mean is dragged wherever the outlier happens to be. ``low`` and ``high``
    are reported alongside so the spread is visible rather than hidden behind
    the one number.
    """

    samples: int
    median: float
    low: float
    high: float


def _magnitude(value: object) -> float | None:
    """``value`` as a float when it is honestly a number, else ``None``.

    Booleans are rejected rather than silently read as 1 and 0, which is what
    ``isinstance(x, int)`` would do with them. The ledger is a JSON file a host
    or a stray script can write to, so a key holding ``true`` is reachable, and
    a spend of 1 invented from it would be a fabricated data point rather than a
    skipped one.
    """

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def settled_ratios(entries: list[dict], *, connector: str, field: str) -> list[float]:
    """One billed-over-estimated ratio per settled command, oldest first.

    Split out of :func:`calibration_from_ledger` because the count is
    load-bearing on its own: a refusal that cannot draw a ratio still has to say
    whether the ledger held nothing or held too little, and those are different
    sentences to an operator deciding whether to look further.

    Four filters decide what counts as a data point, and each closes a way the
    number could lie.

    **One connector only.** ``connector`` is matched on every entry rather than
    trusted from the reader, because a DuckDB history calibrating a BigQuery
    refusal would be worse than no calibration: the two are not the same
    warehouse, the same pricing, or the same estimator. ``field`` does the same
    job one level down, so a seconds figure can never divide a bytes estimate.

    **One command per point, not one statement.** A command that ran six
    statements settled six times against one estimate, and counting each as its
    own point would report six ratios of a sixth each. Entries are grouped by
    ``reservation_id``, which is exactly the "these settlements are one
    command" fact the ledger already records. A settlement without one (a dbt
    build that settled with no gate) is its own group.

    **Nothing that did not finish paying.** A killed process leaves its
    reservation standing with no release, which the ledger documents as the safe
    direction for the ceiling and which here marks a command whose settlements
    are partial by definition. Counting one would report a ratio far below the
    truth and calibrate the next refusal into a budget too small to admit
    anything. Those groups are dropped. An *errored* command is not detectable
    this way (it settles and releases like any other), so it is counted, and
    that is the residual bias in this number: it can read low, never high.

    **Nothing that billed zero.** A cache hit bills nothing against a real
    estimate, which is a true fact about that run and a misleading one about the
    next: the refused command is not going to hit the cache. Excluding them
    leaves the median slightly high, which is the direction a spend guard should
    err in when it is about to influence a budget.
    """

    reserved: set[str] = set()
    released: set[str] = set()
    # Insertion-ordered, so "the last `window` commands" is a slice rather than
    # a sort on a timestamp that a malformed entry could be missing.
    groups: dict[object, list[float]] = {}

    for index, entry in enumerate(entries):
        if entry.get("connector") != connector:
            continue
        reservation = entry.get("reservation_id")
        kind = entry.get("entry")
        if isinstance(reservation, str):
            if kind == "reservation":
                reserved.add(reservation)
            elif kind == "release":
                released.add(reservation)
        estimate = _magnitude(entry.get("estimate"))
        billed = _magnitude(entry.get(field))
        if estimate is None or estimate <= 0 or billed is None:
            continue
        key: object = reservation if isinstance(reservation, str) else ("solo", index)
        group = groups.setdefault(key, [estimate, 0.0])
        group[1] += billed

    abandoned = reserved - released
    return [
        billed / estimate
        for key, (estimate, billed) in groups.items()
        if key not in abandoned and billed > 0
    ]


def calibration_from_ledger(
    entries: list[dict],
    *,
    connector: str,
    field: str,
    window: int = CALIBRATION_WINDOW,
    minimum: int = CALIBRATION_MINIMUM,
) -> Calibration | None:
    """What this connector's settled history says about its own estimates.

    ``None`` when the ledger cannot support a ratio, which is the common case
    early in a project's life and stays a legitimate answer forever: a caller
    turns it into a sentence saying there is no ratio, never into a default one.
    See :func:`settled_ratios` for what counts as a data point.
    """

    return calibration_of(
        settled_ratios(entries, connector=connector, field=field),
        window=window,
        minimum=minimum,
    )


def calibration_of(
    ratios: list[float],
    *,
    window: int = CALIBRATION_WINDOW,
    minimum: int = CALIBRATION_MINIMUM,
) -> Calibration | None:
    """The summary of an already-computed ratio list, or ``None`` if too short.

    The arithmetic half of :func:`calibration_from_ledger`, separate so a caller
    that already holds the ratios (to report how many there were) does not walk
    the ledger a second time to summarize them.
    """

    sampled = ratios[-window:] if window > 0 else []
    if len(sampled) < minimum:
        return None
    return Calibration(
        samples=len(sampled),
        median=statistics.median(sampled),
        low=min(sampled),
        high=max(sampled),
    )


def calibration_clause(
    calibration: Calibration | None,
    *,
    connector: str,
    estimate: float,
    unit: str,
    observed: int = 0,
) -> str:
    """The sentence an over-ceiling refusal carries about its own estimate.

    The refusal itself is correct and stays: a ceiling that confirmation can
    talk past is not a ceiling. What it lacked was any basis for the decision it
    hands back. "Raise the budget or narrow the work" is answered by a guess,
    and the guess is made under the natural, wrong impression that the estimate
    approximates the cost, when a dry run against a partitioned or clustered
    table is an upper bound by construction. Guess low and the command is
    refused a second time; guess high and the ceiling stops meaning anything.

    Two things are said, and the second is the one that keeps the first from
    backfiring. The ratio says what past commands on **this** connector actually
    billed against what they were priced at. Then, because the ceiling is
    checked against the estimate and not against what settles, a caller reading
    only the ratio would set a budget at 69% of the estimate and be refused
    again by arithmetic; so the clause names the figure that admits this
    command and what it would then be expected to cost.

    With too little history it says so rather than implying a ratio, which is
    the whole point of the ``minimum``: an operator told nothing knows to look,
    while one told "about 69%" from two commands has been given a number to
    trust that nothing stands behind. ``observed`` is how many settled commands
    the ledger did hold, so "none yet" and "not enough yet" read as the
    different situations they are.
    """

    if calibration is None:
        held = (
            f"holds only {observed} settled {connector} command"
            f"{'' if observed == 1 else 's'} carrying an estimate, too few to "
            "draw a ratio from"
            if observed
            else f"holds no settled {connector} command carrying an estimate"
        )
        return (
            f"This project's spend ledger {held}, so dex has no observed "
            "estimate-to-actual ratio for this connector and this estimate "
            "should not be read as an approximation of what the work would "
            "bill: on a partitioned or clustered table it is an upper bound"
        )

    likely = estimate * calibration.median
    return (
        f"The last {calibration.samples} settled {connector} commands in this "
        f"project's spend ledger billed a median {calibration.median:.0%} of "
        f"estimate (range {calibration.low:.0%}-{calibration.high:.0%}), so "
        "this estimate is probably an upper bound rather than the cost. The "
        "ceiling binds on the estimate and not on what settles, so admitting "
        f"this command takes a budget above {estimate:,.0f}, at which it would "
        f"be expected to bill around {likely:,.0f} {unit}"
    )


#: Distinguishes "the caller passed no ceiling" from "the caller passed
#: None", which is a real ceiling value meaning unbounded.
_UNSET: Any = object()


def estimate_quality_of(
    adapter: Any,
    estimate: float | None,
    *,
    paradigm: Paradigm,
    unpriced: Collection[str] = (),
) -> EstimateQuality | None:
    """How much this connector's estimate is worth, for this estimate.

    Two inputs, because the answer is a property of both. The connector declares
    what its pricing method can achieve at best (an ``estimate_quality`` class
    attribute, exact on a dry run and approximate on every model of one). This
    call then downgrades to :attr:`~..envelope.EstimateQuality.UNKNOWN` whenever
    pricing was attempted and produced nothing, which is a different state from a
    connector that prices nothing because it bills nothing.

    Duck-typed on the adapter rather than required by the protocol, following
    ``query_estimate``: a third-party adapter that has not declared one reports
    ``unknown`` on a billed paradigm rather than being credited with exactness it
    never claimed.

    ``unpriced`` is the third input (#1099): the codes of the work the command
    runs that ``estimate`` leaves out. The connector's quality answers for the
    statements it priced, not for a command that could not price all of its
    work, so any code lowers it as :func:`~..envelope.estimate_quality_given`
    says. A :class:`~..envelope.Cost` applies the same rule to its own
    ``unpriced``, so a caller that stamps the codes on the cost gets it either way.
    """

    if paradigm is Paradigm.FREE_LOCAL:
        return None
    if estimate is None:
        return EstimateQuality.UNKNOWN
    declared = getattr(adapter, "estimate_quality", None)
    if not isinstance(declared, EstimateQuality):
        return EstimateQuality.UNKNOWN
    return estimate_quality_given(declared, estimate, unpriced)


def preflight(
    estimate: float | None,
    ceiling: float | None,
    *,
    paradigm: Paradigm = Paradigm.FREE_LOCAL,
    confirmed: bool = False,
    estimate_quality: EstimateQuality | None = None,
) -> Cost:
    """Gate a spending command. Returns the cost to stamp into the envelope.

    ``estimate`` and ``ceiling`` are paradigm-relative magnitudes (bytes, credits,
    DBUs, a load score); the unit travels with ``paradigm``.

    Over-ceiling blocks regardless of paradigm, unconditionally, even for
    ``FREE_LOCAL``: an estimate that exceeds an explicitly configured ceiling is
    the caller's own contradiction to resolve, not a spend question. Everything
    after it is a confirmation handshake is emitted only where spend is
    possible (issue #197): ``FREE_LOCAL`` cannot bill, so neither the
    ceiling-required nor the confirmation check applies to it, confirmed or
    not. Every other paradigm is unaffected.
    """

    cost = Cost(
        paradigm=paradigm,
        estimate=estimate,
        ceiling=ceiling,
        estimate_quality=estimate_quality,
    )

    if estimate is not None and ceiling is not None and estimate > ceiling:
        raise OverCeilingError(
            f"estimated cost {estimate} exceeds the ceiling {ceiling} "
            f"({paradigm.value}); raise the budget or narrow the work",
            cost=cost,
        )
    if paradigm is Paradigm.FREE_LOCAL:
        return cost
    if ceiling is None:
        raise CeilingRequiredError(
            f"no ceiling set for a {paradigm.value} connector; pass --budget or "
            "set one in .dex/config.yml",
            cost=cost,
        )
    if not confirmed:
        raise ConfirmationRequiredError(cost)
    return cost


def _cap_shortfall(remaining: int, floor: int, unit: str, reserve: float = 0.0) -> str:
    """The refusal :meth:`CostGate.statement_cap` raises when what is left of
    the budget cannot be expressed as a cap the server will honour.

    Two sentences rather than one per connector: the shortfall is the same
    event whether the floor is one second of statement timeout or BigQuery's
    per-query billing minimum, and the caller's move is the same either way.
    A reserve is named when there is one, because then the budget is not gone:
    it is spoken for by spend the command will owe after its statements.
    """

    shortfall = (
        f"the remaining budget is under one {unit}"
        if floor == 1
        else (
            f"the remaining budget ({remaining:,} {unit}s) is below the "
            f"{floor:,}-{unit} minimum this connector can cap a statement at"
        )
    )
    if reserve > 0:
        shortfall = (
            f"{shortfall} once {reserve:,.0f} {unit}s are held back for what the "
            "warehouse bills outside any statement"
        )
    return f"{shortfall}; raise --budget or narrow the work"


class CostGate:
    """Stateful spend meter for one billed command (class DI: built once in
    ``connect.open_adapter`` and carried by the adapter as ``cost_gate``).

    It wraps :func:`preflight` so the check order stays single-sourced at both
    scopes: once for the whole command (the strict confirm handshake, from a
    free dry-run total) and again per statement on the confirmed run (defense
    in depth, so a drifting estimate stops mid-command instead of overrunning).
    Dry-runs are free and never gated; execution never happens unconfirmed or
    without a ceiling. Billed bytes are appended to the ``.dex/spend.jsonl``
    ledger through ``record`` (functional DI), and the session ceiling is
    settled against spend already in that ledger.

    Four functional dependencies rather than a store, because the gate needs
    four verbs and a store is sixteen: ``read_session_spent`` for the day's
    total, ``record`` to append, ``lock`` to make the pair of them atomic, and
    ``history`` to read settled entries back when a refusal wants to say how
    far this connector's estimates have historically been from what they billed.
    A caller with no ledger (DuckDB, and any gate built directly) passes a plain
    float for the first and omits the rest, which is why those paths need no
    store at all.
    """

    def __init__(
        self,
        *,
        paradigm: Paradigm,
        ceiling: float | None,
        session_ceiling: float | None,
        session_spent: float | Callable[[], float],
        confirmed: bool,
        connector: str,
        command: str | None = None,
        record: Callable[[dict], None] | None = None,
        lock: Callable[[], AbstractContextManager[None]] | None = None,
        session_ceiling_declined: bool = False,
        config_path: Path | None = None,
        history: Callable[[], list[dict]] | None = None,
        session_ceiling_cap: SessionCeilingCap | None = None,
    ):
        self.paradigm = paradigm
        self.ceiling = ceiling
        self.session_ceiling = session_ceiling
        # The host's cap (#787), already folded into `session_ceiling` by
        # whoever built the gate. Held only so a refusal it causes can name it:
        # "raise the session budget in .dex/config.yml" is wrong advice when
        # nothing the file says can lift the bound.
        self.session_ceiling_cap = session_ceiling_cap
        # What this connector's pricing method can achieve at best. Set by the
        # adapter after construction (the gate is built before the adapter that
        # owns it), and read only where a cost is reported, so a gate nobody set
        # it on reports nothing rather than claiming exactness.
        self.estimate_quality: EstimateQuality | None = None
        # The two inputs to the one-time cumulative-ceiling ask (issue #283),
        # beside `session_ceiling` itself: whether this project already declined
        # one, and whether there is a committed config to record an answer in.
        # Both default to the state that keeps the ask silent, so a gate built
        # directly (a test, a host assembling its own) behaves as it did before
        # the ask existed.
        self.session_ceiling_declined = session_ceiling_declined
        self.config_path = config_path
        self.confirmed = confirmed
        self.connector = connector
        self.command = command
        self._record = record
        self._lock = lock
        # Optional fourth verb, read on one path only: an over-ceiling refusal,
        # to say how far this connector's past estimates ran from what settled.
        # Nothing is admitted or refused on it, which is why a store without
        # `spend_entries` simply passes None here and loses a sentence.
        self._history = history
        # The day's ceiling is checked against each command's estimate scaled by
        # this connector's own settled history (#324). Read once per gate and
        # cached, before the admission lock rather than inside it, so a ledger
        # read never makes concurrent commands wait. `_ratio_read` separates
        # "not read yet" from "read, and there is no usable ratio".
        self._session_calibration: Calibration | None = None
        self._ratio_read = False
        # Whether a command was admitted only because its estimate was
        # calibrated, so the envelope can say so (see `warnings`).
        self._admitted_on_calibration = False
        # Spend the warehouse bills for the command as a whole rather than for
        # any statement in it (Snowflake's resume minimum and idle tail), set by
        # the adapter that owns this gate the way `estimate_quality` is.
        # `settle` books it, so every settlement funnel carries it. Returns the
        # amount and the notes that explain it, which land in
        # `settlement_notes` for the command to report.
        self.settle_overhead: Callable[[], tuple[float, list[str]]] | None = None
        self.settlement_notes: list[str] = []
        self._estimated = 0.0
        self._billed = 0.0
        # Spend this command made outside the gate, ledgered by its caller (a
        # dbt run under a watchdog, #1817): it caps what follows, never reported.
        self._external = 0.0
        self._command_estimate: float | None = None
        # What this gate has itself appended to the ledger, netted. Subtracted
        # from every live reading so `session_spent` keeps meaning what it meant
        # when it was a constructor argument: the day's spend belonging to OTHER
        # commands. Without it a gate would read its own reservation back and
        # charge itself for it twice, and every ceiling below would tighten by
        # its own estimate.
        self._ledger_written = 0.0
        self._reserved = 0.0
        # A settlement row whose ledger append failed: the amount is not in
        # the ledger, so `settle` must keep the hold rather than release it.
        self._settlement_failed = False
        self._settled = False
        self._reservation_id = uuid.uuid4().hex[:16]
        self._read_session_spent: Callable[[], float] = (
            session_spent
            if callable(session_spent)
            else (lambda fixed=float(session_spent): fixed)
        )
        # `None` means nobody has read the day's spend yet, which is different
        # from having read a zero. A reader is a ledger call that can fail, and a
        # gate is built for every command on a billed connector including the
        # ones that cannot spend, so reading here would make free work depend on
        # the ledger's availability: `_admission` reads it where the reading is
        # actually load-bearing. A caller who handed over a plain float handed
        # over the answer rather than a way to get it, so there is nothing to
        # defer and that form seeds immediately.
        self.session_spent: float | None = (
            None if callable(session_spent) else self._read_session_spent()
        )

    def _cost(self, estimate: float | None, ceiling: float | None = _UNSET) -> Cost:
        """Every cost this gate reports, built one way.

        Six call sites used to construct this by hand, and the seventh field
        added to :class:`~..envelope.Cost` was missed by all but one of them, so
        a priced refusal came back claiming nothing had been priced. Routing them
        through here is what makes the estimate and its quality inseparable.

        ``ceiling`` defaults to the effective one (the tighter of the command's
        and what is left of the day's), which is what a caller sizing a re-run
        needs; a site with a narrower ceiling in hand passes it.
        """

        return Cost(
            paradigm=self.paradigm,
            estimate=estimate,
            ceiling=self.effective_ceiling() if ceiling is _UNSET else ceiling,
            estimate_quality=estimate_quality_of(
                self, estimate, paradigm=self.paradigm
            ),
        )

    @property
    def reservation_id(self) -> str:
        """The token tying this gate's reservation, settlements, and release together.

        ``transform build`` settles its dbt subprocess outside the gate and stamps
        that row with this token when a gate exists, so the dbt row and any folded
        ``--verify`` statement rows join as one command in :func:`settled_ratios`.
        """

        return self._reservation_id

    @property
    def charged(self) -> float:
        """What this command's statements have been charged so far, by
        estimate, before any of them settled. A caller booking headroom for
        work the gate cannot see (a dbt run under a watchdog, #1817) reads it
        to book exactly what is left."""

        return self._estimated

    def account_external(self, spent: float) -> None:
        """Count spend this command made outside the gate, which its caller
        ledgers itself, against every later statement's cap: a dbt build's
        seconds, before its verification phase runs (#1817). Not a settlement:
        nothing is appended and :attr:`billed` does not move, so the caller's
        own ledger row is the only record of it."""

        self._external += max(float(spent), 0.0)

    @property
    def billed(self) -> float:
        """What this gate has actually charged: its statements, plus whatever
        :meth:`settle` booked for the command as a whole.

        Read it after ``settle`` to have the whole figure. ``transform build``
        is the caller that needs it for its own reporting, because dbt's spend
        is billed outside the gate entirely, so this holds exactly what the
        folded verification phase charged on top of it.
        """

        return self._billed

    @property
    def serialized(self) -> bool:
        """Whether the spend admission is safe from being raced.

        True with a lock, and also true with no ledger writer at all: a gate that
        appends nowhere shares no ledger, so there is nothing for a concurrent
        command to race it on. The second case is every free path and every gate
        built without a store, and folding it in here is what keeps those from
        warning about a ledger they do not have.
        """

        return self._lock is not None or self._record is None

    @contextmanager
    def _admission(self, *, strict: bool = True) -> Iterator[None]:
        """The critical section around read, decide, and book.

        Held for the decision only, never across a warehouse query: a lock that
        spans execution would serialize commands that have no reason to wait for
        each other, and would ask a hosted backend to hold one for minutes.

        ``strict`` is about what an unreadable ledger means at this point.
        Admitting work needs the reading, so a failure there refuses
        (:class:`LedgerUnreadableError`) rather than deciding a ceiling from
        nothing. Settling does not: it re-reads only so the spend summary can
        report the day's total, and the release it performs needs no reading at
        all, so a backend that went away mid-command must not turn a command that
        already ran into a refusal at the end of it. Non-strict leaves the day's
        spend unknown and carries on.
        """

        try:
            with self._lock() if self._lock is not None else nullcontext():
                self._refresh(strict=strict)
                yield
        except TimeoutError as exc:
            raise SpendLockTimeoutError(
                f"could not take the spend lock ({exc}); another billed command "
                "is being admitted. Nothing ran, so re-issuing the same command "
                "is safe",
                cost=self._cost(self._command_estimate, self.ceiling),
            ) from exc

    def _refresh(self, *, strict: bool = True) -> None:
        try:
            spent = self._read_session_spent()
        except Exception as exc:
            # Deliberately broad: the reader is a backend's own code reached
            # through a one-method protocol, so the failure modes are the
            # backend's (a permission error on a file, a driver error, a socket)
            # and enumerating them here would be enumerating every backend that
            # could ever exist. What the gate needs to know is only whether it
            # got a number.
            if strict:
                raise LedgerUnreadableError(
                    f"could not read the spend ledger ({exc}); the day's spend "
                    "is what the cumulative ceiling is measured against, so "
                    "nothing was admitted. Nothing ran, so re-issuing the same "
                    "command is safe",
                    cost=self._cost(self._command_estimate, self.ceiling),
                ) from exc
            self.session_spent = None
            return
        self.session_spent = spent - self._ledger_written

    def session_spent_now(self) -> float | None:
        """The day's spend for a caller that wants to report it, not spend against it.

        The one read outside admission, and guarded rather than fail-closed:
        ``connect test`` exists to say what the connection and the budget look
        like, so a ledger it cannot reach is an answer of "unavailable" on an
        otherwise healthy report rather than a failed command. Nothing decides a
        ceiling from this, which is what makes swallowing the error the right
        call here and the wrong one in :meth:`_admission`.
        """

        self._refresh(strict=False)
        return self.session_spent

    def _append(
        self,
        kind: str,
        amount: float,
        *,
        estimate: float | None = None,
        job_id: str | None = None,
        statement_sha256: str | None = None,
        warehouse_claim: dict | None = None,
    ) -> None:
        """Write one row and charge it to this gate's own running total.

        Named settlement keys rather than the ``**extra`` this used to take, so
        the gate and the build settling outside it reach :func:`ledger_row`
        through signatures that cannot diverge.
        """

        if self._record is None:
            return
        self._record(
            ledger_row(
                connector=self.connector,
                command=self.command,
                entry=kind,
                field=self.ledger_field(),
                amount=amount,
                reservation_id=self._reservation_id,
                estimate=estimate,
                job_id=job_id,
                statement_sha256=statement_sha256,
                warehouse_claim=warehouse_claim,
            )
        )
        self._ledger_written += amount

    def _reserve_to(self, target: float) -> None:
        """Hold ``target`` of the day's headroom, topping up what is held.

        Only with a cumulative ceiling set: a reservation exists to be seen by a
        concurrent command settling against ``session_ceiling``, so with none
        there is nothing it could protect, and writing one anyway would put a
        number in the ledger that no ceiling reads. That keeps the ledger
        byte-identical for every project that never set a daily cap.
        """

        if self.session_ceiling is None or self.paradigm is Paradigm.FREE_LOCAL:
            return
        if target > self._reserved:
            self._append("reservation", target - self._reserved)
            self._reserved = target

    def effective_ceiling(self) -> float | None:
        """The binding ceiling: the per-command budget or what remains of the
        session budget, whichever is tighter. ``None`` only when neither is
        set, which :func:`preflight` then refuses for billed paradigms.

        The session bound needs a reading of the day's spend to exist, and it
        drops out when there is none. That is not a loosened ceiling: admission
        always reads before it decides, so every path that could spend has the
        bound. What reaches here unread is a command that reports a cost without
        ever pricing one, and telling it the session remainder would mean reading
        a ledger on behalf of work that cannot touch it.
        """

        remaining_session = (
            max(self.session_ceiling - self.session_spent, 0.0)
            if self.session_ceiling is not None and self.session_spent is not None
            else None
        )
        bounds = [b for b in (self.ceiling, remaining_session) if b is not None]
        return min(bounds) if bounds else None

    def session_ratio(self) -> float | None:
        """The factor an estimate is scaled by before it meets the day's remainder.

        The worst (``high``) billed-over-estimated ratio among this connector's
        recent settled commands (#324). A dry-run estimate on a partitioned or
        clustered table is an upper bound, and the cumulative ceiling summed
        those bounds as if they were bills, so the last command of a working day
        was refused against headroom that real spending had never touched. The
        worst observed ratio, not the median, because it never admits a command
        the project's own history says would not have fit.

        ``None``, meaning the raw estimate is compared as before, wherever the
        answer would not be honest: no session ceiling, a free connector, no
        history reader, too few settled commands (the same minimum the refusal's
        calibration clause uses), a ratio at or above 1 (calibration only ever
        loosens the daily check, never tightens it), a ratio of 0 (every recent
        command billed nothing, which says nothing about the next), or a history
        read that failed.

        Read before the admission lock and cached, so it never holds the lock
        across a ledger read; a reading a few milliseconds stale is the same
        reading, since the ratio is a property of the day's history.
        """

        if not self._ratio_read:
            self._ratio_read = True
            if (
                self.session_ceiling is not None
                and self.paradigm is not Paradigm.FREE_LOCAL
                and self._history is not None
            ):
                try:
                    self._session_calibration = calibration_of(
                        settled_ratios(
                            self._history(),
                            connector=self.connector,
                            field=self.ledger_field(),
                        )
                    )
                except Exception:
                    # Same reasoning as `_calibrated`: the reader is a backend's
                    # own code, and an unreadable history is a missing sentence of
                    # evidence, never a reason to refuse or to admit.
                    self._session_calibration = None
        calibration = self._session_calibration
        if calibration is None or not 0.0 < calibration.high < 1.0:
            return None
        return calibration.high

    def admission_ceiling(self) -> float | None:
        """The bound an estimate is admitted against: :meth:`effective_ceiling`
        with its session term calibrated.

        ``min(--budget, remaining / ratio)``, which is the same comparison as
        ``estimate x ratio <= remaining``. The per-command ``--budget`` keeps
        meeting the raw estimate, since that is the handshake the caller
        confirmed. Everything that is not admission keeps the raw remainder:
        :meth:`effective_ceiling` is what ``cost.ceiling`` reports and what
        :meth:`statement_cap` hands the warehouse, so the day stays bounded
        physically by what is really left whatever the estimate was scaled by.
        """

        ratio = self.session_ratio()
        if ratio is None:
            return self.effective_ceiling()
        remaining_session = (
            max(self.session_ceiling - self.session_spent, 0.0) / ratio
            if self.session_ceiling is not None and self.session_spent is not None
            else None
        )
        bounds = [b for b in (self.ceiling, remaining_session) if b is not None]
        return min(bounds) if bounds else None

    def preflight_command(self, estimate: float) -> Cost:
        """The confirm handshake, called once per command with the free
        whole-command dry-run total.

        The order differs from per-statement :func:`preflight` in one spot: an
        unconfirmed call raises ``ConfirmationRequiredError`` even without a
        ceiling, because the first call is exactly how the agent learns the
        estimate it needs to pick a budget (nothing has been spent yet). An
        over-ceiling estimate still refuses first (confirmation cannot
        override it), and a confirmed run without a ceiling still refuses:
        nothing executes unbudgeted.

        The whole check runs inside the admission section, against a reading
        taken there rather than at construction, and an admitted command books
        its estimate before the section ends. **A refusal books nothing**: every
        branch below leaves through the exception, so an unconfirmed handshake
        (much the most common outcome, since it is how every billed command
        starts) touches the ledger not at all.

        ``FREE_LOCAL`` skips the ceiling-required and confirmation checks
        (issue #197): no adapter attaches a gate for a connector that cannot
        bill, so a caller cannot actually construct one with this paradigm
        today, but the same rule binds here too rather than leaving a gate one
        misuse away from asking for confirmation of zero spend. Over-ceiling
        still blocks regardless of paradigm: an estimate that exceeds an
        explicitly configured ceiling is the caller's own contradiction to
        resolve, not a spend question.
        """

        self._command_estimate = estimate
        self.session_ratio()  # the history read, outside the lock
        try:
            with self._admission():
                ceiling = self.admission_ceiling()
                cost = self._cost(estimate)
                if ceiling is not None and estimate > ceiling:
                    raise OverCeilingError(
                        f"estimated cost {estimate} exceeds the ceiling {ceiling} "
                        f"({self.paradigm.value}); raise the budget or narrow the "
                        "work",
                        cost=cost,
                    )
                self._note_calibrated_admission(estimate)
                if self.paradigm is not Paradigm.FREE_LOCAL:
                    if not self.confirmed:
                        raise ConfirmationRequiredError(cost)
                    if ceiling is None:
                        raise CeilingRequiredError(
                            f"no ceiling set for a {self.paradigm.value} "
                            "connector; pass --budget or set one in "
                            ".dex/config.yml",
                            cost=cost,
                        )
                    self.require_session_ceiling_decision(estimate, cost=cost)
                self._reserve_to(estimate)
        except OverCeilingError as exc:
            # Enriched outside the admission section, not inside it. The clause
            # reads the ledger back, and the section holds the spend lock: doing
            # it in there would make every concurrent billed command wait on one
            # refusal's history read. Re-raised rather than mutated, the way
            # every other refusal in this engine that gains a clause is, so the
            # exception stays a plain immutable refusal carrying the same cost.
            raise self._calibrated(self._capped(exc)) from exc
        return cost

    def cap_binds(self) -> bool:
        """Whether the host's cap is what an over-ceiling refusal ran into: a
        cap is set, it is the ceiling in force (not a lower committed one), and
        the day's remainder rather than the per-command budget is the tighter
        bound. Read only on a refusal, so the readings it needs already exist."""

        cap = self.session_ceiling_cap
        if cap is None or self.session_ceiling is None:
            return False
        if self.session_ceiling < cap.value:
            return False
        if self.session_spent is None:
            return False
        remaining = max(self.session_ceiling - self.session_spent, 0.0)
        return self.ceiling is None or remaining < self.ceiling

    def _capped(self, exc: OverCeilingError) -> OverCeilingError:
        """``exc`` naming the host's cap as its source, when the cap is what
        bound; ``exc`` untouched otherwise, so a run with no cap refuses in
        exactly the words it always has."""

        if self.session_ceiling_cap is None or not self.cap_binds():
            return exc
        capped = OverCeilingError(
            f"{exc}. The daily ceiling in force is "
            f"{self.session_ceiling_cap.named()}; neither --budget nor "
            ".dex/config.yml can raise it, only the host can",
            cost=exc.cost,
        )
        capped.__cause__ = exc
        return capped

    def _calibrated(self, exc: OverCeilingError) -> OverCeilingError:
        """``exc`` with what the ledger knows about this connector's estimates.

        Returns ``exc`` untouched where there is nothing honest to add: a free
        connector, whose refusal is a configuration contradiction rather than a
        spend question and whose estimates nobody is sizing a budget from; a
        gate with no history reader, which is every gate built without a store
        and every store that does not implement the optional capability; and a
        refusal carrying no estimate to reason about.

        A history read that fails is swallowed, deliberately and broadly. The
        reader is a backend's own code and this is a refusal that has already
        been decided: turning a correct, actionable refusal into a different
        error because a ledger line would not parse would trade the thing the
        caller needs for a sentence they merely wanted.
        """

        if self.paradigm is Paradigm.FREE_LOCAL or self._history is None:
            return exc
        estimate = exc.cost.estimate if exc.cost is not None else None
        if estimate is None:
            return exc
        try:
            ratios = settled_ratios(
                self._history(), connector=self.connector, field=self.ledger_field()
            )
        except Exception:
            return exc
        clause = calibration_clause(
            calibration_of(ratios),
            connector=self.connector,
            estimate=estimate,
            unit=self.paradigm.value,
            observed=len(ratios),
        )
        calibrated = OverCeilingError(f"{exc}. {clause}", cost=exc.cost)
        calibrated.__cause__ = exc
        return calibrated

    def require_session_ceiling_decision(
        self, estimate: float, *, cost: Cost | None = None
    ) -> None:
        """Ask once, per project, whether the day's total spend is bounded.

        Deliberately last of the four checks in :meth:`preflight_command`. The
        cost ask comes first because it is how the caller learns the estimate
        this suggestion is derived from, and it can then carry the suggestion as
        advice, so a caller who reads its payload answers both asks in one
        re-run and never sees this exception at all. What reaches here is a
        command that was confirmed and budgeted while stepping over the one
        question nothing else in the guard forces: whether anything bounds the
        day.

        Before the reservation is booked and therefore before any spend, like
        every other refusal in that method: the ask leaves through the
        exception, so an unanswered one touches the ledger not at all.
        """

        if not self.session_ceiling_pending(estimate):
            return
        raise SessionCeilingDecisionRequiredError(
            cost if cost is not None else self._cost(estimate),
            suggested=suggested_session_ceiling(estimate),
        )

    def session_ceiling_pending(self, estimate: float) -> bool:
        """Whether this project still owes the one-time cumulative-ceiling answer.

        Read by the command layer as well as by the raise above: the cost ask
        fires first and carries the suggestion as advice, which is how a caller
        that reads one payload answers both asks in one re-run.
        """

        return session_ceiling_undecided(
            self.paradigm,
            self.session_ceiling,
            declined=self.session_ceiling_declined,
            config_path=self.config_path,
            estimate=estimate,
        )

    def preflight_phase(self, estimate: float) -> Cost:
        """Mid-command gate for a phase whose cost is only knowable after
        earlier spend (verify probes are priced only after inference finds
        candidates). Runs on an already-confirmed command, so it asks for
        confirmation only when the phase would not fit what remains of the
        ceiling. The raised cost's estimate is the whole-command total the
        re-run needs (charged so far plus the phase), so the agent can pick a
        budget directly from it. Raises :class:`ConfirmationRequiredError`
        rather than :class:`OverCeilingError` because a bigger budget on
        re-run can cover it; ``needs_confirmation`` is the recovery channel.

        An admitted phase extends the reservation rather than adding a second
        one, because the command holds one hold for its whole life and the
        phase raises what that hold is worth.

        ``FREE_LOCAL`` never asks here either (issue #197), even if a numeric
        ceiling happens to be configured for it: the phase spends nothing to
        fit against.

        A command that was never confirmed asks here even when the phase fits.
        That happens when nothing before the phase needed paying for (every
        profile `explore relationships --verify` reads was fresh in the
        cache), so no earlier handshake ran. Admitting the phase there only
        moved the ask to the first statement, whose bare refusal carried no
        hint and one statement's unfloored bytes (#892 dogfood).

        What the command has used so far is what its statements billed where that
        is more than they were charged. BigQuery bills 10 MB for a statement whose
        dry run reads less, and a phase added to the smaller figure booked less
        than its own statement can be capped at, and quoted a budget the re-run
        could not finish on (#2109 dogfood).
        """

        self.session_ratio()  # the history read, outside the lock
        with self._admission():
            ceiling = self.admission_ceiling()
            used = max(self._estimated, self._billed + self._external)
            needed = used + estimate
            cost = self._cost(needed)
            if self.paradigm is not Paradigm.FREE_LOCAL and (
                not self.confirmed or (ceiling is not None and needed > ceiling)
            ):
                raise ConfirmationRequiredError(cost)
            self._note_calibrated_admission(needed)
            self._reserve_to(needed)
        return cost

    def _note_calibrated_admission(self, estimate: float) -> None:
        """Remember that ``estimate`` fit only because it was calibrated.

        Called inside admission, after the decision, with the reading the
        decision was made on.
        """

        raw = self.effective_ceiling()
        if raw is not None and estimate > raw:
            self._admitted_on_calibration = True

    def charge(self, estimate: float) -> None:
        """Gate one statement on the confirmed run. Accumulates estimates so a
        sequence of statements is bounded as a whole, not just individually.

        A statement inside what the command already booked takes the cheap local
        path: the headroom is held, so no reading can change whether it fits.
        **An estimate that drifts past the booking is re-admitted** against a
        live reading instead, because past that point the command is asking for
        headroom it never reserved, and the frozen reading it was admitted on
        cannot see what a concurrent command has taken since. Only the drift pays
        for the lock, and drift is the exception rather than the rule.

        A cumulative ceiling with no reading behind it also goes through
        admission, which is the case a caller reaches by charging a statement
        without having gone through :meth:`preflight_command` first. The local
        path would compute a ceiling with the session bound simply missing, so a
        configured cumulative cap would silently not apply, and on an unreadable
        ledger the statement would spend where the whole command should refuse.
        The reading has to exist before a ceiling derived from it can be trusted.
        """

        try:
            self._charge(estimate)
        except OverCeilingError as exc:
            raise self._capped(exc) from exc

    def _charge(self, estimate: float) -> None:
        needed = self._estimated + estimate
        unmeasured_session = (
            self.session_ceiling is not None and self.session_spent is None
        )
        self.session_ratio()  # the history read, outside the lock
        if unmeasured_session or (self._reserved and needed > self._reserved):
            with self._admission():
                preflight(
                    needed,
                    self.admission_ceiling(),
                    paradigm=self.paradigm,
                    confirmed=self.confirmed,
                )
                self._note_calibrated_admission(needed)
                self._reserve_to(needed)
        else:
            preflight(
                needed,
                self.admission_ceiling(),
                paradigm=self.paradigm,
                confirmed=self.confirmed,
            )
            self._note_calibrated_admission(needed)
        self._estimated = needed

    def release_charge(self, estimate: float) -> None:
        """Give back part of what :meth:`charge` accumulated, for headroom a
        statement booked and did not need.

        An adapter whose cap is a client-side watchdog books more than a
        statement's estimate so the watchdog does not stop honest work at the
        estimate itself. That headroom belongs to the one statement: left in the
        running total, the next statement of the same confirmed command would
        find the ceiling already taken by time nothing spent. Only the running
        estimate moves. The reservation stays where it was until the command
        settles, and what was billed is never touched.
        """

        self._estimated = max(0.0, self._estimated - max(float(estimate), 0.0))

    def try_charge(self, estimate: float) -> bool:
        """Non-raising :meth:`charge` for optional spend (e.g. distinct-count
        escalation): False when the remaining budget cannot cover it."""

        try:
            self.charge(estimate)
        except CostGuardError:
            return False
        return True

    def statement_cap(
        self,
        *,
        unit: str,
        minimum: int = 1,
        reserve: float = 0.0,
        reserve_in_booking: bool = False,
    ) -> int | None:
        """The server-side cap to hand the warehouse for the next statement, in
        the paradigm's unit (bytes for ``maximum_bytes_billed``, seconds for a
        statement timeout), or ``None`` when no ceiling applies at all.

        **The refusal is part of this call, which is why it is the only way to
        price a statement.** A cap of 0 does not mean "spend nothing" to a
        server: Postgres ``statement_timeout``, ClickHouse ``max_execution_time``
        and Databricks ``STATEMENT_TIMEOUT`` all read it as *no limit*, so a
        budget with less than one unit left would remove the backstop at exactly
        the moment it is the only thing between a wrong estimate and an
        unbounded scan. Each adapter used to test the returned magnitude for
        itself and refuse, which worked and was a convention rather than a
        contract: one forgotten ``if`` in a new connector, failing in the most
        expensive direction while looking like an ordinary run (issue #316). So
        the shortfall raises :class:`OverCeilingError` from here, and what this
        returns is only ever a cap the server will honour.

        ``minimum`` is the smallest cap that connector's server can usefully be
        given: one unit for a statement timeout, and BigQuery's 10 MB per-query
        billing minimum for ``maximum_bytes_billed``, under which every query is
        refused by the server rather than bounded by it. ``unit`` names that unit
        in the refusal in the connector's own vocabulary (a "database-second", a
        "byte"), because it is what the caller has to raise ``--budget`` in.

        ``reserve`` is spend the command will owe after this statement that no
        statement will report, held out of the cap so the server stops the
        statement while the whole command still fits the confirmed budget:
        Snowflake bills a resumed warehouse's 60-second minimum and its idle
        tail until auto-suspend, and a statement allowed to run to the ceiling
        would leave the tail over it.

        ``reserve_in_booking`` says the caller booked that reserve on top of the
        statement's own allowance, so it comes off the booking as well. Without
        it a statement could run into the part of the reservation held for the
        overhead, and the command would settle past what it reserved of the
        day's headroom.
        """

        floor = max(minimum, 1)
        remaining = self._remaining_for_statement(
            reserve, reserve_in_booking=reserve_in_booking
        )
        if remaining is not None and remaining < floor:
            # The booking may tighten the cap but never refuse on its own (see
            # `_remaining_for_statement`). Where only the booking is short of the
            # connector's minimum and the confirmed ceiling still covers it, the
            # statement gets the minimum: refusing would tell the caller to raise
            # a budget that is not the binding term (#482).
            ceiling = self.effective_ceiling()
            if ceiling is not None and ceiling - self._billed >= floor:
                return floor
            raise OverCeilingError(
                _cap_shortfall(remaining, floor, unit, reserve),
                cost=self._cost(self._estimated),
            )
        return remaining

    def _remaining_for_statement(
        self, reserve: float = 0.0, *, reserve_in_booking: bool = False
    ) -> int | None:
        """What remains of the effective ceiling after everything already
        charged, as the integer every connector's cap setting takes: ``None``
        when nothing bounds the statement, 0 when the budget is exhausted, and
        otherwise at least 1.

        Private, and reached only through :meth:`statement_cap`. Those two
        answers are one careless comparison apart at a call site and mean
        opposite things to a server, so the boundary that faces an adapter
        refuses on the 0 rather than handing it over to be recognised.

        Bounded by the booking as well as by the ceiling, when there is one. The
        two differ exactly when another command is holding headroom, and handing
        the warehouse the wider of them is how the backstop that is supposed to
        bind when an estimate is wrong ends up permitting the pair to overspend
        together. :meth:`charge` widens the booking when the estimate genuinely
        drifts, so this tightens the cap without capping honest work.

        **Only the ceiling may produce the 0.** Which term produced a sub-unit
        value is load-bearing, and conflating the two was a real defect.
        ``effective_ceiling`` minus what has actually been *billed* running low
        means the budget is genuinely nearly gone, and refusing is right. The
        booking is a different thing: it is headroom this command reserved for
        work that has not happened, and a cheap statement legitimately books a
        fraction of a unit. Letting that truncate to 0 refused perfectly
        affordable work, and it fired on every small query the moment
        ``session_ceiling`` was set, since that is what creates a reservation at
        all. So the exhaustion test reads the ceiling, and the booking is only
        ever allowed to *tighten* the cap, never to turn it into a refusal.

        **The reserve comes off the ceiling term only.** The ceiling is the
        promise, so what the command will owe after its statements has to fit
        under it. The booking is the estimate, and the estimate already carries
        that same overhead as one of its lines; taking it off the booking a
        second time would leave a statement capped at its bare heuristic, which
        on a warehouse that has just resumed is a cap the resume alone can hit.
        """

        ceiling = self.effective_ceiling()
        spent = self._billed + self._external
        remaining = None if ceiling is None else ceiling - spent - reserve
        if remaining is not None and remaining < 1:
            return 0
        if self._reserved:
            booked = self._reserved - spent
            if reserve_in_booking:
                booked -= reserve
            remaining = booked if remaining is None else min(remaining, booked)
        if remaining is None:
            return None
        return max(math.ceil(remaining), 1)

    def ledger_field(self) -> str:
        """The ledger key actual spend is recorded under. Paradigm-specific so
        a bytes total and a seconds total can never silently sum together."""

        return ledger_field(self.paradigm)

    def warnings(self) -> list[str]:
        """What the guard has to say about its own reach, for the envelope.

        A guard that is narrower than it looks is worse than one that is absent,
        so anything the caller would wrongly assume is enforced belongs here.
        """

        return [
            *no_session_ceiling_warning(
                self.paradigm,
                self.session_ceiling,
                declined=self.session_ceiling_declined,
            ),
            *unserialized_ledger_warning(
                self.paradigm, self.session_ceiling, self.serialized
            ),
            *self._calibrated_admission_warning(),
        ]

    def _calibrated_admission_warning(self) -> list[str]:
        """Say so when a command fit the day's ceiling only once calibrated (#324).

        Its raw estimate was above what remains of ``budget.session_ceiling``, and
        it was admitted because this connector's worst observed ratio puts its
        likely bill under that remainder. The warehouse cap still binds at the
        real remainder, which is the part a reader must not lose.
        """

        calibration = self._session_calibration
        if not self._admitted_on_calibration or calibration is None:
            return []
        return [
            "admitted against the cumulative ceiling on a calibrated estimate: "
            "its raw estimate exceeds what remains of budget.session_ceiling "
            f"today, but the last {calibration.samples} settled {self.connector} "
            f"commands billed at most {calibration.high:.0%} of estimate, which "
            "puts it under the remainder. The warehouse is still capped at the "
            "real remainder, so the day cannot overspend"
        ]

    def record_billed(
        self, billed: float, *, job_id: str | None = None, statement: str = ""
    ) -> None:
        """Account one executed statement's actual spend and append it to the
        ledger. Statements are stored as a hash, never as text, so the ledger
        can hold no values.

        Deliberately outside the admission lock. This is a pure append with
        nothing read back, so it races nothing, and taking the lock here would
        hold it once per statement on a path that runs while the warehouse is
        working.

        **The whole-command estimate rides along on every settlement**, which is
        what makes the ledger hold both halves of an "estimated this, billed
        that" pair rather than only the half a budget is measured against.
        Recorded per statement rather than once per command because a command
        has no single moment that is guaranteed to run (it can die between
        statements), and the reservation that used to be the only record of an
        estimate is written only where a cumulative ceiling is set, so a project
        without one recorded no estimate at all. Every statement of one command
        carries the same figure and the same ``reservation_id``, which is what
        :func:`settled_ratios` groups on so six statements read as one command.

        The running total moves only after the row is written. If the append
        raises, the amount is not counted as billed here and the failure is
        remembered so :meth:`settle` keeps the reservation standing instead of
        releasing a hold whose settlement never reached the ledger.
        """

        try:
            self._append(
                "settlement",
                billed,
                estimate=self._command_estimate,
                job_id=job_id,
                statement_sha256=hashlib.sha256(statement.encode("utf-8")).hexdigest()[
                    :16
                ]
                if statement
                else None,
            )
        except Exception:
            self._settlement_failed = True
            raise
        self._billed += billed

    def record_claim(self, claim: dict) -> None:
        """Ledger what this command claimed of a warehouse's resume cycle, as a
        zero-amount settlement row in its own reservation group (see
        :func:`ledger_row`). Zero, because what the claim cost is already
        booked by the overhead row beside it; the row exists to be read back."""

        self._append(
            "settlement", 0.0, estimate=self._command_estimate, warehouse_claim=claim
        )

    def warehouse_claims(self) -> list[dict]:
        """Every warehouse claim in this connector's recent ledger, oldest
        first, for the uptime model to find the cycle it joins. Empty when the
        store keeps no readable history, which leaves the model charging a
        full tail: the safe direction."""

        if self._history is None:
            return []
        try:
            entries = self._history()
        except Exception:
            return []
        return [
            entry["warehouse_claim"]
            for entry in entries
            if isinstance(entry, dict)
            and entry.get("connector") == self.connector
            and isinstance(entry.get("warehouse_claim"), dict)
        ]

    def settle(self) -> None:
        """Release the unspent hold and re-read the day, once per command.

        Called from the command layer's settlement funnel, from the engine when
        it rebuilds a gate, and from engine shutdown, so an interrupted command
        releases as reliably as a completed one. Idempotent, because those three
        overlap by design rather than by accident.

        **A process killed outright leaves its reservation standing**, and it
        holds the estimate against the day's headroom until the UTC rollover.
        That is the safe direction for a spend guard and it is why there is no
        expiry: expiring a hold would mean teaching every backend's
        ``spend_since`` to tell the entry kinds apart and reason about time,
        which is a protocol change for a case the three funnels already cover.

        **What the warehouse bills for the command as a whole is booked here
        first**, through ``settle_overhead``, as one more settlement row inside
        this command's reservation group. Here because this is the one moment
        every funnel shares, a failed or interrupted command included, and
        because the overhead is only knowable once the last statement is done.
        It runs outside the admission section, since it may ask the warehouse a
        question, and the release runs even when it fails.

        **A settlement row whose append failed keeps the hold.** Releasing it
        would remove the reservation from the ledger while the command's failed
        settlement was never written, so the day's total could read as though
        the stopped job (or any unrecorded statement) cost nothing. Leaving the
        reservation standing is the same safe direction as a killed process:
        the estimate stays held until the UTC rollover.
        """

        if self._settled:
            return
        self._settled = True
        try:
            if self.settle_overhead is not None:
                overhead, self.settlement_notes = self.settle_overhead()
                if overhead > 0:
                    self.record_billed(overhead)
        finally:
            # Entering the section re-reads the day, which is what makes
            # `spend_summary` report the true total rather than this command's
            # view of it. Releasing after that needs no second read: the release
            # lowers the live total and this gate's own written total by the
            # same amount, so the difference between them, which is what
            # `session_spent` holds, does not move.
            with self._admission(strict=False):
                if self._reserved and not self._settlement_failed:
                    self._append("release", -self._reserved)
                    self._reserved = 0.0

    def cost(self) -> Cost:
        """The preflight cost to stamp into the envelope: the whole-command
        estimate when the handshake produced one, else what statements have
        charged so far."""

        estimate = (
            self._command_estimate
            if self._command_estimate is not None
            else self._estimated
        )
        return self._cost(estimate)

    def spend_summary(self) -> dict:
        """Actual spend for the envelope's ``data`` (the ``cost`` field stays a
        preflight estimate by contract). Key names deliberately avoid every
        envelope-sanitizer pattern and carry the paradigm's unit.

        ``session_spent_today`` is the day's total across every command, not
        this one's contribution to it, which is why it is read after
        :meth:`settle`: the sum of what other commands have settled plus what
        this one just did. Two commands running at once used to report their own
        spend under a name that promised the day's, so a caller reading either
        one saw a fraction of the truth.

        It reports ``None`` when the ledger could not be read at settlement.
        What this command billed is still exact, because that number comes from
        the warehouse rather than from the ledger; it is only the day's total that
        is unavailable, and saying so beats reporting this command's spend as if
        it were the day's.
        """

        return {
            spend_field(self.paradigm): self._billed,
            "session_spent_today": (
                self.session_spent + self._billed
                if self.session_spent is not None
                else None
            ),
            # A gate settles from figures the warehouse handed back statement by
            # statement, plus any overhead the adapter booked at settlement from
            # the warehouse's billing rules (named in `settlement_notes`), so what
            # it reports is always a ledgered figure and always settled. The flag is
            # reported anyway, and always, because a key present on some spend
            # blocks and absent on others reads as a default rather than as a key
            # to look for elsewhere. `transform build` is where it varies: dbt
            # runs the statements there, and some adapters report no figure.
            "settled": True,
            "unknown_settlement": False,
            "reserved": self._reserved or None,
        }
