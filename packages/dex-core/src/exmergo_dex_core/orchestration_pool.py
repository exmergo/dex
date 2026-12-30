"""The concurrency pool a project's dbt runs join, and the hold dbt runs under
(#1753). No Dagster import: the Dex component and the module an eject writes
(#1751) both run dbt through :func:`pool_held`, so the two share one rule and,
in one process, one set of holds.

**The pool** is derived by :func:`pool_policy`. Dagster keeps a pool's limit on
the instance, not in the code location, so where a limit is required
(:attr:`PoolPolicy.limit`) the instance is checked before any dbt starts: one
holding no limit for the pool, or a larger one, refuses the run.

**The hold** is one step's, from before its first dbt command to after its
last. What makes it depends on the instance:

- *Op granularity* (Dagster's default): Dagster claimed a slot for the step
  before it started. The hold is that claim, and is checked.
- *Run granularity*: Dagster admits whole runs, and claims nothing for a step,
  so two steps of one admitted run may start together. The step claims a slot
  itself, from the same table, and frees it (:func:`_claim`).
- *An instance that keeps no pool limits* (an ephemeral one, which lives in one
  process): the runs that could overlap are this process's, and the process
  keeps the holds (:class:`_ProcessPool`).

**A hold never outlives its step.** dbt runs inside a generator Dagster
iterates, and a step that fails on what the generator yielded leaves it
suspended, its ``finally`` unrun, for as long as anything references it. So a
hold is not released by the generator alone: one waiting for a slot reads
whether each holder's step is over, and takes the slot of one that is.

**Nor does a dbt run beside the next step's.** dbt runs on after Dagster fails
the step that started it, whose slot Dagster may free at once. So each dbt is
told to the hold (:func:`dbt_started`), and a step with a slot still waits for
the dbt of steps that are over: in one process by its handle, on an instance
that lasts by a record in the instance's folder, which reaches this host's
processes and no other's (:mod:`.orchestration_pool_processes`).
"""

from __future__ import annotations

import logging
import subprocess
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .orchestration_pool_processes import RecordedDbt, drain
from .orchestration_templates import DexPoolError

if TYPE_CHECKING:
    from .config import DexConfig

__all__ = [
    "POOL_PREFIX",
    "PoolPolicy",
    "dbt_started",
    "pool_held",
    "pool_policy",
]

_LOG = logging.getLogger(__name__)

#: The pool a project's dbt runs join where neither the component's ``op.pool``
#: nor ``orchestration.pool.name`` names one.
POOL_PREFIX = "dex/"

#: How often a wait reads again whether a holder's step is over, and whether
#: the build's own timeout passed. A hold released in this process ends the
#: wait at once.
_POLL_SECONDS = 0.5


@dataclass(frozen=True)
class PoolPolicy:
    """The concurrency pool the dbt assets join, and the most of its steps that
    may run dbt at once (``None``: the instance decides, Dex checks nothing).

    ``name_from`` says where the name came from (``op``, ``config`` or
    ``connector``) and ``limit_from`` the limit (``connector``, ``config`` or
    ``None``)."""

    name: str
    limit: int | None
    name_from: str
    limit_from: str | None

    def as_graph(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "limit": self.limit,
            "name_from": self.name_from,
            "limit_from": self.limit_from,
        }


def pool_policy(op_pool: str | None, config: DexConfig) -> PoolPolicy:
    """The pool derived from the connector: ``op.pool`` where the component
    sets one, else ``orchestration.pool.name``, else ``dex/<connector>``; held
    to the connector's writer limit (one on DuckDB), else to
    ``orchestration.pool.limit``, else to nothing."""

    from .connect import writer_limit

    configured = config.orchestration.pool
    if op_pool:
        name, name_from = op_pool, "op"
    elif configured.name:
        name, name_from = configured.name, "config"
    else:
        name, name_from = f"{POOL_PREFIX}{config.connector}", "connector"
    writers, capped = writer_limit(config.connector), configured.limit
    if writers is not None and (capped is None or capped >= writers):
        return PoolPolicy(name, writers, name_from, "connector")
    return PoolPolicy(name, capped, name_from, None if capped is None else "config")


# --- one step's hold ---------------------------------------------------------------


@dataclass(frozen=True)
class _Step:
    """One attempt of one step of a run, on the instance that records it."""

    run_id: str
    key: str
    attempt: int
    instance: Any = field(compare=False, repr=False)

    @classmethod
    def of(cls, context: Any) -> _Step:
        return cls(
            run_id=context.run_id,
            key=context.get_step_execution_context().step.key,
            attempt=context.retry_number,
            instance=context.instance,
        )


#: What a hold does with each dbt its step starts.
_Tell = Callable[[subprocess.Popen], None]

#: The steps whose dbt runs under a hold in this process, so a hold taken
#: around a step's preflight covers the build inside it, and where each hold is
#: told of the dbt started under it.
_HELD: dict[_Step, _Tell] = {}
_HELD_GUARD = threading.Lock()

#: The latest attempt of each step (its run and key) that claimed a slot in
#: this process. A retry keeps the slot its failed attempt left, so that
#: attempt, its generator closed at last, does not free it.
_CLAIMING: dict[tuple[str, str], int] = {}


@contextmanager
def pool_held(
    context: Any,
    pool: PoolPolicy | None,
    *,
    expired: threading.Event | None = None,
) -> Iterator[None]:
    """Run the step's dbt under ``pool``'s limit, or refuse the run
    (:class:`~.orchestration_templates.DexPoolError`) before dbt starts.

    Entered again inside itself by the same step, it is the hold already
    taken. ``expired`` is set once the build's own timeout has passed: a wait
    for the pool ends then, refusing the step, and a slot that frees after it
    is not taken.

    The pool complements the store's spend lock and never replaces it: a CLI
    run, or a run outside the pool, still takes the store's lock.
    """

    if pool is None or pool.limit is None:
        yield
        return
    step = _Step.of(context)
    with _HELD_GUARD:
        nested = step in _HELD
    if nested:
        yield
        return
    with _limit_held(context, pool, pool.limit, step, expired) as tell:
        with _HELD_GUARD:
            _HELD[step] = tell
        try:
            yield
        finally:
            with _HELD_GUARD:
                _HELD.pop(step, None)


@contextmanager
def _limit_held(
    context: Any,
    pool: PoolPolicy,
    limit: int,
    step: _Step,
    expired: threading.Event | None,
) -> Iterator[_Tell]:
    storage = step.instance.event_log_storage
    if not storage.supports_global_concurrency_limits:
        with _process_pool(pool.name, limit).held(context, step, expired) as tell:
            yield tell
        return
    info = storage.get_concurrency_info(pool.name)
    if info.limit is None or info.limit > limit:
        current = "no limit" if info.limit is None else f"a limit of {info.limit}"
        raise DexPoolError(
            "pool_limit_not_held",
            detail=f"it holds {current}"
            + (
                "; a DuckDB file takes one writer"
                if pool.limit_from == "connector"
                else ""
            ),
            pool=pool.name,
            limit=limit,
            basis="connector" if pool.limit_from == "connector" else "config",
        )
    granularity = getattr(
        step.instance.get_concurrency_config().pool_config, "pool_granularity", None
    )
    if getattr(granularity, "value", granularity) == "run":
        with _slot_claimed(context, pool, info, step, expired):
            yield _left_dbt_exited(context, pool, limit, step, expired)
        return
    if not any(
        (slot.run_id, slot.step_key) == (step.run_id, step.key)
        for slot in info.claimed_slots
    ):
        raise DexPoolError("pool_slot_not_held", pool=pool.name)
    yield _left_dbt_exited(context, pool, limit, step, expired)


def _left_dbt_exited(
    context: Any,
    pool: PoolPolicy,
    limit: int,
    step: _Step,
    expired: threading.Event | None,
) -> _Tell:
    """Wait, the step's slot in hand, until every dbt of the pool that runs on
    this host is of a step with a slot, and fewer than ``limit`` run. Counting
    alone would let two steps with a slot each start beside one a failed step
    left, neither's own dbt recorded yet. Then what records this step's own."""

    def others() -> set[tuple[str, str]]:
        # The step's own dbt from before is one an earlier attempt left.
        info = step.instance.event_log_storage.get_concurrency_info(pool.name)
        slots = {(slot.run_id, slot.step_key) for slot in info.claimed_slots}
        return slots - {(step.run_id, step.key)}

    recorded = RecordedDbt(step.instance.storage_directory(), pool.name)
    waited = False
    while (running := recorded.running()) and (
        len(running) >= limit or recorded.left(running, others())
    ):
        _stop_if_expired(pool.name, expired)
        recorded.ask(running, step.run_id, step.key)
        if not waited:
            waited = True
            _log_wait(context, pool.name)
        (expired or threading.Event()).wait(_POLL_SECONDS)
    _stop_if_expired(pool.name, expired)

    def tell(process: subprocess.Popen) -> None:
        recorded.add(
            step.run_id,
            step.key,
            process,
            lambda: _step_over(step.instance, step.run_id, step.key),
        )

    return tell


def _stop_if_expired(pool: str, expired: threading.Event | None) -> None:
    if expired is not None and expired.is_set():
        raise DexPoolError("pool_wait_timed_out", pool=pool)


def _step_over(step_instance: Any, run_id: str, key: str) -> bool:
    """Whether the instance records the step, or its run, as over. An ephemeral
    instance that no longer answers was disposed of, and its runs with it."""

    lasting = step_instance.event_log_storage.supports_global_concurrency_limits
    try:
        run = step_instance.get_run_by_id(run_id)
        if run is None:
            return bool(lasting)
        if run.is_finished:
            return True
        stats = step_instance.get_run_step_stats(run_id, [key])
    except Exception as error:
        if lasting:
            _LOG.warning(
                "whether a pool's holder is over could not be read (%s)",
                type(error).__name__,
            )
        return not lasting
    return any(
        getattr(stat.status, "value", None) in ("SUCCESS", "FAILURE", "SKIPPED")
        for stat in stats
    )


# --- run granularity: a slot the step claims itself ----------------------------------


@contextmanager
def _slot_claimed(
    context: Any,
    pool: PoolPolicy,
    info: Any,
    step: _Step,
    expired: threading.Event | None,
) -> Iterator[None]:
    """One of the pool's slots on the instance, claimed for the step in the
    table Dagster claims one from under op granularity: it holds apart the
    steps of one run, in whatever process each runs, and those of a run no
    queue admitted."""

    storage = step.instance.event_log_storage
    if info.using_default_limit and info.slot_count < info.limit:
        _make_default_slots(storage, pool.name)
    mine = (step.run_id, step.key)
    with _HELD_GUARD:
        _CLAIMING[mine] = step.attempt
    waited = False
    try:
        while True:
            _stop_if_expired(pool.name, expired)
            if _claim(storage, pool.name, info.limit, step):
                break
            if not waited:
                waited = True
                _log_wait(context, pool.name)
            if _free_finished(storage, pool.name, step):
                continue
            # A wait of its own where the build has no timeout to end it.
            (expired or threading.Event()).wait(_POLL_SECONDS)
        # The claim may have been granted as the timeout passed.
        _stop_if_expired(pool.name, expired)
        yield
    finally:
        with _HELD_GUARD:
            latest = _CLAIMING.get(mine) == step.attempt
            if latest:
                del _CLAIMING[mine]
        if latest:
            _free(storage, pool.name, *mine)


def _make_default_slots(storage: Any, pool: str) -> None:
    """The slots of a pool held by `pools: default_limit` alone, which exist
    only once a first claim makes them, as Dagster's own does."""

    try:
        storage.initialize_concurrency_limit_to_default(pool)
    except Exception:
        # Postgres refuses it once another step made them, and the later of
        # two that make them at once waits for the first: they are there.
        if not storage.get_concurrency_info(pool).slot_count:
            raise


def _claim(storage: Any, pool: str, limit: int, step: _Step) -> bool:
    """Take a free slot, if there is one, or keep the one an attempt of the
    same step before this one left.

    Not through Dagster's ``claim_concurrency_slot``: it reads a free slot and
    then writes the step into it whatever became of the slot in between, with
    no lock on SQLite and one that ends with the read on Postgres, so two steps
    claiming at the same moment were both told they had the one slot. Here the
    write itself asks that the slot is still free, and the database lets one of
    them have it. Slots past ``limit`` are left alone.

    The step tries only as many free slots, in one order, as the holders leave
    of the limit. After the limit is lowered a holder may have a deleted slot
    with more slots free than that, and two steps claiming at once would each
    take one: so they try the same one.
    """

    if not hasattr(storage, "index_connection"):
        # No database of its own: a service answers the claim.
        claim = storage.claim_concurrency_slot(pool, step.run_id, step.key)
        return bool(claim.is_claimed)

    import sqlalchemy

    with storage.index_connection() as connection:
        slots = connection.execute(
            sqlalchemy.text(
                "SELECT id, run_id, step_key, deleted FROM concurrency_slots "
                "WHERE concurrency_key = :pool ORDER BY id"
            ),
            {"pool": pool},
        ).fetchall()
    # A slot deleted while a step held it is that step's until it ends.
    holders = [(run, key) for _, run, key, _ in slots if key is not None]
    if (step.run_id, step.key) in holders:
        return True
    live = [(id_, key) for id_, _, key, deleted in slots if not deleted][:limit]
    # The slots are fewer than ``limit`` where it was lowered since it was read.
    room = max(0, len(live) - len(holders))
    for id_ in [id_ for id_, key in live if key is None][:room]:
        with storage.index_connection() as connection:
            taken = connection.execute(
                sqlalchemy.text(
                    "UPDATE concurrency_slots SET run_id = :run, step_key = :step "
                    "WHERE id = :id AND step_key IS NULL AND deleted = false"
                ),
                {"run": step.run_id, "step": step.key, "id": id_},
            ).rowcount
        if taken:
            return True
    return False


def _free(storage: Any, pool: str, run_id: str, step_key: str) -> None:
    """Let go of the step's slot, if it still has it: in one write, since
    Dagster's own reads the slot and then frees it whoever took it since."""

    if not hasattr(storage, "index_connection"):
        storage.free_concurrency_slot_for_step(run_id, step_key)
        return

    import sqlalchemy

    held = {"pool": pool, "run": run_id, "step": step_key}
    mine = "WHERE concurrency_key = :pool AND run_id = :run AND step_key = :step"
    with storage.index_connection() as connection:
        for statement in (
            f"DELETE FROM concurrency_slots {mine} AND deleted = true",  # noqa: S608
            f"UPDATE concurrency_slots SET run_id = NULL, step_key = NULL {mine}",  # noqa: S608
        ):
            connection.execute(sqlalchemy.text(statement), held)


def _free_finished(storage: Any, pool: str, step: _Step) -> bool:
    """Free each slot, and each place in a service's queue, that a step that is
    over still has (its process was killed, or its generator never closed).
    Whether there was one."""

    info = storage.get_concurrency_info(pool)
    entries = [*info.claimed_slots]
    if not hasattr(storage, "index_connection"):
        entries += info.pending_steps
    others = {(entry.run_id, entry.step_key) for entry in entries} - {
        (step.run_id, step.key)
    }
    freed = False
    for run_id, key in sorted(others):
        if _step_over(step.instance, run_id, key):
            _free(storage, pool, run_id, key)
            freed = True
    return freed


def _log_wait(context: Any, pool: str) -> None:
    context.log.info(f"waiting for the pool '{pool}' before dbt starts")


# --- one process: the holds of an instance that keeps no limits ----------------------


@dataclass(eq=False)
class _Hold:
    step: _Step
    released: bool = False
    #: The dbt processes started under it.
    processes: list[subprocess.Popen] = field(default_factory=list)
    _drained: bool = False

    def over(self, waiting: _Step) -> bool:
        """Whether the slot is free: the step let it go or is over (a later
        attempt of the same step says so too), and none of its dbt runs on."""

        mine = (self.step.run_id, self.step.key)
        if not (
            self.released
            or mine == (waiting.run_id, waiting.key)
            or _step_over(self.step.instance, *mine)
        ):
            return False
        running = [p for p in self.processes if p.poll() is None]
        if running and not self._drained:
            # Nothing reads its output any more, and dbt stops on a full pipe.
            self._drained = True
            for process in running:
                threading.Thread(target=drain, args=(process,), daemon=True).start()
        return not running


class _ProcessPool:
    """The holds of one pool among this process's own runs."""

    def __init__(self, name: str, limit: int) -> None:
        self.name = name
        self.limit = limit
        self._holds: list[_Hold] = []
        self._changed = threading.Condition()

    @contextmanager
    def held(
        self, context: Any, step: _Step, expired: threading.Event | None
    ) -> Iterator[_Tell]:
        hold = _Hold(step)
        waited = False
        while not self._take(hold, expired):
            if not waited:
                waited = True
                _log_wait(context, self.name)
        try:
            yield hold.processes.append
        finally:
            with self._changed:
                hold.released = True
                self._changed.notify_all()

    def _take(self, hold: _Hold, expired: threading.Event | None) -> bool:
        # Read outside the lock: whether a holder is over is a read of its
        # instance.
        with self._changed:
            holds = list(self._holds)
        over = [h for h in holds if h.over(hold.step)]
        with self._changed:
            self._holds = [h for h in self._holds if h not in over]
            _stop_if_expired(self.name, expired)
            if len(self._holds) < self.limit:
                self._holds.append(hold)
                return True
            self._changed.wait(_POLL_SECONDS)
            return False


_PROCESS_POOLS: dict[str, _ProcessPool] = {}
_PROCESS_POOLS_GUARD = threading.Lock()


def _process_pool(name: str, limit: int) -> _ProcessPool:
    """The process's holds for the pool ``name``, shared by every component
    naming it. Two components naming one pool with different limits are refused
    rather than given a pool each, which would let both run."""

    with _PROCESS_POOLS_GUARD:
        held = _PROCESS_POOLS.setdefault(name, _ProcessPool(name, limit))
    if held.limit != limit:
        raise DexPoolError(
            "pool_limits_differ", pool=name, held=held.limit, limit=limit
        )
    return held


def dbt_started(context: Any, process: Any) -> None:
    """Tell the step's hold of a dbt it started, so no other step's dbt starts
    while that one runs, whatever became of the step. Every dbt a step starts
    is told: its build, and a partitioned run's relation check. Nothing where
    the step runs under no hold."""

    if process is None or not _HELD:
        return
    with _HELD_GUARD:
        tell = _HELD.get(_Step.of(context))
    if tell is not None:
        tell(process)
