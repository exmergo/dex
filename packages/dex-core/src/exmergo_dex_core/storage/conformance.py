"""The executable contract a storage backend has to satisfy, shipped for reuse.

The rules a backend owes its callers are stated on the protocol members in
:mod:`.base`. This module is the same rules as assertions, packaged so a backend
living outside this distribution can run them in its own test suite:

    from exmergo_dex_core.storage.conformance import StoreContract

    class TestMyStore(StoreContract):
        def make_store(self, key):
            return MyStore(tenant=key)

That is the whole integration. pytest collects the inherited ``test_*`` methods
and runs the entire contract against your backend.

**Pick the class that matches the tier you implement**, mirroring the three
protocols exactly: :class:`ExploreStoreContract` for a backend that only carries
the cache and the ledgers, :class:`MaintainStoreContract` when it also carries the
snapshot and the drift report, :class:`StoreContract` when it carries the
transform plans too. Subclassing a wider contract than your backend implements is
how you find out you have not finished, so the narrow classes are a feature rather
than a convenience.

``make_store(key)`` must return a store that shares nothing with a store built
from a different key. That is what the isolation assertions check, and it is the
property a host federating state per end user is actually relying on: two tenants
in one process must not be able to see each other's cache, ledgers, or plans.
Whether ``key`` is a directory, a tenant id, or a table prefix is the backend's
business.

**The suite never hands the same key to two assertions**, so a backend whose
instances share state per key, which is every durable one, starts each assertion on
a clean slate and needs no reset hook. See :meth:`ExploreStoreContract.make_store`
for the whole of what that guarantees and what it does not.

**If your backend is meant to be named in configuration rather than handed to the
engine as an instance**, mix :class:`StoreFactoryContract` in as well. It routes
``make_store`` through your own factory, so every assertion above then runs
against a store built the way dex would build it, and "the suite is green" keeps
meaning the backend is both correct and constructable rather than only the first.

**Every backend declares how far its spend lock reaches**, as a ``lock_scope``
class attribute holding a :class:`~.base.LockScope` (``none`` when it has no lock),
and every tier's contract fails a backend that declares nothing or claims a reach
with no lock behind it. A backend that passed before the declaration existed
fails until it adds one line; set ``expected_lock_scope`` on your subclass to hold
it to the value you mean as well.

**If your backend serves concurrent requests**, mix :class:`SpendLockContract` in
too. Skipping it costs correctness rather than convenience: without a lock two
overlapping billed commands are admitted against the same headroom and the
cumulative session ceiling does not bind. dex reports that on every billed result
rather than assuming it, so a backend without one is honest rather than silently
broken, but a hosted backend wants the lock.

**If your backend can read its own spend ledger back**, mix
:class:`SpendHistoryContract` in as well. This one is genuinely optional:
skipping it costs a sentence on an over-ceiling refusal (how far this
connector's past estimates ran from what they actually billed) and nothing else,
so a backend that omits it is complete rather than narrow.

**If your backend can keep the latest mutation score per model**, mix
:class:`MutationRecordsContract` in. Also optional: without it ``transform test
--mutate`` records nothing and ``maintain coverage`` reports every model's
strength as ``missing``, saying why.

This module imports pytest, so it is deliberately not imported by
``exmergo_dex_core.storage``: a bare ``import exmergo_dex_core`` must not require
a test framework. Install the ``[storage-conformance]`` extra to get what running
the suite needs: pytest, and the dialect engine the plan-tier assertions reach
through :func:`a_plan`. The explore tier needs only pytest, and a packaging test
keeps it that way.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import count
from typing import Any, ClassVar
from uuid import uuid4

import pytest

from ..cache import CacheProvenance, Dataset, DexCache
from ..maintain.drift import AxisResult, DriftFinding, DriftReport
from ..maintain.snapshot import Snapshot, WarehouseBaseline
from .base import Document, ExploreStore, LockScope, SpendLock, StoreContext

__all__ = [
    "ExploreStoreContract",
    "MaintainStoreContract",
    "SpendLockContract",
    "StoreContract",
    "StoreFactoryContract",
]

#: Unique per process, so two runs of the suite against one durable backend do not
#: land in the same namespace. A counter alone would be enough for a backend that
#: only outlives an assertion; a backend that outlives the *process*, which is the
#: interesting case, would inherit the previous run's writes from a key it could
#: predict. Also keeps parallel workers apart, since each is its own process.
_RUN_ID = uuid4().hex[:8]
_KEY_SEQUENCE = count()


def a_cache(identifier: str = "db.main.orders") -> DexCache:
    """A minimal valid cache. Exposed so a backend's own tests can reuse it."""

    return DexCache(
        datasets=[Dataset(identifier=identifier, row_count=3)],
        provenance=CacheProvenance(connector="duckdb"),
    )


def a_snapshot(created_at: str = "2026-07-03T10:00:00+00:00") -> Snapshot:
    return Snapshot(
        created_at=created_at,
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
        warehouse_from="metadata",
    )


def a_drift_report() -> DriftReport:
    return DriftReport(
        connector="duckdb",
        snapshot_created_at="2026-07-03T10:00:00+00:00",
        axes={
            "schema": AxisResult(
                run_at="2026-07-03T11:00:00+00:00",
                findings=[
                    DriftFinding(
                        axis="schema",
                        code="column_added",
                        identifier="db.main.orders",
                        column="discount",
                        detail="a new column appeared in the source",
                    )
                ],
            )
        },
    )


def a_plan(plan_id: str, created_at: str, *, kind: Any | None = None) -> Any:
    """A minimal valid transform plan.

    Imports lazily: the plan model reaches the SQL guard, and so the dialect
    engine, which a host implementing only the explore tier has no reason to have
    installed. Keeping this out of module scope is what lets
    :class:`ExploreStoreContract` run on a bare install.
    """

    from ..transform.plans import EditKind, PlanEdit, TransformPlan

    return TransformPlan(
        plan_id=plan_id,
        created_at=created_at,
        intent="add a model",
        project_dir="analytics",
        edits=[
            PlanEdit(
                path="models/staging/stg_orders.sql",
                kind=kind if kind is not None else EditKind.MODEL_SQL,
                new_content="select 1 as id\n",
            )
        ],
    )


class _KeyedContract:
    """Gives every assertion its own keyspace, for both contract families.

    A durable backend is one where two instances built from the same key see the
    same state. That is not an implementation detail to be worked around, it is the
    defining property of every hosted backend and the reason the seam exists. So the
    suite cannot reuse a key: driving 34 assertions through one literal made each
    inherit the previous one's writes, and the resulting failures ("a cache that was
    just saved must load back") read as bugs in the backend rather than as pollution
    from the harness.

    Namespacing here rather than asking implementers for a reset hook keeps the
    integration at one method, and costs a backend that *does* reset per call
    nothing at all: it simply receives different strings.
    """

    #: Replaced per assertion by the autouse fixture below. The class-level default
    #: keeps a contract instantiated by hand, outside pytest, usable; the meta-tests
    #: in this repository's suite drive the assertions that way to check their
    #: failure messages.
    _namespace: str = _RUN_ID

    @pytest.fixture(autouse=True)
    def _namespaced_keys(self) -> None:
        self._namespace = f"{_RUN_ID}-{next(_KEY_SEQUENCE):02d}"

    def key_for(self, label: str) -> str:
        """The key this assertion uses for ``label``, unique to it and to this run.

        ``label`` survives into the key so a backend that files state under it (a
        directory, a table prefix) stays readable while you are debugging a failure.
        """

        return f"{label}-{self._namespace}"

    def store_for(self, label: str) -> Any:
        return self.make_store(self.key_for(label))

    # Declared so `store_for` has something to call and a type checker can see it.
    # Both families override it: the tier contracts document it as the one hook an
    # implementer provides, `StoreFactoryContract` routes it through the factory.
    def make_store(self, key: str) -> Any:  # pragma: no cover - always overridden
        raise NotImplementedError(
            "a conformance subclass must implement make_store(key) -> Store"
        )


class ExploreStoreContract(_KeyedContract):
    """What every backend owes, whatever tier it implements.

    The exploration cache, the two ledgers, and the locators: the state an
    exploring, profiling, querying host needs.
    """

    # --- the one hook an implementer provides ---------------------------------

    def make_store(self, key: str) -> Any:
        """Return a store bound to ``key``, sharing nothing with another key.

        Called with an arbitrary short string. A filesystem backend can treat it
        as a directory name, a database backend as a tenant identifier. It is
        called more than once per test class, so it must be cheap and must not
        assume it is building the only store in the process.

        **The suite never reuses a key**, within a run or across runs. Every
        assertion gets its own, so you do not need a reset hook, a truncate step, or
        a fixture of your own to keep one assertion's writes out of the next.

        What that leaves you free to do is the point: two calls with the *same* key
        may return two views of one shared state. That is what a durable backend is,
        and what a hosted deployment depends on. The suite requires the opposite only
        for two *different* keys, which is what the isolation assertions check; it
        assumes nothing at all about the same key twice.

        Nothing is cleaned up when the run ends. A durable backend therefore
        accumulates one namespace per run, which is yours to prune; the suite cannot
        do it without a teardown hook that would be a second thing to implement, and
        get wrong, for a guarantee it does not need.
        """

        raise NotImplementedError(
            "a conformance subclass must implement make_store(key) -> Store"
        )

    #: The reach your backend means to declare, when you want the suite to hold
    #: it to that value as well as to a consistent one. ``None`` checks only
    #: consistency: a :class:`~.base.LockScope`, and ``none`` exactly when there
    #: is no ``spend_lock``.
    expected_lock_scope: ClassVar[LockScope | None] = None

    @pytest.fixture
    def store(self, _namespaced_keys: None) -> Any:
        # Depends on the keyspace rather than trusting autouse ordering: this is the
        # fixture whose key must be namespaced, so the dependency is stated.
        return self.store_for("primary")

    # --- lock scope -----------------------------------------------------------

    def test_the_store_declares_its_lock_scope(self, store):
        """How far the spend lock reaches is the store's claim, and it is owed.

        The cumulative ceiling binds within that reach and no further, so a store
        that says nothing leaves every caller assuming more than it has, and one
        that claims a reach with no lock behind it is the guard that looks
        enforced and is not.
        """

        declared = getattr(store, "lock_scope", None)
        assert declared is not None, (
            f"{type(store).__name__} declares no lock_scope. Add a class attribute "
            "holding an exmergo_dex_core.storage.LockScope: how far your spend "
            "lock reaches (none, process, host or shared), since the cumulative "
            "ceiling binds within that reach and no further"
        )
        try:
            scope = LockScope(declared)
        except ValueError:
            pytest.fail(
                f"{type(store).__name__}.lock_scope is {declared!r}, which is not a "
                f"LockScope; use one of {', '.join(s.value for s in LockScope)}"
            )
        has_lock = callable(getattr(store, "spend_lock", None))
        if has_lock:
            assert scope is not LockScope.NONE, (
                f"{type(store).__name__} has a spend_lock and declares lock_scope "
                "none; declare how far the lock reaches (process, host or shared)"
            )
        else:
            assert scope is LockScope.NONE, (
                f"{type(store).__name__} declares lock_scope {scope.value} and has "
                "no spend_lock, so nothing backs the claim. Declare none, or "
                "implement SpendLock"
            )
        if self.expected_lock_scope is not None:
            assert scope is LockScope(self.expected_lock_scope), (
                f"{type(store).__name__} declares lock_scope {scope.value}, and "
                f"this suite expects {LockScope(self.expected_lock_scope).value}"
            )

    # --- documents ------------------------------------------------------------

    def test_absent_documents_read_as_none(self, store):
        # Absence is not an error: every caller treats None as "nothing learned
        # yet" and says so with an actionable message of its own.
        assert store.load_cache() is None, (
            "an absent cache must read as None, not raise and not return an empty "
            f"cache; got {store.load_cache()!r}"
        )

    def test_cache_round_trips(self, store):
        store.save_cache(a_cache())
        loaded = store.load_cache()
        assert loaded is not None, "a cache that was just saved must load back"
        assert [d.identifier for d in loaded.datasets] == ["db.main.orders"], (
            "the cache did not round-trip: datasets came back as "
            f"{[d.identifier for d in loaded.datasets]}"
        )
        assert loaded.provenance.connector == "duckdb", (
            "provenance must round-trip with the document; got "
            f"{loaded.provenance.connector!r}"
        )

    def test_saving_a_cache_replaces_the_previous_one(self, store):
        store.save_cache(a_cache("db.main.orders"))
        store.save_cache(a_cache("db.main.customers"))
        loaded = store.load_cache()
        assert loaded is not None, "a cache that was just saved must load back"
        assert [d.identifier for d in loaded.datasets] == ["db.main.customers"], (
            "save_cache replaces the stored cache, it does not merge into it; got "
            f"{[d.identifier for d in loaded.datasets]}"
        )

    def test_save_cache_stamps_updated_at_when_given_a_clock(self, store):
        now = datetime(2026, 7, 3, 12, 0, tzinfo=UTC)
        cache = a_cache()
        store.save_cache(cache, now=now)
        # Stamped on the caller's object as well as the stored copy: the command
        # layer reports the same timestamp it just persisted.
        assert cache.provenance.updated_at == now.isoformat(), (
            "save_cache(now=...) must stamp provenance.updated_at on the CALLER'S "
            "object as well as the stored copy: the command layer reports the "
            "timestamp it just persisted, so stamping only what you write makes "
            f"the reported and stored times disagree; caller's object says "
            f"{cache.provenance.updated_at!r}"
        )
        loaded = store.load_cache()
        assert loaded is not None, "a cache that was just saved must load back"
        assert loaded.provenance.updated_at == now.isoformat(), (
            "the stamp must also reach the stored copy; stored says "
            f"{loaded.provenance.updated_at!r}"
        )

    def test_save_cache_without_a_clock_leaves_updated_at_alone(self, store):
        cache = a_cache()
        cache.provenance.updated_at = "2026-07-01T00:00:00+00:00"
        store.save_cache(cache)
        loaded = store.load_cache()
        assert loaded is not None, "a cache that was just saved must load back"
        assert loaded.provenance.updated_at == "2026-07-01T00:00:00+00:00", (
            "save_cache without a clock must leave provenance.updated_at alone, "
            f"never stamp 'now' of its own; got {loaded.provenance.updated_at!r}"
        )

    def test_a_stored_document_is_not_aliased_to_the_callers_object(self, store):
        # A filesystem backend serializes, so a caller cannot reach back into what
        # it already saved. Every backend must behave that way or a mutation after
        # the save would silently rewrite history on some backends and not others.
        cache = a_cache()
        store.save_cache(cache)
        cache.datasets[0].identifier = "mutated.after.save"
        cache.datasets.append(Dataset(identifier="db.main.appended"))
        loaded = store.load_cache()
        assert loaded is not None, "a cache that was just saved must load back"
        assert [d.identifier for d in loaded.datasets] == ["db.main.orders"], (
            "a stored document must not alias the caller's object: mutating what "
            "you saved reached into the store, so a mutation after a save "
            "silently rewrites history. Serialize on write, or deep-copy. Got "
            f"{[d.identifier for d in loaded.datasets]}"
        )

    def test_a_loaded_document_is_not_aliased_to_the_stored_one(self, store):
        # The other direction: mutating what a load returned must not reach back
        # into the store, or one caller's scratch edit becomes everyone's state.
        store.save_cache(a_cache())
        first = store.load_cache()
        assert first is not None, "a cache that was just saved must load back"
        first.datasets[0].identifier = "mutated.after.load"
        second = store.load_cache()
        assert second is not None, "the cache must still load after a caller edit"
        assert [d.identifier for d in second.datasets] == ["db.main.orders"], (
            "a loaded document must not alias the stored one: editing what a load "
            "returned reached back into the store, so one caller's scratch edit "
            f"becomes everyone's state. Got {[d.identifier for d in second.datasets]}"
        )

    # --- ledgers --------------------------------------------------------------

    def test_spend_since_sums_only_from_the_cutoff(self, store):
        store.append_spend_log(
            {"at": "2026-07-02T23:59:00+00:00", "billed_bytes": 1_000}
        )
        store.append_spend_log({"at": "2026-07-03T00:01:00+00:00", "billed_bytes": 200})
        store.append_spend_log({"at": "2026-07-03T12:00:00+00:00", "billed_bytes": 300})
        assert store.spend_since("2026-07-03T00:00:00+00:00") == 500, (
            "spend_since must sum only entries at or after the cutoff; expected "
            f"500, got {store.spend_since('2026-07-03T00:00:00+00:00')}"
        )

    def test_spend_since_is_zero_on_an_empty_ledger(self, store):
        assert store.spend_since("2026-07-03T00:00:00+00:00") == 0.0, (
            "an empty ledger must sum to 0.0, never raise: the cost gate reads "
            "this before the first billed command of every session"
        )

    def test_spend_since_keeps_units_and_connectors_apart(self, store):
        # The safety-critical case: one ledger, several paradigms. A bytes budget
        # must never absorb another connector's seconds entry.
        store.append_spend_log(
            {
                "at": "2026-07-03T10:00:00+00:00",
                "connector": "bigquery",
                "billed_bytes": 90,
            }
        )
        store.append_spend_log(
            {
                "at": "2026-07-03T10:05:00+00:00",
                "connector": "snowflake",
                "billed_seconds": 42,
            }
        )
        cutoff = "2026-07-03T00:00:00+00:00"
        assert store.spend_since(cutoff, connector="bigquery") == 90, (
            "spend_since must filter by connector; expected 90, got "
            f"{store.spend_since(cutoff, connector='bigquery')}"
        )
        assert (
            store.spend_since(cutoff, field="billed_seconds", connector="snowflake")
            == 42
        ), "spend_since must sum the requested field, not always billed_bytes"
        # Asking for the wrong unit or the wrong connector yields nothing, never a
        # cross-paradigm number.
        assert store.spend_since(cutoff, connector="snowflake") == 0.0, (
            "a bytes budget must never absorb another connector's seconds entry: "
            "asking for the wrong unit yields nothing, never a cross-paradigm "
            f"number. Got {store.spend_since(cutoff, connector='snowflake')}"
        )
        assert (
            store.spend_since(cutoff, field="billed_seconds", connector="bigquery")
            == 0.0
        ), "asking for the wrong connector's unit must yield nothing"

    def test_a_ledger_entry_is_not_aliased_to_the_callers_dict(self, store):
        entry = {"at": "2026-07-03T10:00:00+00:00", "billed_bytes": 100}
        store.append_spend_log(entry)
        entry["billed_bytes"] = 999_999
        assert store.spend_since("2026-07-03T00:00:00+00:00") == 100, (
            "a stored ledger entry must not alias the caller's dict: mutating the "
            "dict after appending it changed recorded spend, which silently "
            f"rewrites the audit trail. Got "
            f"{store.spend_since('2026-07-03T00:00:00+00:00')}"
        )

    def test_a_malformed_ledger_entry_does_not_poison_the_budget(self, store):
        # Losing one spend record is bad; refusing every subsequent billed command
        # because of one bad record is worse. The opposite policy from the cache,
        # deliberately.
        store.append_spend_log({"at": "2026-07-03T10:00:00+00:00", "billed_bytes": 100})
        store.append_spend_log({"at": None, "billed_bytes": "not a number"})
        store.append_spend_log({"at": "2026-07-03T11:00:00+00:00", "billed_bytes": 50})
        assert store.spend_since("2026-07-03T00:00:00+00:00") == 150, (
            "a malformed ledger entry must be skipped, not raised on: losing one "
            "spend record is bad, refusing every subsequent billed command "
            "because of one bad record is worse. This is the opposite policy from "
            f"load_cache, deliberately. Got "
            f"{store.spend_since('2026-07-03T00:00:00+00:00')}"
        )

    def test_query_log_accepts_every_decision(self, store):
        # Refusals are logged too; the ledger is the audit trail, not a success log.
        for decision in ("allowed", "refused", "needs_confirmation", "failed"):
            store.append_query_log(
                {
                    "at": "2026-07-03T10:00:00+00:00",
                    "sql": "select 1",
                    "decision": decision,
                }
            )

    # --- locators -------------------------------------------------------------

    def test_the_cache_has_a_locator_before_it_is_written(self, store):
        # The over-ceiling error and the drift envelope both report a location
        # without having written one, so a locator must not depend on the
        # document existing.
        assert isinstance(store.locator(Document.CACHE), str), (
            "a locator is an opaque display string, never a Path, so a backend "
            f"with no filesystem is representable; got "
            f"{type(store.locator(Document.CACHE)).__name__}"
        )
        assert store.locator(Document.CACHE), (
            "a locator must be non-empty before the document exists: the "
            "over-ceiling error and the drift envelope both report a location "
            "without having written one"
        )

    def test_the_ledgers_have_locators_before_they_are_written(self, store):
        for document in (Document.QUERY_LOG, Document.SPEND_LOG):
            assert store.locator(document), (
                f"{document.value} has no locator before it is written; a locator "
                "must not depend on the document existing"
            )

    def test_saving_the_cache_returns_the_locator_the_store_reports(self, store):
        assert store.save_cache(a_cache()) == store.locator(Document.CACHE), (
            "save_cache must return the same locator the store reports for "
            "Document.CACHE, or an agent surfaces one location and reads another"
        )

    # --- isolation ------------------------------------------------------------

    def test_two_keys_do_not_share_a_cache(self, store):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.save_cache(a_cache("db.one.orders"))
        # The firewall resolves every table reference against the cache, so a
        # cache leaking across keys is a leak of what the other tenant may query,
        # not merely of what it has profiled.
        assert two.load_cache() is None, (
            "two keys share a cache. The query firewall resolves every table "
            "reference against the cache, so this leaks what the other tenant may "
            "query, not merely what it has profiled. Check that make_store(key) "
            "actually keys storage"
        )
        two.save_cache(a_cache("db.two.orders"))
        first = one.load_cache()
        assert first is not None, "the first key's cache disappeared"
        assert [d.identifier for d in first.datasets] == ["db.one.orders"], (
            "writing under one key overwrote another key's cache; got "
            f"{[d.identifier for d in first.datasets]}"
        )

    def test_two_keys_do_not_share_a_spend_ledger(self, store):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.append_spend_log({"at": "2026-07-03T10:00:00+00:00", "billed_bytes": 500})
        # A shared ledger would charge one tenant's spend against another's
        # session ceiling, which reads as a budget bug and is a tenancy bug.
        assert two.spend_since("2026-07-03T00:00:00+00:00") == 0.0, (
            "two keys share a spend ledger, so one tenant's spend counts against "
            "another's session ceiling. That reads as a budget bug and is a "
            f"tenancy bug. Got {two.spend_since('2026-07-03T00:00:00+00:00')}"
        )
        assert one.spend_since("2026-07-03T00:00:00+00:00") == 500, (
            "the first key's ledger did not retain its own entry"
        )

    # The query ledger is append-only with no reader on the protocol, so its
    # isolation cannot be asserted from out here. A backend must still key it the
    # same way it keys everything else: it holds SQL text, which names the tables
    # and columns one tenant asked about.


class MaintainStoreContract(ExploreStoreContract):
    """Adds the drift-detection state: the baseline and the last report."""

    def test_absent_maintain_documents_read_as_none(self, store):
        assert store.load_snapshot() is None, (
            "an absent snapshot must read as None; maintain reports 'no baseline "
            "yet, run maintain snapshot' off this and cannot if it raises"
        )
        assert store.load_drift() is None, "an absent drift report must read as None"

    def test_snapshot_round_trips(self, store):
        store.save_snapshot(a_snapshot())
        loaded = store.load_snapshot()
        assert loaded is not None, "a snapshot that was just saved must load back"
        assert loaded.created_at == "2026-07-03T10:00:00+00:00", (
            "the snapshot did not round-trip: created_at is the baseline every "
            f"drift axis compares against; got {loaded.created_at!r}"
        )
        assert loaded.warehouse_from == "metadata", (
            f"snapshot fields must round-trip intact; got {loaded.warehouse_from!r}"
        )

    def test_drift_round_trips_with_its_findings(self, store):
        store.save_drift(a_drift_report())
        loaded = store.load_drift()
        assert loaded is not None, "a drift report that was just saved must load back"
        assert loaded.snapshot_created_at == "2026-07-03T10:00:00+00:00", (
            f"the drift report did not round-trip; got {loaded.snapshot_created_at!r}"
        )
        assert [f.column for f in loaded.axes["schema"].findings] == ["discount"], (
            "nested findings must survive the round-trip: a backend storing only "
            "the top level loses the drift detail the report exists for. Got "
            f"{[f.column for f in loaded.axes['schema'].findings]}"
        )

    def test_maintain_documents_have_locators_before_they_are_written(self, store):
        for document in (Document.SNAPSHOT, Document.DRIFT):
            assert store.locator(document), (
                f"{document.value} has no locator before it is written; the drift "
                "envelope reports a location without having written one"
            )

    def test_saving_maintain_documents_returns_the_reported_locators(self, store):
        assert store.save_snapshot(a_snapshot()) == store.locator(Document.SNAPSHOT), (
            "save_snapshot must return the locator the store reports for "
            "Document.SNAPSHOT"
        )
        assert store.save_drift(a_drift_report()) == store.locator(Document.DRIFT), (
            "save_drift must return the locator the store reports for Document.DRIFT"
        )

    def test_two_keys_do_not_share_a_snapshot(self, store):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.save_snapshot(a_snapshot())
        assert two.load_snapshot() is None, (
            "two keys share a snapshot, so one tenant's drift baseline is another's. "
            "Check that make_store(key) actually keys storage"
        )

    def test_an_interrupted_save_leaves_the_previous_snapshot_readable(
        self, store, monkeypatch
    ):
        initial = a_snapshot()
        store.save_snapshot(initial)
        assert store.load_snapshot() is not None

        if hasattr(store, "_write_document"):
            from pathlib import Path

            def failing_replace(self_path, target):
                raise OSError("simulated interruption during atomic replace")

            monkeypatch.setattr(Path, "replace", failing_replace)
            with pytest.raises(OSError, match="simulated interruption"):
                store.save_snapshot(
                    initial.model_copy(update={"warehouse_from": "interrupted"})
                )

        loaded = store.load_snapshot()
        assert loaded is not None, (
            "an interrupted save must leave the previous snapshot readable"
        )
        assert loaded.created_at == initial.created_at
        assert loaded.warehouse_from == initial.warehouse_from


class StoreContract(MaintainStoreContract):
    """The full contract: everything above, plus the transform plan store."""

    def test_plan_round_trips(self, store):
        store.save_plan(a_plan("pabc", "2026-07-03T10:00:00+00:00"))
        loaded = store.load_plan("pabc")
        assert loaded.intent == "add a model", (
            f"the plan did not round-trip; intent came back {loaded.intent!r}"
        )
        assert loaded.edits[0].path == "models/staging/stg_orders.sql", (
            "a plan's edits are the reviewable diff it exists to carry and must "
            f"round-trip intact; got {loaded.edits[0].path!r}"
        )

    def test_loading_an_unknown_plan_raises(self, store):
        from ..transform.plans import PlanNotFoundError

        with pytest.raises(PlanNotFoundError):
            # Not a generic KeyError or None: the protocol names this type, and a
            # caller distinguishes "no such plan" from "the store is broken" by it.
            store.load_plan("pnope")

    def test_list_plans_is_newest_first(self, store):
        store.save_plan(a_plan("pold", "2026-07-01T10:00:00+00:00"))
        store.save_plan(a_plan("pnew", "2026-07-03T10:00:00+00:00"))
        assert [p.plan_id for p in store.list_plans()] == ["pnew", "pold"], (
            "list_plans must return newest first; got "
            f"{[p.plan_id for p in store.list_plans()]}"
        )

    def test_list_plans_is_empty_before_anything_is_planned(self, store):
        assert store.list_plans() == [], (
            "list_plans must return an empty list before anything is stored, "
            f"never None and never raise; got {store.list_plans()!r}"
        )

    def test_latest_plan_skips_applied_ones(self, store):
        applied = a_plan("papplied", "2026-07-03T12:00:00+00:00")
        applied.applied_at = "2026-07-03T12:30:00+00:00"
        store.save_plan(applied)
        store.save_plan(a_plan("ppending", "2026-07-03T10:00:00+00:00"))
        latest = store.latest_plan()
        assert latest is not None and latest.plan_id == "ppending", (
            "latest_plan must skip plans with an applied_at: returning an applied "
            "plan makes `transform apply` re-apply work already on disk. Got "
            f"{latest.plan_id if latest else None!r}"
        )

    def test_latest_plan_filters_by_kind(self, store):
        from ..transform.plans import EditKind

        store.save_plan(a_plan("pmodel", "2026-07-03T10:00:00+00:00"))
        store.save_plan(
            a_plan("psemantic", "2026-07-03T11:00:00+00:00", kind=EditKind.SEMANTIC_YML)
        )
        semantic = store.latest_plan(EditKind.SEMANTIC_YML)
        assert semantic is not None and semantic.plan_id == "psemantic", (
            "latest_plan(kind) must return only plans whose every edit is of that "
            f"kind; got {semantic.plan_id if semantic else None!r}"
        )
        model = store.latest_plan(EditKind.MODEL_SQL)
        assert model is not None and model.plan_id == "pmodel", (
            f"kind filtering returned the wrong plan; got "
            f"{model.plan_id if model else None!r}"
        )

    def test_latest_plan_is_none_when_everything_is_applied(self, store):
        applied = a_plan("papplied", "2026-07-03T12:00:00+00:00")
        applied.applied_at = "2026-07-03T12:30:00+00:00"
        store.save_plan(applied)
        assert store.latest_plan() is None, (
            "latest_plan must be None when every stored plan is applied, not fall "
            "back to the most recent one"
        )

    def test_resaving_a_plan_updates_it_in_place(self, store):
        # This is how apply marks a plan applied: same id, new applied_at.
        plan = a_plan("pabc", "2026-07-03T10:00:00+00:00")
        store.save_plan(plan)
        plan.applied_at = "2026-07-03T10:30:00+00:00"
        store.save_plan(plan)
        assert len(store.list_plans()) == 1, (
            "re-saving a plan under the same id must update it in place, not "
            f"append a second copy; got {len(store.list_plans())} plans"
        )
        assert store.load_plan("pabc").applied_at == "2026-07-03T10:30:00+00:00", (
            "the update did not persist: this is how apply marks a plan applied, "
            "so losing it re-applies work already written to the dbt project"
        )

    def test_a_recorded_comparison_round_trips(self, store):
        # How `transform compare` records its verdict (#1049): same id, the
        # plan's bookkeeping updated, the edits untouched.
        plan = a_plan("pabc", "2026-07-03T10:00:00+00:00")
        plan.refactor_models = {"stg_orders": "unattributed"}
        store.save_plan(plan)
        plan.comparisons = {
            "stg_orders": {
                "status": "equivalent",
                "reason_code": "equivalent_on_compared_inputs",
                "compared_at": "2026-07-03T10:15:00+00:00",
                "input_scope": ["dev.main.orders"],
            }
        }
        store.save_plan(plan)
        loaded = store.load_plan("pabc")
        assert loaded.refactor_models == {"stg_orders": "unattributed"}, (
            "a plan's rewritten models must round-trip: apply and a --for-plan "
            f"build read them; got {loaded.refactor_models!r}"
        )
        assert loaded.comparisons["stg_orders"]["status"] == "equivalent", (
            "a recorded comparison must round-trip, or apply reports a compared "
            f"rewrite as not compared; got {loaded.comparisons!r}"
        )

    def test_plan_locators_are_per_plan(self, store):
        first = store.save_plan(a_plan("pone", "2026-07-03T10:00:00+00:00"))
        second = store.save_plan(a_plan("ptwo", "2026-07-03T11:00:00+00:00"))
        assert first == store.plan_locator("pone"), (
            "save_plan must return the same locator plan_locator reports for that id"
        )
        assert second == store.plan_locator("ptwo"), (
            "save_plan must return the same locator plan_locator reports for that id"
        )
        assert first != second, (
            "plan locators must be per plan, not one location for the whole store"
        )

    def test_two_keys_do_not_share_plans(self, store):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.save_plan(a_plan("pabc", "2026-07-03T10:00:00+00:00"))
        assert two.list_plans() == [], (
            "two keys share the plan store, so one tenant can read and apply "
            f"another's proposed dbt changes. Got {two.list_plans()!r}"
        )


class SpendLockContract(_KeyedContract):
    """The optional capability that makes the cumulative spend ceiling bind.

    Mix it in alongside the contract for your tier::

        class TestMyStore(SpendLockContract, ExploreStoreContract):
            def make_store(self, key):
                return MyStore(tenant=key)

    The cost gate reads the day's spend, decides whether the command fits under
    ``budget.session_ceiling``, and books the headroom, all inside one
    ``spend_lock``. Without it two commands read the same total and both decide
    yes, which is legal for each and wrong for the pair.

    Three properties, and the third is the one most likely to be missed. **It
    must exclude**, so a second holder waits. **It must be re-entrant for one
    holder**, because the gate settles from more than one funnel and a settle
    inside a held section is expected rather than a deadlock to design around.
    And **it must be scoped to the ledger this store reads, not to the backend**,
    so two tenants never wait on each other; a single global mutex passes the
    first two assertions and quietly serializes an entire deployment.

    Only threads are exercised here, because that is the population a suite can
    portably create. A backend spanning processes or hosts has to reach for
    whatever its own substrate offers (an advisory file lock, a transaction, a
    conditional write) and this contract cannot see the difference. That gap is
    real, and it is why the two shipped backends carry cross-process assertions
    of their own in dex's suite rather than relying on this class. What this
    contract does hold is the declaration: a store with a lock says how far it
    reaches (``lock_scope``), and :class:`ExploreStoreContract` holds that claim
    to having a lock behind it.
    """

    #: How long an assertion waits for something it expects to *happen* before
    #: calling the backend broken. Generous on purpose: a slow CI box must not
    #: read as a failure.
    lock_timeout: float = 10.0

    #: How long an assertion waits to be satisfied that something did *not*
    #: happen. Short, and it can be: a lock that fails to exclude admits its
    #: second holder in microseconds, so the only reason to wait at all is
    #: thread scheduling. The assertions that use it first wait out
    #: :attr:`lock_timeout` for the contending thread to reach the lock, so a
    #: slow machine delays the probe rather than passing it vacuously.
    overlap_probe: float = 0.5

    @contextmanager
    def _held(self, store) -> Any:
        """Hold ``store``'s spend lock on another thread for the block's duration.

        A separate thread because the point is always what a *different* holder
        sees, and a re-entrant lock would let the same thread straight back in.
        Yields a handle whose ``release()`` drops the lock early, for the
        assertions that then check the waiter got through.

        **The holder outlasts anything that waits on it**, which is what keeps
        these assertions from being decided by which of two equal timeouts fires
        first. Holding for exactly ``lock_timeout`` while an assertion waits
        ``lock_timeout`` for a contender makes the outcome a coin flip on a busy
        machine, and a contract that reports a backend as broken once in a
        hundred runs is one nobody trusts.
        """

        entered = threading.Event()
        release = threading.Event()

        def hold():
            with store.spend_lock(timeout=self.lock_timeout):
                entered.set()
                release.wait(self.lock_timeout * 4)

        holder = threading.Thread(target=hold, daemon=True)
        holder.start()
        try:
            assert entered.wait(self.lock_timeout), (
                "a thread could not take spend_lock on an idle store within "
                f"{self.lock_timeout}s, so the lock never becomes available"
            )
            yield type("_Holder", (), {"release": staticmethod(release.set)})
        finally:
            release.set()
            holder.join(self.lock_timeout)

    def _contend(self, store, attempting, crossed) -> None:
        """Start a thread that reaches for ``store``'s lock and reports both
        that it tried and, when it succeeds, that it got in."""

        def contend():
            attempting.set()
            with store.spend_lock(timeout=self.lock_timeout):
                crossed.set()

        threading.Thread(target=contend, daemon=True).start()

    def test_the_store_declares_the_capability(self, store):
        assert isinstance(store, SpendLock), (
            f"{type(store).__name__} does not satisfy SpendLock, so mixing this "
            "contract in asserts nothing. Add "
            "spend_lock(self, *, timeout=...) returning a context manager"
        )

    def test_the_lock_excludes_a_second_holder(self, store):
        attempting, crossed = threading.Event(), threading.Event()
        with self._held(store) as holder:
            self._contend(store, attempting, crossed)
            # Wait for the contender to actually reach the lock before judging
            # whether it got through, so a slow machine delays this rather than
            # passing it without a contender having tried.
            assert attempting.wait(self.lock_timeout), "the contender never started"
            assert not crossed.wait(self.overlap_probe), (
                "a second holder entered spend_lock while the first still held it, "
                "so the lock does not exclude. The cost gate reads the day's spend "
                "and books headroom inside this section, and two commands running "
                "it at once are admitted against the same headroom"
            )
            holder.release()
            assert crossed.wait(self.lock_timeout), (
                "the second holder never acquired spend_lock after the first "
                "released it, so the lock excludes permanently rather than "
                "serializing. Check that the section releases on the way out"
            )

    def test_the_lock_is_reentrant_for_one_holder(self, store):
        done = threading.Event()

        def nest():
            with (
                store.spend_lock(timeout=self.lock_timeout),
                store.spend_lock(timeout=self.lock_timeout),
            ):
                pass
            done.set()

        thread = threading.Thread(target=nest, daemon=True)
        thread.start()
        assert done.wait(self.lock_timeout), (
            "taking spend_lock twice on one thread deadlocked. dex settles a gate "
            "from more than one funnel and a settle inside a held section is "
            "expected, so the lock has to be re-entrant for the holder"
        )

    def test_two_keys_do_not_wait_on_each_other(self):
        """A lock scoped to the backend rather than to the ledger.

        It excludes and it is re-entrant, so the two assertions above pass, and
        it serializes every tenant in the deployment against every other. That is
        a performance failure severe enough to be a correctness one under load,
        and it is invisible in any single-tenant test.
        """

        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        attempting, crossed = threading.Event(), threading.Event()
        with self._held(one):
            self._contend(two, attempting, crossed)
            # A lock scoped to one ledger lets this straight through while
            # another ledger's is held; one scoped to the backend cannot let it
            # through at all, so the generous wait costs nothing when it passes.
            assert crossed.wait(self.lock_timeout), (
                "one key's spend lock blocked another key's, so the lock is scoped "
                "to the backend rather than to the ledger it protects. Every tenant "
                "then waits on every other tenant's billed commands"
            )


class SpendHistoryContract(_KeyedContract):
    """The optional capability that lets a refusal calibrate its own estimate.

    Mix it in alongside the contract for your tier::

        class TestMyStore(SpendHistoryContract, ExploreStoreContract):
            def make_store(self, key):
                return MyStore(tenant=key)

    ``spend_since`` answers "how much today" as one float, which is all the
    cumulative ceiling needs. ``spend_entries`` answers a second question off the
    same ledger: what past commands on one connector were estimated at, and what
    they settled at. An over-ceiling refusal quotes an estimate that on a
    partitioned or clustered warehouse is an upper bound, so without this the
    operator raising a budget is guessing; with it the refusal can say the last
    eight commands billed a median 69% of estimate.

    Three properties. It must return the raw entries **uninterpreted**, in
    **append order, oldest first**, and it must **filter by connector** and cap
    to the **most recent** ``limit`` after filtering, not before, so a ledger
    shared by two connectors still yields a full window for each.
    """

    def test_spend_entries_returns_entries_oldest_first(self):
        store = self.store_for("history")
        for index in range(3):
            store.append_spend_log(
                {
                    "at": f"2026-07-0{index + 1}T10:00:00+00:00",
                    "connector": "bigquery",
                    "entry": "settlement",
                    "billed_bytes": 100 * (index + 1),
                }
            )
        got = store.spend_entries()
        assert [entry.get("billed_bytes") for entry in got] == [100, 200, 300], (
            "spend_entries must return whole ledger entries in append order, "
            f"oldest first. Got {got!r}"
        )

    def test_spend_entries_preserves_every_key_it_was_given(self):
        store = self.store_for("history")
        entry = {
            "at": "2026-07-03T10:00:00+00:00",
            "connector": "bigquery",
            "command": "transform build",
            "entry": "settlement",
            "reservation_id": "abc123",
            "billed_bytes": 4_750_000_000,
            "estimate": 6_905_293_058.0,
        }
        store.append_spend_log(dict(entry))
        got = store.spend_entries()
        assert got and got[0] == entry, (
            "spend_entries must hand back the entry as appended, uninterpreted: "
            "the guard pairs `estimate` with the settled figure and groups by "
            "`reservation_id`, and a backend that drops or rewrites keys it does "
            f"not recognize breaks that. Got {got!r}"
        )

    def test_spend_entries_filters_by_connector(self):
        store = self.store_for("history")
        store.append_spend_log(
            {
                "at": "2026-07-03T10:00:00+00:00",
                "connector": "duckdb",
                "billed_bytes": 1,
            }
        )
        store.append_spend_log(
            {
                "at": "2026-07-03T11:00:00+00:00",
                "connector": "bigquery",
                "billed_bytes": 2,
            }
        )
        got = store.spend_entries(connector="bigquery")
        assert [entry.get("connector") for entry in got] == ["bigquery"], (
            "spend_entries(connector=...) must return only that connector's "
            "entries. A ratio pooled across connectors would let a free DuckDB "
            f"history calibrate a billed BigQuery refusal. Got {got!r}"
        )

    def test_spend_entries_limit_takes_the_most_recent_after_filtering(self):
        store = self.store_for("history")
        for index in range(4):
            store.append_spend_log(
                {
                    "at": f"2026-07-0{index + 1}T10:00:00+00:00",
                    "connector": "duckdb",
                    "billed_bytes": -1,
                }
            )
            store.append_spend_log(
                {
                    "at": f"2026-07-0{index + 1}T11:00:00+00:00",
                    "connector": "bigquery",
                    "billed_bytes": index,
                }
            )
        got = store.spend_entries(connector="bigquery", limit=2)
        assert [entry.get("billed_bytes") for entry in got] == [2, 3], (
            "spend_entries must apply `limit` to the *most recent* entries "
            "matching the connector, still oldest-first, and cap after "
            "filtering rather than before: capping first returns fewer than "
            "`limit` of the asked-for connector whenever another connector "
            f"shares the ledger. Got {got!r}"
        )

    def test_spend_entries_is_empty_on_an_empty_ledger(self):
        store = self.store_for("history")
        assert store.spend_entries() == [], (
            "spend_entries must return an empty list when nothing has been "
            f"appended, not None and not an error. Got {store.spend_entries()!r}"
        )

    def test_two_keys_do_not_share_spend_entries(self):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.append_spend_log(
            {
                "at": "2026-07-03T10:00:00+00:00",
                "connector": "bigquery",
                "billed_bytes": 500,
            }
        )
        assert two.spend_entries() == [], (
            "two keys share the spend ledger, so one tenant's settled history "
            f"would calibrate another tenant's refusal. Got {two.spend_entries()!r}"
        )


class MutationRecordsContract(_KeyedContract):
    """The optional capability that keeps one mutation score per model (#1281).

    Mix it in alongside the contract for your tier::

        class TestMyStore(MutationRecordsContract, ExploreStoreContract):
            def make_store(self, key):
                return MyStore(tenant=key)

    ``transform test --mutate`` saves one record per model after a run that
    executed mutants, and ``maintain coverage`` reads them all back to say
    which scores still describe the project. Three properties: a record comes
    back **as saved**, every key included; a second save for the same
    ``model_id`` **replaces** the first and leaves other models alone; and two
    keys do not share records.
    """

    @staticmethod
    def _record(model_id: str, score: float) -> dict:
        return {
            "model_id": model_id,
            "model": model_id.rsplit(".", 1)[-1],
            "score": score,
            "counts": {"killed": 3, "survived": 1, "not_run": 0},
            "sql_digest": "a" * 16,
            "tests_digest": "b" * 16,
            "recorded_at": "2026-11-15T10:00:00+00:00",
            "nested": {"incremental": {"score": None}},
        }

    def test_mutation_record_round_trips_every_key(self):
        store = self.store_for("mutations")
        record = self._record("model.shop.fct_orders", 0.75)
        locator = store.save_mutation_record(dict(record))
        assert isinstance(locator, str) and locator, (
            "save_mutation_record must return where the record was written, as "
            f"a non-empty string. Got {locator!r}"
        )
        got = store.load_mutation_records()
        assert got == {"model.shop.fct_orders": record}, (
            "load_mutation_records must hand each record back as saved, keyed "
            f"by its model_id. Got {got!r}"
        )

    def test_mutation_record_replaces_the_same_model_only(self):
        store = self.store_for("mutations")
        store.save_mutation_record(self._record("model.shop.fct_orders", 0.5))
        store.save_mutation_record(self._record("model.shop.dim_customers", 1.0))
        store.save_mutation_record(self._record("model.shop.fct_orders", 0.9))
        got = store.load_mutation_records()
        assert sorted(got) == ["model.shop.dim_customers", "model.shop.fct_orders"]
        assert got["model.shop.fct_orders"]["score"] == 0.9, (
            "a second save for one model must replace its record: coverage "
            f"reads the current one. Got {got!r}"
        )
        assert got["model.shop.dim_customers"]["score"] == 1.0, (
            "saving one model's record must leave every other model's alone. "
            f"Got {got!r}"
        )

    def test_mutation_record_keys_a_versioned_model_apart(self):
        store = self.store_for("mutations")
        store.save_mutation_record(self._record("model.shop.dim_teams.v1", 0.1))
        store.save_mutation_record(self._record("model.shop.dim_teams.v2", 0.2))
        assert len(store.load_mutation_records()) == 2, (
            "two versions of one model are two models: each keeps its own record"
        )

    def test_mutation_records_are_empty_before_any_save(self):
        store = self.store_for("mutations")
        assert store.load_mutation_records() == {}, (
            "load_mutation_records must return an empty dict when nothing was "
            "saved, not None and not an error"
        )

    def test_two_keys_do_not_share_mutation_records(self):
        one, two = self.store_for("tenant-one"), self.store_for("tenant-two")
        one.save_mutation_record(self._record("model.shop.fct_orders", 0.5))
        assert two.load_mutation_records() == {}, (
            "two keys share mutation records, so one project's scores would "
            "read as another's"
        )


class StoreFactoryContract(_KeyedContract):
    """The construction half, for a backend dex builds rather than receives.

    Mix it in front of the contract for your tier, and the whole behavioral suite
    runs against stores built the way dex builds them::

        class TestMyStore(StoreFactoryContract, StoreContract):
            tier = Store

            def build(self, context):
                return my_store_factory(context)

            def context_for(self, key):
                return StoreContext(options={"tenant": key})

    Two hooks rather than one factory attribute, because a plain function assigned
    to a class attribute binds as a method and would arrive with ``self`` in front
    of the context, which is a confusing failure to meet on your first run.

    ``context_for`` is where a backend says what it is keyed by. Build the context
    the way a real configuration entry would produce it: a filesystem-shaped
    backend varies ``repo_root``, a tenant-keyed one varies an entry in
    ``options``. A ``context_for`` that returns the same context for every key
    passes nothing meaningful, since the isolation assertions can only be as
    honest as the contexts they are given.
    """

    #: The tier :meth:`build` promises to return. Widen it to ``MaintainStore`` or
    #: ``Store`` alongside the matching contract class; the default is the floor
    #: every backend meets.
    tier: Any = ExploreStore

    def build(self, context: StoreContext) -> Any:
        """Your factory, called with a context. One line in most backends."""

        raise NotImplementedError(
            "a factory conformance subclass must implement "
            "build(context) -> Store, calling the factory under test"
        )

    def context_for(self, key: str) -> StoreContext:
        """The context that keys a store to ``key``, as configuration would."""

        raise NotImplementedError(
            "a factory conformance subclass must implement "
            "context_for(key) -> StoreContext, keying the store the way a real "
            "configuration entry would"
        )

    def make_store(self, key: str) -> Any:
        return self.build(self.context_for(key))

    def test_the_factory_builds_a_store_of_the_declared_tier(self):
        built = self.build(self.context_for(self.key_for("primary")))
        assert isinstance(built, self.tier), (
            f"the factory returned {type(built).__name__}, which does not satisfy "
            f"{self.tier.__name__}. A backend that passes the behavioral suite and "
            "fails here is unusable from configuration: dex builds it, checks the "
            "tier the command needs, and refuses. Check that build() returns the "
            "store rather than a class, a coroutine, or a wrapper"
        )

    def test_two_contexts_build_stores_that_share_nothing(self):
        # The same property the keyed isolation assertions cover, checked at the
        # construction seam: a factory that ignores its context builds one shared
        # store for every tenant, and every later isolation guarantee is void.
        #
        # Through build() rather than store_for(), so what is under test is named
        # even where the two are the same call.
        one = self.build(self.context_for(self.key_for("tenant-one")))
        two = self.build(self.context_for(self.key_for("tenant-two")))
        one.save_cache(a_cache("db.one.orders"))
        assert two.load_cache() is None, (
            "two contexts built stores that share a cache. The factory is probably "
            "ignoring the part of the context that keys it, so every tenant it "
            "builds lands in the same state. Check that context_for varies "
            "something and that build reads it"
        )
