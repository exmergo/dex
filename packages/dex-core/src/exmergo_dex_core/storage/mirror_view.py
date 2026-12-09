"""One exploration cache for a database read two ways (#822).

Under ``connector: motherduck`` a command runs either on MotherDuck or on the
local mirror of the same database, through the DuckDB adapter. The mirror's
file is named after the database, so an identifier, a column and a profile mean
the same thing in both places. The cache, though, records the connector it was
built for, and a command that finds another connector's cache replaces it: left
alone, every switch between a live read and a build would throw the other
side's profiles away.

:func:`mirror_cache_view` gives a mirror-served command the same store with one
translation at the cache's edge: a cache stored for the live connector is read
as the local one's, and written back as the live one's. On disk there is one
cache, attributed to the connector the project configured.

A profile taken on the mirror describes the data as it was when the mirror was
last refreshed, not as it is now. So a profile this command took is stamped
with the mirror's refresh time rather than the clock's: a live command then
judges its age by the data's, and takes its own once the mirror is older than
the project's freshness window, instead of trusting value-shape evidence (a
PII flag's confidence included) from a copy that may be weeks old.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ..cache import DexCache


def _relabel(cache: DexCache | None, was: str, becomes: str) -> DexCache | None:
    if cache is None or cache.provenance.connector != was:
        return cache
    return cache.model_copy(
        update={
            "provenance": cache.provenance.model_copy(update={"connector": becomes})
        }
    )


def _as_of(cache: DexCache, loaded: dict[str, str | None], as_of: str) -> DexCache:
    """``cache`` with every profile this command took dated ``as_of`` where the
    clock put it later. A profile carried over from the load keeps its date."""

    try:
        limit = datetime.fromisoformat(as_of)
    except ValueError:
        return cache
    datasets = []
    changed = False
    for dataset in cache.datasets:
        stamp = dataset.profiled_at
        taken_now = stamp is not None and loaded.get(dataset.identifier) != stamp
        if taken_now and stamp is not None:
            try:
                later = datetime.fromisoformat(stamp) > limit
            except (ValueError, TypeError):
                later = False
            if later:
                dataset = dataset.model_copy(update={"profiled_at": as_of})
                changed = True
        datasets.append(dataset)
    return cache.model_copy(update={"datasets": datasets}) if changed else cache


def mirror_cache_view(
    store: Any, *, live: str, local: str = "duckdb", as_of: str | None = None
) -> Any:
    """``store``, reading the ``live`` connector's cache as ``local``'s.

    ``as_of`` is when the mirror was last refreshed: the date a profile taken
    through this view is stored under. The view is an instance of a subclass of
    the store's own class sharing its state, so it satisfies every protocol the
    store does (the spend lock, the history, the mutation records) and the
    caller's own object is untouched.
    """

    base: Any = type(store)
    loaded: dict[str, str | None] = {}

    class _MirrorCacheView(base):  # type: ignore[misc]
        def load_cache(self) -> DexCache | None:
            cache: DexCache | None = base.load_cache(self)
            if cache is not None:
                loaded.clear()
                loaded.update({d.identifier: d.profiled_at for d in cache.datasets})
            return _relabel(cache, live, local)

        def save_cache(self, cache: DexCache, *, now: datetime | None = None) -> str:
            relabelled = _relabel(cache, local, live) or cache
            if as_of is not None:
                relabelled = _as_of(relabelled, loaded, as_of)
            locator: str = base.save_cache(self, relabelled, now=now)
            if relabelled is not cache:
                # A save stamps the cache it was handed; carry the stamp back
                # onto the caller's object, which it goes on reading.
                cache.provenance.updated_at = relabelled.provenance.updated_at
                cache.provenance.tool_version = relabelled.provenance.tool_version
            return locator

    _MirrorCacheView.__name__ = base.__name__
    _MirrorCacheView.__qualname__ = base.__qualname__
    view = object.__new__(_MirrorCacheView)
    view.__dict__ = store.__dict__
    return view
