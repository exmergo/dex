"""The `explore semantic` command surface, kept apart from the rest of explore.

Every other explore command parses SQL, so `explore/commands.py` imports the query
firewall and the clustering module and cannot be imported without the dialect
engine. The semantic subcommand needs neither on the hosted backend: dbt Cloud
renders and executes the query, and dex governs the request by dimension name and
the response by capping it.

So these three handlers live here rather than there, and the CLI routes to them
without touching the heavier module. That is what lets `[semantic-api]` be the
whole install for a deployment with no local project and no warehouse client, and
what keeps `explore semantic list --local` (a pure manifest read-view) working on
an install that picked no connector extra. The chain from here stays free of the
dialect engine, so adding an import that needs it here silently undoes that: the
packaging suite installs `[semantic-api]` alone and asserts sqlglot is absent.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import io
import logging
import sys
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypeVar

from ... import envelope as env
from ...results import to_envelope
from ..results import SemanticListResult, SemanticQueryResult, SemanticValuesResult

if TYPE_CHECKING:
    from ...engine import DexEngine

_ResultT = TypeVar("_ResultT")

_capture_lock = threading.Lock()


class _LibraryLogHandler(logging.Handler):
    """Collect the calling thread's warning records; forward other threads'.

    Replacing the root handlers process-wide would discard records from
    unrelated threads, because their original handlers have been removed. So
    this handler stays on the root logger beside the originals: records from
    the capture thread are collected, and records from every other thread are
    forwarded to the handlers that were in place before capture began.
    """

    def __init__(
        self,
        sink: list[str],
        capture_thread: threading.Thread,
        original_handlers: list[logging.Handler],
    ) -> None:
        super().__init__(level=logging.WARNING)
        self._sink = sink
        self._capture_thread = capture_thread
        self._original_handlers = original_handlers

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = record.getMessage()
        except Exception:
            return
        if not message:
            return
        if threading.current_thread() is self._capture_thread:
            self._sink.append(message)
            return
        for handler in self._original_handlers:
            handler.handle(record)


class _ThreadedStdout(io.StringIO):
    """A StringIO that captures only the calling thread's stdout writes.

    `redirect_stdout` replaces stdout process-wide, so an unrelated thread
    printing while a semantic command runs would otherwise land in the
    command's captured warnings. Writes from other threads are forwarded to
    the stream that was stdout when capture began instead.
    """

    def __init__(self, capture_thread: threading.Thread, original: Any) -> None:
        super().__init__()
        self._capture_thread = capture_thread
        self._original = original

    def write(self, data: str) -> int:
        if threading.current_thread() is self._capture_thread:
            return super().write(data)
        return self._original.write(data)

    def flush(self) -> None:
        if threading.current_thread() is self._capture_thread:
            return super().flush()
        return self._original.flush()


def _unique_messages(stream: io.StringIO, records: list[str]) -> list[str]:
    """Deduplicated stdout lines and logging records, in capture order."""
    messages: list[str] = []
    for line in stream.getvalue().splitlines():
        line = line.strip()
        if line:
            messages.append(line)
    messages.extend(records)
    unique: list[str] = []
    for message in messages:
        if message not in unique:
            unique.append(message)
    return unique


def _capture_library_output(call: Callable[[], _ResultT]) -> tuple[_ResultT, list[str]]:
    """Run ``call`` with library stdout and logging captured.

    MetricFlow writes warnings such as ``fix_proxy_metrics``'s through
    ``logging`` and, depending on how the host configured logging, that can land
    on stdout ahead of the JSON envelope. The envelope is the only thing stdout
    may carry, so the command runs with stdout redirected and the root logger
    wired to a collecting handler, and every collected line rides back under
    ``warnings`` (issue #1861).

    Capture is scoped to the calling thread: other threads' stdout writes are
    forwarded to the original stream and their log records are forwarded to the
    original root handlers, so unrelated output stays out of the semantic
    warnings and keeps its normal destination. Restoration preserves handlers
    or a root level another thread set while capture was running instead of
    overwriting them with the pre-capture snapshot. When ``call`` raises, the
    messages gathered so far are attached to the exception before re-raising so
    the error envelope does not lose them.
    """

    with _capture_lock:
        capture_thread = threading.current_thread()
        original_stdout = sys.stdout
        stream = _ThreadedStdout(capture_thread, original_stdout)
        records: list[str] = []
        root = logging.getLogger()
        previous_handlers = root.handlers.copy()
        previous_level = root.level
        handler = _LibraryLogHandler(records, capture_thread, previous_handlers)
        root.handlers = [handler]
        if previous_level == logging.NOTSET or previous_level > logging.WARNING:
            root.setLevel(logging.WARNING)
        try:
            with contextlib.redirect_stdout(stream):
                result = call()
        except Exception as exc:
            exc.messages = _unique_messages(stream, records)
            raise
        finally:
            # Restore only what capture changed. Another thread may have
            # added a handler or set a level while the window was open, and
            # a blind assignment here would silently discard it.
            added = [
                h
                for h in root.handlers
                if h is not handler and h not in previous_handlers
            ]
            root.handlers = [*previous_handlers, *added]
            if (
                previous_level == logging.NOTSET or previous_level > logging.WARNING
            ) and root.level == logging.WARNING:
                root.setLevel(previous_level)

        return result, _unique_messages(stream, records)


def _captures_library_output(func: Callable[..., _ResultT]) -> Callable[..., _ResultT]:
    """Decorate an ``explore semantic`` handler with output capture.

    All three handlers go through this rather than only the CLI shim, so a
    library caller sees the same warnings the envelope carries and no call site
    can forget the rule.
    """

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> _ResultT:
        result, messages = _capture_library_output(lambda: func(*args, **kwargs))
        for message in messages:
            if message not in result.warnings:
                result.warnings.append(message)
        return result

    return wrapper


@_captures_library_output
def semantic_list(
    engine: DexEngine,
    *,
    metrics: list[str] | None = None,
    for_dimensions: list[str] | None = None,
    search: list[str] | None = None,
    undocumented: bool = False,
    full: bool = False,
    api: bool = False,
    local: bool = False,
    deployed: bool = False,
):
    """The semantic layer's objects: semantic models, metrics, dimensions,
    entities, measures.

    Three ways to narrow it, and they compose in the order a caller reads them.
    ``for_dimensions`` asks the reverse question, "I want to slice by pricing
    tier, what can I slice", and resolves to the metrics groupable by every named
    token. ``metrics`` keeps those metrics and what is reachable from them, which
    is what a caller that already knows the metric wants. ``search`` is for the
    caller who knows a word rather than a name, and matches it against every
    element's name and the project's own words about it.

    ``undocumented`` then keeps the elements of that scope with no label or no
    description, and counts both per kind.

    None of them costs an extra round trip or a warehouse query: the reverse
    lookup is an inversion of the ``dimensions`` list each metric already carries,
    and the search is over the catalog already in hand rather than a second call
    to the layer. The scope is named in the payload every way, so a subset is
    never mistaken for the layer.

    Whatever survives is then capped, and every cut is counted in ``elided`` and
    named in a note. ``full`` lifts the caps. The narrowing flags are the better
    answer on a large layer, because they decide *which* part comes back rather
    than letting a cap decide.
    """

    from . import SemanticBackendError, SemanticQuery, resolve_backend

    backend = resolve_backend(engine, api=api, local=local)
    # The local backend adds why a name may be unknown: a stale manifest.
    stale_noted = getattr(backend, "with_stale_note", lambda message: message)
    if deployed:
        # Read off a capability rather than a vendor name: a layer with a
        # deployment it can read says so.
        if not getattr(backend, "reads_deployed", False):
            from .backend import descriptor_from_backend

            described = descriptor_from_backend(backend)
            raise SemanticBackendError(
                f"--deployed reads the definitions deployed from the repository's "
                f"files, and the '{described.name}' backend "
                f"({described.vendor}) has no deployment dex reads. List "
                "without --deployed"
            )
        catalog = backend.list_definitions(deployed=True)
    else:
        catalog = backend.list_definitions()
    # Normalized through the query object so `--metric a,b` and the repeated flag
    # mean the same thing here as they do on a metric query. The same normalization
    # for `--for-dimension`, whose values are identifiers too.
    wanted = SemanticQuery(metrics=list(metrics or [])).metrics
    slicing = SemanticQuery(metrics=list(for_dimensions or [])).metrics
    # Counted before scoping: asking the backend again for the denominator would be
    # a second round trip for a sentence.
    total = len(catalog.metrics)
    notes: list[str] = []

    if slicing:
        # A backend that declares it cannot say which dimensions group a metric
        # has to refuse rather than answer, and the refusal is read off that
        # declaration rather than off a vendor name. Otherwise the inversion
        # below runs over empty groupable lists and reports "the layer declares
        # the dimension and no metric reaches it", which is a statement about
        # the layer where the truth is that this backend was never told.
        if "dimensions" in catalog.unavailable.get("metrics", ()):
            raise SemanticBackendError(
                f"the '{catalog.backend}' semantic backend ({catalog.vendor}) "
                "cannot say which dimensions a metric can be grouped by, so "
                "--for-dimension has nothing to invert. Its `unavailable` block "
                "says so on every catalog it returns. List without "
                "--for-dimension to see what the layer declares, and read a "
                "dimension's own `semantic_model` to find the relation behind it"
            )
        groupable, unknown = catalog.metrics_for_dimensions(slicing)
        if unknown:
            raise SemanticBackendError(
                stale_noted(
                    f"no such dimension in this semantic layer: {', '.join(unknown)}. "
                    "List without --for-dimension to see what it exposes, and note "
                    "that a dimension reached through a join is only in the list "
                    "when the read resolved the join graph (see dimension_scope)"
                )
            )
        if wanted:
            # An explicit metric that cannot be grouped by the named dimensions is
            # dropped rather than refused: the caller asked which of these can be
            # sliced this way, and "none of them" is an answer. Dropped loudly,
            # because a silently shorter list reads as the layer's own answer.
            dropped = [name for name in wanted if name not in groupable]
            wanted = [name for name in wanted if name in groupable]
            if dropped:
                notes.append(
                    f"{', '.join(dropped)} cannot be grouped by all of "
                    f"{', '.join(slicing)}, so they are not in this catalog"
                )
        else:
            wanted = groupable
        named = ", ".join(slicing)
        if groupable:
            notes.append(
                f"{len(groupable)} of {total} metrics can be grouped by "
                f"{'all of ' if len(slicing) > 1 else ''}{named}"
            )
        elif len(slicing) > 1:
            # The likelier reading of an empty answer with several tokens: each is
            # groupable somewhere and no metric carries them together.
            notes.append(
                f"no metric in this layer can be grouped by all of {named} at "
                "once; ask for one at a time to see which metrics each reaches"
            )
        else:
            notes.append(
                f"no metric in this layer can be grouped by {named}; the layer "
                "declares the dimension and no metric reaches it"
            )

    if wanted or slicing:
        catalog, unknown = catalog.narrowed_to(wanted)
        if unknown:
            raise SemanticBackendError(
                stale_noted(
                    f"no such metric in this semantic layer: {', '.join(unknown)}. "
                    "List without --metric to see what it exposes"
                )
            )
        catalog.scoped_to = wanted
        catalog.for_dimensions = slicing
        if wanted and not slicing:
            notes.append(
                f"scoped to {len(wanted)} of {total} metrics and what they reach; "
                "list without --metric for the whole layer"
            )

    terms = SemanticQuery(metrics=list(search or [])).metrics
    if terms:
        # Applied after the two name-based scopes, so `--metric x --search y` reads
        # as "within x, the parts about y" rather than the other way round.
        matched, unmatched = catalog.matching(terms)
        catalog = matched
        catalog.searched_for = terms
        if unmatched:
            # A note rather than a refusal, and the difference from an unknown
            # metric name is real: a substring that matches nothing is an honest
            # answer about the layer's words, where a misspelled identifier is a
            # question the layer was never asked. Named individually so a search
            # of three words with one typo is not read as three empty answers.
            answered = [term for term in terms if term not in unmatched]
            notes.append(
                f"nothing in this layer is named or described with "
                f"{', '.join(unmatched)}"
                + (f"; {', '.join(answered)} still answered" if answered else "")
            )
        if not total and (
            catalog.semantic_models or catalog.measures or catalog.dimensions
        ):
            # "This read", because a role that cannot see the metrics gets the same
            # empty list as a layer that has none.
            notes.append(
                "this read returned no metrics, so these are the elements that "
                f"matched {', '.join(terms)} and the semantic models that declare them"
            )
        elif not catalog.metrics:
            notes.append(
                f"no metric matched {', '.join(terms)}, so this catalog is empty. "
                "A search resolves to the metrics it touches, so a term matching "
                "only an element no metric reads is left out; list "
                "without --search for the whole layer"
            )
        elif len(catalog.metrics) < total:
            notes.append(
                f"matched {len(catalog.metrics)} of {total} metrics and what they "
                "reach; list without --search for the whole layer"
            )

    if undocumented:
        catalog = catalog.undocumented()
        listed = sum(len(getattr(catalog, kind)) for kind in catalog.documentation)
        checked = 0
        gaps: list[str] = []
        for kind, counts in catalog.documentation.items():
            unavailable = counts.get("unavailable", ())
            gaps.extend(f"{kind} {name}" for name in unavailable)
            if "label" in counts or "description" in counts:
                checked += counts["total"]
        notes.append(
            f"{listed} of {checked} elements here have no label or no description, "
            "and only those are listed; `documentation` counts what each kind has"
        )
        if gaps:
            notes.append(
                "not checked, because this backend cannot supply them or fills them "
                "in itself: "
                f"{', '.join(gaps)}"
            )
        if skipped := catalog.documentation["dimensions"].get("not_counted"):
            notes.append(
                f"{skipped} dimension row(s) name no single declaration, as "
                "metric_time does not, so they are not counted"
            )

    catalog = catalog.capped(full=full)
    catalog.notes = [*catalog.notes, *notes]
    return _disclosed(
        backend, SemanticListResult(catalog=catalog, notes=list(catalog.notes))
    )


def _disclosed(backend: Any, result: Any) -> Any:
    """``result`` with the warnings its backend puts on every result, and the
    source of its definitions where the backend says, read off the backend's
    declarations rather than a vendor name (#1357)."""

    disclose = getattr(backend, "disclosure", None)
    if disclose is not None:
        result.warnings.extend(w for w in disclose() if w not in result.warnings)
    source = getattr(backend, "definition_source", None)
    if source is not None and hasattr(result, "definition_source"):
        result.definition_source = source
    return result


@_captures_library_output
def semantic_values(
    engine: DexEngine,
    dimension: str,
    *,
    metrics: list[str] | None = None,
    api: bool = False,
    local: bool = False,
) -> SemanticValuesResult:
    """One dimension's value domain: what a filter on it may be filtered to.

    The one precondition for writing a filter that no other dex surface can reach.
    ``explore profile`` cannot see a semantic dimension, and on a hosted layer there
    is no SQL path at all, because dbt Cloud is not a connector.

    ``metrics`` scopes the values to those a metric actually reaches, which is
    required for a dimension reached through a join and narrowing everywhere else;
    the backend says in the result which of the two it did.
    """

    from . import SemanticBackendError, SemanticQuery, resolve_backend, values_gap

    backend = resolve_backend(engine, api=api, local=local)
    read = getattr(backend, "values", None)
    if read is None:
        raise SemanticBackendError(values_gap(backend))
    return _disclosed(
        backend, read(dimension, SemanticQuery(metrics=list(metrics or [])).metrics)
    )


@_captures_library_output
def semantic_query(
    engine: DexEngine,
    metrics: list[str],
    *,
    group_by: list[str] | None = None,
    where: list[str] | None = None,
    order_by: list[str] | None = None,
    grain: str | None = None,
    limit: int | None = None,
    api: bool = False,
    local: bool = False,
) -> SemanticQueryResult:
    """Run one governed metric query against the dbt semantic layer.

    Which backend answers decides who governs spend: local renders the metric
    SQL and executes it under dex's cost guard, while dbt Cloud executes
    server-side where that guard is structurally unavailable.
    """

    from . import SemanticBackendError, SemanticQuery, resolve_backend

    # Built before the check, because the query object is what normalizes the name
    # lists: `--metric ,` is as empty as no flag at all, and both backends should
    # hear the same thing about it rather than one refusing and the other asking
    # dbt Cloud for no metrics.
    query = SemanticQuery(
        metrics=metrics,
        group_by=group_by or [],
        where=where or [],
        order_by=order_by or [],
        grain=grain,
        limit=limit,
    )
    refusal = SemanticBackendError(
        "a metric query needs at least one metric (discover them with "
        "`explore semantic list`)"
    )
    # Refused before any backend is resolved, so the refusal never depends on
    # which one would have answered. A query of facts alone names none and
    # groups by the facts, which only a layer that says so answers.
    if not query.metrics and not query.group_by:
        raise refusal
    backend = resolve_backend(engine, api=api, local=local)
    if not query.metrics and not getattr(backend, "metricless_queries", False):
        raise refusal
    result = _disclosed(backend, backend.query(query))
    from ...config import QueryLimits

    limits = getattr(engine.config, "query", None) or QueryLimits()
    max_rows = limits.max_rows
    if query.limit is not None and query.limit > max_rows:
        result.warnings.append(
            f"--limit {query.limit} exceeds query.max_rows ({max_rows}); "
            f"results are capped at {max_rows}. Raise query.max_rows in "
            f".dex/config.yml to return more."
        )
    return result


def cmd_semantic(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    """`explore semantic list|values|query`: discover and query the semantic layer.

    Backend resolution and the two guard postures live in the
    ``explore.semantic`` package; this shim resolves the mode and turns any
    backend refusal into a clean envelope rather than a stack trace.

    The three modes share one parser, so a flag that means nothing in the mode it
    was passed to is refused here rather than accepted and dropped. A dropped flag
    is indistinguishable from an honored one right up until the answer is wrong,
    and this surface has three of them that read as plausible in the wrong mode.
    """

    from . import SemanticBackendError, SemanticQuery

    api = bool(getattr(args, "api", False))
    local = bool(getattr(args, "local", False))
    mode = getattr(args, "mode", None) or "list"
    try:
        positional = list(getattr(args, "metrics", None) or [])
        flagged = list(getattr(args, "metric", None) or [])
        for_dimensions = list(getattr(args, "for_dimension", None) or [])
        search = list(getattr(args, "search", None) or [])
        undocumented = bool(getattr(args, "undocumented", False))
        full = bool(getattr(args, "full", False))
        deployed = bool(getattr(args, "deployed", False))
        catalog_only = {
            "--for-dimension": bool(for_dimensions),
            "--search": bool(search),
            "--undocumented": undocumented,
            "--full": full,
            "--deployed": deployed,
        }
        misplaced = [flag for flag, given in catalog_only.items() if given]
        if misplaced and mode != "list":
            one = len(misplaced) == 1
            raise SemanticBackendError(
                f"{', '.join(misplaced)} "
                f"{'shapes' if one else 'shape'} the catalog and "
                f"{'has' if one else 'have'} no meaning on "
                f"`explore semantic {mode}`; use "
                f"{'it' if one else 'them'} with `list`"
            )
        if mode == "list":
            return to_envelope(
                semantic_list(
                    engine,
                    metrics=[*positional, *flagged],
                    for_dimensions=for_dimensions,
                    search=search,
                    undocumented=undocumented,
                    full=full,
                    api=api,
                    local=local,
                    deployed=deployed,
                )
            )
        if mode == "values":
            # Normalized the same way every other name list on this surface is, so
            # `values a,b` is refused as two dimensions rather than looked up as
            # one token that cannot exist.
            named = SemanticQuery(metrics=positional).metrics
            if len(named) != 1:
                raise SemanticBackendError(
                    "`explore semantic values` takes exactly one dimension "
                    "(`explore semantic values user__pricing_tier`). Two "
                    "dimensions would be a cross product of their values, which "
                    "is a metric query with two --group-by tokens"
                )
            return to_envelope(
                semantic_values(engine, named[0], metrics=flagged, api=api, local=local)
            )
        return to_envelope(
            semantic_query(
                engine,
                [*positional, *flagged],
                group_by=getattr(args, "group_by", None),
                where=getattr(args, "where", None),
                order_by=getattr(args, "order_by", None),
                grain=getattr(args, "grain", None),
                limit=getattr(args, "limit", None),
                api=api,
                local=local,
            )
        )
    except SemanticBackendError as exc:
        envelope = env.error_for(exc)
        if hasattr(exc, "messages") and exc.messages:
            envelope.warnings.extend(exc.messages)
        return envelope
