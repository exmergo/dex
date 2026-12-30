"""A raw log known by its column names, where nothing declares it (#2114).

A declaration (:mod:`.raw_log`) needs a project, and exploration runs before there is
one. One layout says what a declaration would as data: a table with exactly
:data:`LOG_COLUMNS` is a raw log, and a namespace holding :data:`LEDGER_COLUMNS` is the
ledger that records each log's contract (``streams``) and its loads (``runs``).

This module holds what is known of such a log and turns it into the declaration it
stands for. Reading the warehouse is :mod:`.explore.landed_logs`'s. A declaration
always wins over what is here.

**Text from the ledger is checked before it is used.** A code has to be in a closed
list, and a name or a path has to match a strict pattern. What does not is
``contract_unreadable``, and no message quotes it.

A leaf, as :mod:`.raw_log` is: the cache, the scaffold and ``explore`` all read it.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from .raw_log import DeleteRule, RawLog, RawLogError, parse_raw_log

__all__ = [
    "LEDGER_COLUMNS",
    "LOG_COLUMNS",
    "ContractReason",
    "RecognizedLog",
    "is_log",
    "read_contract",
]

KEY = "_dex_key"
PAYLOAD = "_dex_payload"
OPERATION = "_dex_op"
OBSERVED_AT = "_dex_observed_at"
LOAD = "_dex_run_id"
SEQUENCE = "_dex_seq"

#: Every column of a log, and no other.
LOG_COLUMNS = frozenset(
    {"_dex_stream", KEY, OPERATION, PAYLOAD, OBSERVED_AT, LOAD, SEQUENCE}
)
#: Where a row sits in the log, as :meth:`.raw_log.RawLog.positions` gives it.
POSITIONS = frozenset({LOAD, OBSERVED_AT, SEQUENCE})

#: The ledger's tables, each with the columns that tell it from another table of the
#: name. It may hold more: a ledger only ever gains columns.
LEDGER_COLUMNS: Mapping[str, frozenset[str]] = {
    "requests": frozenset({"request_id", "connection", "status", "at"}),
    "runs": frozenset(
        {"run_id", "stream", "event", "started_at", "complete", "refresh", "slice"}
    ),
    "streams": frozenset(
        {
            "contract_version",
            "stream",
            "landing_table",
            "at",
            "kind",
            "key",
            "delete_rule",
            "order_rule",
            "payload_format",
        }
    ),
}

#: The versions of the contract this engine reads.
CONTRACT_VERSIONS = frozenset({"1"})

#: The parts of a contract that are text of the ledger's rows and not a word of a
#: closed list. Values-free mode withholds them.
WITHHELD = ("stream", "record_key", "order[].payload_path")


class ContractReason(str, Enum):
    """Why a recognized log's contract is unknown, stable for a host to match on."""

    LEDGER_NOT_FOUND = "ledger_not_found"
    #: Two ledgers, or two current rows of one, say something of this log.
    LEDGER_AMBIGUOUS = "ledger_ambiguous"
    STREAM_NOT_IN_LEDGER = "stream_not_in_ledger"
    #: More streams than one read returns, so nothing of that ledger is relied on.
    LEDGER_TOO_LARGE = "ledger_too_large"
    CONTRACT_UNREADABLE = "contract_unreadable"
    CONTRACT_VERSION_UNSUPPORTED = "contract_version_unsupported"
    NOT_CONFIRMED = "not_confirmed"
    BUDGET_EXHAUSTED = "budget_exhausted"
    PROBE_REFUSED = "probe_refused"


#: The reasons another run can clear: the ledger was not read.
UNREAD = frozenset(
    {
        ContractReason.NOT_CONFIRMED.value,
        ContractReason.BUDGET_EXHAUSTED.value,
        ContractReason.PROBE_REFUSED.value,
    }
)

_KINDS = frozenset({"change", "full_only"})
_FORMATS = frozenset({"json", "text"})
_ORDER_TYPES = frozenset({"timestamp", "integer"})
_STREAM = re.compile(r"[a-z][a-z0-9_]{0,62}\.[a-z][a-z0-9_]{0,62}")
_FIELD = r"[A-Za-z0-9_$@-]+(?:\.[A-Za-z0-9_$@-]+)*"
_PATH = re.compile(_FIELD)
_KEY_PATH = re.compile(rf"{_FIELD}|\{{parent\.{_FIELD}\}}")
_MAX_PATH = 265
_MAX_KEY_PATHS = 32


def is_log(columns: Iterable[str]) -> bool:
    """Whether a table's columns are exactly the layout's, whatever their case."""

    names = [name.lower() for name in columns]
    return len(names) == len(LOG_COLUMNS) and set(names) == LOG_COLUMNS


class RecognizedLog(BaseModel):
    """One recognized log, with its contract or the reason it is unknown.

    ``values_withheld`` marks one kept by a run in values-free mode, without the
    parts :data:`WITHHELD` names.
    """

    identifier: str
    reason_code: str | None = None
    #: The ledger's namespace, and its relation of loads.
    ledger: str | None = None
    loads_relation: str | None = None
    stream: str | None = None
    kind: str | None = None
    #: The payload's paths that form the record key. Empty where the source
    #: declares none and the key is a digest.
    record_key: list[str] = Field(default_factory=list)
    deletes: DeleteRule | None = None
    order_path: str | None = None
    order_type: str | None = None
    payload_format: str | None = None
    read_at: str | None = None
    values_withheld: bool = False

    @property
    def known(self) -> bool:
        return self.reason_code is None and self.deletes is not None

    def withheld(self) -> RecognizedLog:
        """This log as values-free mode keeps it."""

        return self.model_copy(
            update={
                "stream": None,
                "record_key": [],
                "order_path": None,
                "values_withheld": True,
            }
        )

    def declaration(self, source: str, table: str) -> dict[str, Any]:
        """The ``raw_log`` that states this contract, its loads read from the source
        table that is the ledger's ``runs``."""

        if not self.known or self.values_withheld or self.stream is None:
            raise ValueError("a contract that was not read in full declares nothing")
        return self._stated(
            f"source('{source}', '{table}')", self.stream, self.order_path
        )

    def _stated(
        self, loads_relation: str, stream: str, order_path: str | None
    ) -> dict[str, Any]:
        rule = self.deletes
        assert rule is not None  # noqa: S101
        order: list[Any] = [OBSERVED_AT, SEQUENCE, LOAD]
        if self.order_type is not None:
            order.insert(0, {"payload_path": order_path, "type": self.order_type})
        every_load = self.kind == "full_only" and rule is DeleteRule.ABSENT_FROM_FULL
        loads: dict[str, Any] = {
            "relation": loads_relation,
            "id": "run_id",
            "match": {"stream": stream},
            "started_at": "started_at",
            "complete": {"event": "committed", "complete": True},
            "full": True if every_load else {"refresh": "full"},
        }
        if rule is DeleteRule.ABSENT_FROM_SLICE:
            loads["window"] = "slice"
        stated: dict[str, Any] = {"key": KEY}
        if self.payload_format == "json":
            # One that is not JSON has nothing to parse, which a named payload is.
            stated["payload"] = PAYLOAD
        return {
            **stated,
            "operation": OPERATION,
            "order": order,
            "observed_at": OBSERVED_AT,
            "load": LOAD,
            "loads": loads,
            "deletes": rule.value,
        }

    def raw_log(self) -> RawLog:
        """The contract through the checks a declaration passes."""

        # A withheld part is stood in for: what is read of the result is its shape.
        path = self.order_path or ("withheld" if self.values_withheld else None)
        return parse_raw_log(
            self._stated("ref('runs')", self.stream or "withheld", path)
        )

    def report(self, *, values_free: bool) -> dict[str, Any]:
        """The block a dataset carries: names and codes, and never a payload."""

        head: dict[str, Any] = {"status": "recognized"}
        if not self.known:
            return {
                **head,
                "contract": "unknown",
                "reason_code": self.reason_code,
                "key": [KEY],
                "payload": PAYLOAD,
                "operation": OPERATION,
                "observed_at": OBSERVED_AT,
                "load": LOAD,
            }
        stated = self.raw_log().report()
        stated["loads"]["relation"] = self.loads_relation
        block = {
            **head,
            "contract": "known",
            "stream": self.stream,
            "kind": self.kind,
            "record_key": list(self.record_key),
            "payload_format": self.payload_format,
            **stated,
            "ledger": self.ledger,
        }
        if values_free or self.values_withheld:
            block.pop("stream")
            block.pop("record_key")
            for step in block["order"]:
                step.pop("payload_path", None)
            block["withheld_fields"] = list(WITHHELD)
        return block


# --- one row of the ledger ------------------------------------------------------------


def _listed(text: Any) -> list[Any]:
    found = json.loads(text)
    if not isinstance(found, list):
        raise ValueError
    return found


def read_contract(identifier: str, row: Mapping[str, Any]) -> RecognizedLog:
    """The contract a current row of ``streams`` states for ``identifier``, or the
    log with the reason the row cannot be relied on."""

    if str(row.get("contract_version")) not in CONTRACT_VERSIONS:
        return RecognizedLog(
            identifier=identifier,
            reason_code=ContractReason.CONTRACT_VERSION_UNSUPPORTED.value,
        )
    try:
        order = json.loads(row["order_rule"])
        by = order["by"]
        path, compared = order.get("path"), order.get("type")
        key = _listed(row["key"])
        stream, kind, payload = row["stream"], row["kind"], row["payload_format"]
        if (
            not _STREAM.fullmatch(stream)
            or kind not in _KINDS
            or payload not in _FORMATS
            or len(key) > _MAX_KEY_PATHS
            or not all(len(p) <= _MAX_PATH and _KEY_PATH.fullmatch(p) for p in key)
        ):
            raise ValueError
        if by == "cursor":
            if compared not in _ORDER_TYPES or len(path) > _MAX_PATH:
                raise ValueError
            if not _PATH.fullmatch(path):
                raise ValueError
        elif by != "observed" or path is not None or compared is not None:
            raise ValueError
        found = RecognizedLog(
            identifier=identifier,
            stream=stream,
            kind=kind,
            record_key=key,
            deletes=DeleteRule(row["delete_rule"]),
            order_path=path,
            order_type=compared,
            payload_format=payload,
        )
        found.raw_log()
    except (
        AttributeError,
        KeyError,
        RawLogError,
        RecursionError,
        TypeError,
        ValueError,
    ):
        # The exception holds the row's text, so nothing of it goes on.
        return RecognizedLog(
            identifier=identifier,
            reason_code=ContractReason.CONTRACT_UNREADABLE.value,
        )
    return found
