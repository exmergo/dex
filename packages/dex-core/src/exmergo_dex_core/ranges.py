"""Finite numeric or calendar date bounds shared by planning and verification."""

import math
import re
from datetime import date
from typing import Any

from pydantic import BaseModel, ConfigDict, model_validator


class Bounds(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    min: int | float | str | None = None
    max: int | float | str | None = None
    min_inclusive: bool = True
    max_inclusive: bool = True

    @model_validator(mode="after")
    def validate_bounds(self) -> "Bounds":
        if self.min is None and self.max is None:
            raise ValueError("range needs min or max")
        for key in ("min", "max"):
            value = getattr(self, key)
            if value is None:
                if {key, key + "_inclusive"} & self.model_fields_set:
                    raise ValueError(f"range needs a non-null {key}")
            elif isinstance(value, str):
                if date.fromisoformat(value).isoformat() != value:
                    raise ValueError("use YYYY-MM-DD")
            elif isinstance(value, float) and not math.isfinite(value):
                raise ValueError("range requires finite numbers")
        if self.min is not None and self.max is not None:
            if isinstance(self.min, str) != isinstance(self.max, str):
                raise ValueError("range cannot mix dates and numbers")
            if isinstance(self.min, str) and isinstance(self.max, str):
                gap = (date.fromisoformat(self.max) - date.fromisoformat(self.min)).days
                if gap < int(not self.min_inclusive) + int(not self.max_inclusive):
                    raise ValueError("range contains no calendar day")
            if self.min > self.max or (
                self.min == self.max and not (self.min_inclusive and self.max_inclusive)
            ):
                raise ValueError("range is empty or reversed")
        return self

    @property
    def calendar(self) -> bool:
        return isinstance(self.min if self.min is not None else self.max, str)

    def arguments(self) -> dict[str, Any]:
        out = self.model_dump(exclude_none=True)
        for key in ("min", "max"):
            if key not in out:
                del out[key + "_inclusive"]
        return out

    def fits_fraction(self) -> bool:
        for value in (self.min, self.max):
            if isinstance(value, str) or (value is not None and not 0 <= value <= 1):
                return False
        return not (
            (self.min == 1 and not self.min_inclusive)
            or (self.max == 0 and not self.max_inclusive)
        )

    def accepts(self, dtype: str) -> bool:
        t = dtype.strip().upper()
        while t.startswith(("NULLABLE(", "LOWCARDINALITY(")) and t.endswith(")"):
            t = t.split("(", 1)[1][:-1].strip()
        if self.calendar:
            return t in {"DATE", "DATE32"}
        return bool(
            re.fullmatch(
                r"(?:U?(?:TINY|SMALL|MEDIUM|BIG|HUGE)?INT(?:EGER|[0-9]+)?"
                r"|FIXED|NUMBER|BIGNUMERIC|NUMERIC|DECIMAL[0-9]*"
                r"|DOUBLE(?: PRECISION)?|REAL|FLOAT[0-9]*)(?:\([0-9, ]+\))?",
                t,
            )
        )

    def predicate(self, column: str) -> str:
        clauses = []
        for bound, op, inclusive in (
            (self.min, "<", self.min_inclusive),
            (self.max, ">", self.max_inclusive),
        ):
            if bound is not None:
                literal = f"CAST('{bound}' AS DATE)" if self.calendar else str(bound)
                clauses.append(f"{column} {op}{'' if inclusive else '='} {literal}")
        return " OR ".join(clauses)


def read_bounds(value: Any) -> Bounds | None:
    try:
        return Bounds.model_validate(value)
    except ValueError:
        return None
