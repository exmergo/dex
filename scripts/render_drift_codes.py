"""Refresh the finding and advisory code tables in the public command contract."""

from pathlib import Path

from exmergo_dex_core.maintain.advisory_codes import AdvisoryCode
from exmergo_dex_core.maintain.drift_codes import DriftCode

CONTRACT = Path(__file__).resolve().parents[1] / "references/command-contract.md"


def _between(document: str, name: str, table: list[str]) -> str:
    start = f"<!-- {name}:begin -->"
    end = f"<!-- {name}:end -->"
    before, rest = document.split(start)
    _, after = rest.split(end)
    return before + "\n".join([start, "", *table, "", end]) + after


def render(document: str) -> str:
    document = _between(
        document,
        "drift-codes",
        [
            "| Category | Code | Meaning | Identity |",
            "|---|---|---|---|",
            *(
                f"| {code.category} | `{code.value}` | {code.description} "
                f"| {', '.join(f'`{f}`' for f in code.identity) or 'one per report'} |"
                for code in DriftCode
            ),
        ],
    )
    return _between(
        document,
        "advisory-codes",
        [
            "| `needs` | `reason_code` | Meaning |",
            "|---|---|---|",
            *(
                f"| `{code.needs.value}` | `{code.value}` | {code.description} |"
                for code in AdvisoryCode
            ),
        ],
    )


if __name__ == "__main__":
    CONTRACT.write_text(render(CONTRACT.read_text(encoding="utf-8")), encoding="utf-8")
