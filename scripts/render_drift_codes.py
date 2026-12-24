"""Refresh the built-in finding table in the public command contract."""

from pathlib import Path

from exmergo_dex_core.maintain.drift_codes import DriftCode

CONTRACT = Path(__file__).resolve().parents[1] / "references/command-contract.md"


def render(document: str) -> str:
    start = "<!-- drift-codes:begin -->"
    end = "<!-- drift-codes:end -->"
    before, rest = document.split(start)
    _, after = rest.split(end)
    lines = [
        start,
        "",
        "| Category | Code | Meaning | Identity |",
        "|---|---|---|---|",
    ]
    lines.extend(
        f"| {code.category} | `{code.value}` | {code.description} "
        f"| {', '.join(f'`{field}`' for field in code.identity) or 'one per report'} |"
        for code in DriftCode
    )
    return before + "\n".join([*lines, "", end]) + after


if __name__ == "__main__":
    CONTRACT.write_text(render(CONTRACT.read_text(encoding="utf-8")), encoding="utf-8")
