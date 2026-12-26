"""Select the hostile-channel checks on a PR. Releases always run them."""

from __future__ import annotations

import sys

PACKAGE = "packages/dex-core/"
ENGINE = PACKAGE + "src/exmergo_dex_core/"


def relevant(path: str) -> bool:
    if path.startswith(ENGINE):
        # Shared engine modules and every subsystem the DuckDB fixture uses.
        relative = path.removeprefix(ENGINE)
        return "/" not in relative or relative.startswith(
            (
                "adapters/",
                "dagster/",
                "demo/",
                "explore/",
                "guards/",
                "maintain/",
                "ossie/",
                "schemas/",
                "storage/",
                "transform/",
            )
        )
    return path.startswith(PACKAGE + "tests/orchestration/") or path in {
        PACKAGE + "tests/ci_groups.py",
        PACKAGE + "tests/conftest.py",
        PACKAGE + "tests/test_orchestration_ci.py",
        PACKAGE + "pyproject.toml",
        PACKAGE + "uv.lock",
        ".github/workflows/ci.yml",
        ".github/workflows/release.yml",
        "scripts/orchestration_channels.py",
        "scripts/check_test_groups.py",
    }


if __name__ == "__main__":
    paths = sys.stdin.buffer.read().decode("utf-8", "surrogateescape").split("\0")
    print(f"run={int(any(map(relevant, paths)))}")
