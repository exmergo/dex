"""The one MotherDuck token (#1818): where Dex finds it, and what it can do.

One credential serves Dex's reads and dbt's dev builds, as on every other
warehouse. It is discovered in the usual places, in order: the environment
(``MOTHERDUCK_TOKEN``, then ``motherduck_token``), then a dbt profile output
whose ``path`` is ``md:`` and which carries ``motherduck_token`` in its
``settings`` or its path, as an ``env_var`` reference or a literal.

The value never leaves this module except into a DuckDB connection's config:
:class:`MotherDuckToken` keeps it out of its ``repr``, and
:meth:`MotherDuckToken.describe` reports only where it came from and what kind
it is. No token found anywhere is a refusal before anything opens, because the
extension would otherwise start an interactive browser login.

The kind is read from the token's own payload, unverified: a MotherDuck token
is a JWT, and Dex reads it only to decide whether a dev build can work. A
read-scaling token reads a replica and cannot write, so a build with one is
refused by name before dbt starts. A payload Dex cannot read is ``unknown``,
which never refuses anything: dbt's own error stays the backstop.
"""

from __future__ import annotations

import base64
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qs, urlsplit

from .motherduck_pricing import TOKEN_VARIABLES

TokenKind = Literal["read_write", "read_scaling", "unknown"]

#: The keys a token's payload may name its type under, compared with case and
#: underscores folded away.
_TYPE_KEYS = {"tokentype", "type", "scope"}
#: The boolean keys that mark a read-only token.
_READ_ONLY_KEYS = {"readonly", "isreadonly", "readscaling", "isreadscaling"}


@dataclass(frozen=True)
class MotherDuckToken:
    """A discovered token, with the value kept out of every rendering."""

    value: str = field(repr=False)
    #: ``environment`` or ``dbt_profile``.
    source: str
    #: The variable it was read from, or the profile output that holds it.
    origin: str

    @property
    def kind(self) -> TokenKind:
        return token_kind(self.value)

    def describe(self) -> dict[str, Any]:
        """Where the token came from and what it can do, never its value."""

        kind = self.kind
        return {
            "source": self.source,
            "from": self.origin,
            "kind": kind,
            "can_build": {"read_write": True, "read_scaling": False}.get(kind),
        }


def token_kind(token: str) -> TokenKind:
    """What a token can do, read from its unverified JWT payload."""

    claims = _payload(token)
    if claims is None:
        return "unknown"
    for key, value in claims.items():
        folded = str(key).replace("_", "").replace("-", "").lower()
        if folded in _TYPE_KEYS and isinstance(value, str):
            spelled = value.replace("-", "_").replace(" ", "_").lower()
            if "read_scaling" in spelled or "readscaling" in spelled:
                return "read_scaling"
            if "read_write" in spelled or "readwrite" in spelled:
                return "read_write"
        if folded in _READ_ONLY_KEYS and isinstance(value, bool):
            return "read_scaling" if value else "read_write"
    return "unknown"


def _payload(token: str) -> dict[str, Any] | None:
    parts = token.strip().split(".")
    if len(parts) != 3 or not parts[1]:
        return None
    padded = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        decoded = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
    except (ValueError, UnicodeError):
        return None
    return decoded if isinstance(decoded, dict) else None


def discover(
    environ: Mapping[str, str] | None = None,
    repo_root: str | Path | None = None,
) -> MotherDuckToken | None:
    """The token Dex reads with: the environment first, then a dbt profile."""

    env = os.environ if environ is None else environ
    for name in TOKEN_VARIABLES:
        value = env.get(name, "").strip()
        if value:
            return MotherDuckToken(value=value, source="environment", origin=name)
    if repo_root is None:
        return None
    return _from_dbt_profiles(repo_root, env)


def _from_dbt_profiles(
    repo_root: str | Path, env: Mapping[str, str]
) -> MotherDuckToken | None:
    """Best-effort: a token an ``md:`` output of the discovered dbt project's
    profile carries. Any failure means "not found"."""

    import yaml

    try:
        from .dbt_project import PROFILES_FILE, find_project, profiles_dir

        project_dir = find_project(repo_root)
        profiles_path = profiles_dir(project_dir) / PROFILES_FILE
        profiles = yaml.safe_load(profiles_path.read_text(encoding="utf-8")) or {}
    except Exception:
        return None
    if not isinstance(profiles, dict):
        return None
    for profile in profiles.values():
        if not isinstance(profile, dict):
            continue
        outputs = profile.get("outputs") or {}
        if not isinstance(outputs, dict):
            continue
        default = profile.get("target")
        ordered = sorted(outputs.items(), key=lambda item: item[0] != default)
        for name, output in ordered:
            value = output_token(output, env)
            if value:
                return MotherDuckToken(
                    value=value,
                    source="dbt_profile",
                    origin=f"{PROFILES_FILE} output '{name}'",
                )
    return None


def output_token(output: Any, env: Mapping[str, str]) -> str | None:
    """The token one dbt-duckdb output on MotherDuck carries, ``env_var``
    references resolved, or ``None``: in its ``settings``, else in its path."""

    from .connect import _profile_scalar
    from .dbt_project import is_motherduck_path

    if not isinstance(output, dict) or str(output.get("type")) != "duckdb":
        return None
    path = _profile_scalar(output.get("path"), env)  # type: ignore[arg-type]
    if path is None or not is_motherduck_path(path):
        return None
    settings = output.get("settings")
    if isinstance(settings, dict):
        raw = settings.get("motherduck_token")
        if raw is not None:
            value = _profile_scalar(raw, env)  # type: ignore[arg-type]
            return value.strip() if value and value.strip() else None
    query = parse_qs(urlsplit(path.replace(":", "://", 1)).query)
    for value in query.get("motherduck_token", []):
        if value.strip():
            return value.strip()
    return None


def build_token(
    output: Any,
    environ: Mapping[str, str] | None = None,
    *,
    target: str = "dev",
) -> MotherDuckToken | None:
    """The token dbt builds with: the output's own, else the one the extension
    reads from the environment."""

    from .dbt_project import PROFILES_FILE

    env = os.environ if environ is None else environ
    value = output_token(output, env)
    if value:
        return MotherDuckToken(
            value=value,
            source="dbt_profile",
            origin=f"{PROFILES_FILE} output '{target}'",
        )
    return discover(env)
