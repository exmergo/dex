"""The one MotherDuck token (#1818): discovered from the environment, then a
dbt profile; its kind read from its payload; its value never rendered."""

from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest

from exmergo_dex_core import motherduck_token
from exmergo_dex_core.motherduck_token import discover, token_kind


def _jwt(claims: dict) -> str:
    def part(data: dict) -> str:
        raw = json.dumps(data).encode()
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    return f"{part({'alg': 'HS256'})}.{part(claims)}.c2lnbmF0dXJl"


@pytest.mark.parametrize(
    "claims, kind",
    [
        ({"tokenType": "read_scaling"}, "read_scaling"),
        ({"token_type": "read_write"}, "read_write"),
        ({"token_type": "Read Scaling"}, "read_scaling"),
        ({"readOnly": True}, "read_scaling"),
        ({"readOnly": False}, "read_write"),
        ({"email": "someone"}, "unknown"),
    ],
)
def test_the_kind_is_read_from_the_payload(claims, kind):
    assert token_kind(_jwt(claims)) == kind


@pytest.mark.parametrize("token", ["not-a-jwt", "a.b.c", "a..c", ""])
def test_an_unreadable_token_is_unknown(token):
    assert token_kind(token) == "unknown"


def test_the_value_never_reaches_a_rendering():
    secret = _jwt({"tokenType": "read_scaling"})
    token = motherduck_token.MotherDuckToken(
        value=secret, source="environment", origin="MOTHERDUCK_TOKEN"
    )
    assert secret not in repr(token)
    described = token.describe()
    assert secret not in json.dumps(described)
    assert described == {
        "source": "environment",
        "from": "MOTHERDUCK_TOKEN",
        "kind": "read_scaling",
        "can_build": False,
    }


def _project(root: Path, output: dict) -> Path:
    import yaml

    project = root / "analytics"
    project.mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        "name: analytics\nversion: '1.0'\nprofile: analytics\n", encoding="utf-8"
    )
    (project / "profiles.yml").write_text(
        yaml.safe_dump(
            {"analytics": {"target": "dev", "outputs": {"dev": output}}},
        ),
        encoding="utf-8",
    )
    return project


def test_the_environment_comes_first(tmp_path):
    _project(
        tmp_path,
        {"type": "duckdb", "path": "md:db", "settings": {"motherduck_token": "p"}},
    )
    token = discover({"MOTHERDUCK_TOKEN": "e"}, tmp_path)
    assert token is not None
    assert (token.value, token.source, token.origin) == (
        "e",
        "environment",
        "MOTHERDUCK_TOKEN",
    )


def test_a_profile_literal_is_found_after_the_environment(tmp_path):
    _project(
        tmp_path,
        {"type": "duckdb", "path": "md:db", "settings": {"motherduck_token": "p"}},
    )
    token = discover({}, tmp_path)
    assert token is not None and token.value == "p"
    assert token.source == "dbt_profile" and "dev" in token.origin


def test_a_profile_env_var_reference_resolves(tmp_path):
    _project(
        tmp_path,
        {
            "type": "duckdb",
            "path": "md:db",
            "settings": {"motherduck_token": "{{ env_var('MY_MD_TOKEN') }}"},
        },
    )
    token = discover({"MY_MD_TOKEN": "r"}, tmp_path)
    assert token is not None and token.value == "r"
    assert discover({}, tmp_path) is None


def test_a_token_in_the_path_is_found(tmp_path):
    _project(tmp_path, {"type": "duckdb", "path": "md:db?motherduck_token=q"})
    token = discover({}, tmp_path)
    assert token is not None and token.value == "q"


def test_a_local_output_carries_no_token(tmp_path):
    _project(
        tmp_path,
        {"type": "duckdb", "path": "x.duckdb", "settings": {"motherduck_token": "p"}},
    )
    assert discover({}, tmp_path) is None
    assert discover({}, None) is None


def test_only_the_project_s_own_profile_is_read(tmp_path):
    import yaml

    project = _project(
        tmp_path,
        {"type": "duckdb", "path": "md:db", "settings": {"motherduck_token": "mine"}},
    )
    profiles = {
        "other": {
            "target": "dev",
            "outputs": {
                "dev": {
                    "type": "duckdb",
                    "path": "md:elsewhere",
                    "settings": {"motherduck_token": "theirs"},
                }
            },
        },
        **yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8")),
    }
    (project / "profiles.yml").write_text(yaml.safe_dump(profiles), encoding="utf-8")

    token = discover({}, tmp_path)

    assert token is not None and token.value == "mine"


def test_the_dbt_project_dir_pin_settles_two_projects(tmp_path):
    _project(
        tmp_path,
        {"type": "duckdb", "path": "md:db", "settings": {"motherduck_token": "p"}},
    )
    second = tmp_path / "second"
    second.mkdir()
    (second / "dbt_project.yml").write_text("name: second\n", encoding="utf-8")

    assert discover({}, tmp_path) is None
    token = discover({}, tmp_path, project_dir="analytics")
    assert token is not None and token.value == "p"


def test_a_build_reads_only_the_variable_its_profile_names():
    """On a case-sensitive host, `motherduck_token` alone is no token for an
    output that reads `MOTHERDUCK_TOKEN`: dbt would fail to render it."""

    output = {
        "type": "duckdb",
        "path": "md:db",
        "settings": {"motherduck_token": "{{ env_var('MOTHERDUCK_TOKEN') }}"},
    }

    assert motherduck_token.build_token(output, {"motherduck_token": "x"}) is None
    assert motherduck_token.declared_token_variable(output) == "MOTHERDUCK_TOKEN"
    found = motherduck_token.build_token(output, {"MOTHERDUCK_TOKEN": "x"})
    assert found is not None and found.value == "x"


def test_an_output_declaring_no_token_falls_back_to_the_environment():
    output = {"type": "duckdb", "path": "md:db"}

    found = motherduck_token.build_token(output, {"motherduck_token": "x"})

    assert found is not None and found.origin == "motherduck_token"
