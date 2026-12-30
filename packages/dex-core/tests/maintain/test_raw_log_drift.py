"""A raw log's declaration against the baseline (#2112): a change to it is reported
as a change to a model's is, and its record key repeating is not lost uniqueness."""

from __future__ import annotations

import json

import pytest

SOURCES = """\
version: 2
sources:
  - name: shop
    schema: main
    tables:
      - name: customers
        meta:
          dex:
            raw_log: {declared}
"""
LOG = "{key: id, order: [created_at], deletes: none}"


def _declare(repo, declared: str) -> None:
    repo.edit("models/staging/_logs.yml", SOURCES.replace("{declared}", declared))


@pytest.fixture
def repo(maintain_repo):
    _declare(maintain_repo, LOG)
    maintain_repo.snapshot()
    return maintain_repo


def _declared_findings(repo, *argv: str) -> list[dict]:
    rc, payload = repo.dex("maintain", "semantic", *argv)
    assert rc == 0, payload
    return [
        f
        for f in payload["data"]["findings"]
        if f["code"].startswith("declaration_") and f["data"].get("layer") == "source"
    ]


def test_a_changed_field_is_reported_by_name(repo):
    _declare(repo, LOG.replace("deletes: none", "deletes: tombstone, operation: op"))

    found = {f["data"]["field"]: f for f in _declared_findings(repo)}
    assert set(found) == {"raw_log.deletes", "raw_log.operation"}
    deletes = found["raw_log.deletes"]
    assert deletes["code"] == "declaration_changed"
    assert (deletes["identifier"], deletes["severity"]) == ("shop.customers", "high")
    assert (
        "source 'shop.customers' changed its declared raw log deletes"
        in (deletes["detail"])
    )
    assert _declared_findings(repo, "shop.customers")


def test_a_removed_declaration_and_a_restated_one(repo):
    _declare(repo, "{order: [{column: created_at}], key: [id], deletes: none}")
    assert _declared_findings(repo) == []

    _declare(repo, "null")
    [removed] = _declared_findings(repo)
    assert removed["code"] == "declaration_removed"
    assert "the source itself was removed" not in removed["detail"]


def test_a_baseline_from_before_it_was_read_is_unchecked_and_not_an_addition(repo):
    path = repo.root / ".dex" / "snapshot.json"
    baseline = json.loads(path.read_text())
    del baseline["transform_layer"]["source_declarations"]
    path.write_text(json.dumps(baseline))

    rc, payload = repo.dex("maintain", "semantic")
    assert rc == 0
    assert _declared_findings(repo) == []
    assert payload["data"]["declaration_drift"]["unchecked_sources"] == [
        "shop.customers"
    ]
    assert any("declared raw log(s) shop.customers" in w for w in payload["warnings"])


def test_the_baseline_advances_one_source_and_holds_no_value(repo):
    _declare(repo, LOG.replace("created_at", "email"))
    [changed] = _declared_findings(repo)

    rc, payload = repo.dex("maintain", "snapshot", "--finding", changed["finding_id"])
    assert rc == 0, payload
    [part] = payload["data"]["advance"]["advanced"]
    assert (part["kind"], part["name"], part["state"]) == (
        "source",
        "shop.customers",
        "pinned",
    )
    assert _declared_findings(repo) == []
    stored = json.loads((repo.root / ".dex" / "snapshot.json").read_text())
    held = stored["transform_layer"]["source_declarations"]["shop.customers"]
    assert "email" not in json.dumps(held)


def test_a_record_that_starts_to_repeat_has_lost_no_key(repo):
    def lost() -> list[str]:
        rc, payload = repo.dex("maintain", "grain")
        assert rc == 0, payload
        return [
            f["column"]
            for f in payload["data"]["findings"]
            if f["code"] == "key_lost_uniqueness"
            and f["identifier"].endswith(".customers")
        ]

    repo.sql("INSERT INTO customers SELECT * FROM customers WHERE id = 1")
    assert lost() == []
    # One dex cannot read excuses nothing.
    _declare(repo, "{kee: 1}")
    assert "id" in lost()
    # The same data with nothing declared is the finding it always was.
    _declare(repo, "null")
    assert "id" in lost()
