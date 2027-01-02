"""maintain snapshot: what the baseline pins, its fallbacks, and its hygiene."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from exmergo_dex_core.maintain.commands import _layer_notes
from exmergo_dex_core.maintain.snapshot import TransformLayer
from exmergo_dex_core.storage import FilesystemStore


def test_snapshot_pins_cache_and_fingerprints_layers(maintain_repo):
    payload = maintain_repo.snapshot()
    data = payload["data"]

    assert data["baseline"]["from"] == "cache"
    assert data["baseline"]["dataset_count"] == 3
    assert data["baseline"]["relationship_count"] >= 1
    assert data["baseline"]["grain_baseline_count"] >= 2
    assert data["transform_layer"]["model_count"] == 1
    assert data["transform_layer"]["source_count"] == 2
    assert data["semantic_layer"]["semantic_model_count"] == 1
    assert data["semantic_layer"]["metric_count"] == 2
    assert "commit .dex/snapshot.json" in data["hint"]

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    identifiers = {d.identifier for d in snap.warehouse.datasets}
    assert identifiers == {
        "warehouse.main.customers",
        "warehouse.main.orders",
        "warehouse.main.stg_orders",
    }

    orders = next(
        d for d in snap.warehouse.datasets if d.identifier.endswith(".orders")
    )
    assert ["order_id"] in orders.candidate_keys
    verified = [r for r in snap.warehouse.relationships if r.verified]
    assert verified and all(r.orphan_fraction == 0.0 for r in verified)

    sources = {s.table for s in snap.transform_layer.sources}
    assert sources == {"customers", "orders"}
    assert "stg_orders" in snap.transform_layer.models
    assert "models/staging/stg_orders.sql" in snap.transform_layer.files

    model = snap.semantic_layer.semantic_models[0]
    assert model.model_ref == "stg_orders"
    assert model.categorical_dimensions == {"status": "status"}
    assert model.entities == {"order_id": "order_id"}
    assert model.measures == {"order_amount": "amount", "order_count": "order_id"}
    assert snap.transform_layer.model_sources == {"stg_orders": ["main.orders"]}
    revenue = next(m for m in snap.semantic_layer.metrics if m.name == "revenue")
    assert revenue.input_measures == ["order_amount"]


def test_project_only_snapshot_carries_warehouse_forward_without_an_adapter(
    maintain_repo, monkeypatch
):
    """A project refactor must not turn a project fingerprint refresh into a scan.

    The adapter is deliberately made unusable after the initial baseline.  The
    command still has to record the moved model file while preserving warehouse
    evidence, including its original cache capture time.
    """

    from exmergo_dex_core.engine import DexEngine

    maintain_repo.snapshot()
    store = FilesystemStore(maintain_repo.root)
    before = store.load_snapshot()
    before_warehouse = before.warehouse.model_dump(mode="json")
    before_cache_updated_at = before.cache_updated_at
    before_warehouse_from = before.warehouse_from

    moved = maintain_repo.root / "models" / "reorganized"
    moved.mkdir()
    (maintain_repo.root / "models" / "staging" / "stg_orders.sql").rename(
        moved / "stg_orders.sql"
    )
    project = maintain_repo.root / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8").replace(
            "name: maintain_test", "name: refactored_project"
        ),
        encoding="utf-8",
    )

    def no_adapter(*_args, **_kwargs):
        pytest.fail("--project-only must not open a warehouse adapter")

    from exmergo_dex_core import cli

    monkeypatch.setattr(DexEngine, "_adapter", no_adapter)
    monkeypatch.setattr(
        cli,
        "ensure_dialect_available",
        lambda: pytest.fail("--project-only must not load a warehouse dialect"),
    )
    rc, payload = maintain_repo.dex("maintain", "snapshot", "--project-only")

    assert rc == 0 and payload["status"] == "ok", payload
    assert payload["cost"]["paradigm"] == "free_local"
    assert payload["cost"]["estimate"] is None
    assert any("carried forward" in warning for warning in payload["warnings"])
    after = store.load_snapshot()
    assert after.warehouse.model_dump(mode="json") == before_warehouse
    assert after.cache_updated_at == before_cache_updated_at
    assert after.warehouse_from == before_warehouse_from
    assert "models/reorganized/stg_orders.sql" in after.transform_layer.files


def test_project_only_snapshot_rejects_warehouse_target_options(maintain_repo):
    """A warehouse target would make a connection-free refresh ambiguous."""

    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex(
        "maintain",
        "snapshot",
        "--project-only",
        "--path",
        str(maintain_repo.db_path),
    )

    assert rc == 1
    assert payload["reason"] == "request"
    assert "--project-only" in " ".join(payload["errors"])


def test_project_only_snapshot_leaves_an_unchanged_warehouse_drift_free(maintain_repo):
    """Refreshing only project fingerprints does not manufacture warehouse drift."""

    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex("maintain", "snapshot", "--project-only")
    assert rc == 0 and payload["status"] == "ok", payload

    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    for axis in ("schema", "volume", "grain"):
        assert payload["data"]["axes"][axis]["finding_count"] == 0


def test_layer_notes_are_collected_from_every_side_and_deduplicated():
    """Both layers a command read, baseline and current, with repeats folded.

    Both sides are collected because the two provenance payloads read different
    ones: `dangling_source` compares against the baseline's declared sources
    while `definition_changed` reads the current project. In practice the same
    format produces both and says the same thing, so the repeat has to collapse
    or every warning list carries it twice.
    """

    shared = "sources are declared in configuration"
    baseline = TransformLayer(notes=[shared])
    current = TransformLayer(notes=[shared, "no file hashes: there are no files"])

    assert _layer_notes(baseline, current, None) == [
        shared,
        "no file hashes: there are no files",
    ]


def test_a_baseline_layer_note_surfaces_on_every_detection_run(maintain_repo):
    """A note pinned into the baseline is reported by `check`, not only at pin time.

    The baseline is what bounds what the schema axis can compare, and a host
    re-runs detection far more often than it re-pins. A note that surfaced only
    when the snapshot was taken would explain the limits of a run nobody was
    reading and stay silent on the ones they were.
    """

    maintain_repo.snapshot()
    store = FilesystemStore(maintain_repo.root)
    snap = store.load_snapshot()
    snap.transform_layer.notes = ["the transform layer is reduced from an asset graph"]
    snap.semantic_layer.notes = ["metrics are Python objects, so none names a file"]
    store.save_snapshot(snap)

    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    assert "the transform layer is reduced from an asset graph" in payload["warnings"]
    assert "metrics are Python objects, so none names a file" in payload["warnings"]


def test_snapshot_without_cache_is_metadata_only(dex, tmp_path: Path):
    duckdb = pytest.importorskip("duckdb")
    root = tmp_path / "bare"
    root.mkdir()
    db_path = root / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE items (id INTEGER, label VARCHAR)")
    conn.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b')")
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )

    rc, payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["baseline"]["from"] == "metadata"
    assert payload["data"]["transform_layer"] is None
    warnings = " ".join(payload["warnings"])
    assert "metadata-only" in warnings
    assert "no dbt project" in warnings

    snap = FilesystemStore(root).load_snapshot()
    assert snap.warehouse_from == "metadata"
    items = snap.warehouse.datasets[0]
    assert items.row_count == 2
    assert {c.name for c in items.columns} == {"id", "label"}
    # Metadata-only means no uniqueness verdicts: nothing for grain to lean on.
    assert items.candidate_keys == []


def test_snapshot_recaptures_on_connector_mismatch(maintain_repo):
    store = FilesystemStore(maintain_repo.root)
    cache = store.load_cache()
    cache.provenance.connector = "bigquery"
    store.save_cache(cache)

    payload = maintain_repo.snapshot()
    assert payload["data"]["baseline"]["from"] == "metadata"
    assert any("bigquery" in w for w in payload["warnings"])


def test_snapshot_file_carries_no_string_values(maintain_repo):
    maintain_repo.snapshot()
    raw = (maintain_repo.root / ".dex" / "snapshot.json").read_text(encoding="utf-8")
    # No customer value may land in the baseline: string min/max are suppressed
    # at profile time and the snapshot pins profiles, never rows.
    assert "example.com" not in raw
    assert "name_" not in raw

    snap = json.loads(raw)
    for dataset in snap["warehouse"]["datasets"]:
        for column in dataset["columns"]:
            if "VARCHAR" in column["data_type"].upper():
                assert column["min_value"] is None
                assert column["max_value"] is None


def test_the_snapshot_hint_only_promises_git_when_the_baseline_is_a_file(
    tmp_path: Path,
):
    """The hint is advice about where the baseline landed, so it has to follow the
    backend.

    Telling a host whose snapshot is a row or a document to commit
    `.dex/snapshot.json` names a file it does not have. The half that holds
    everywhere, re-pinning after a known-good build, is what a backend dex does
    not ship should get; `snapshot_path` carries the real location either way.
    The filesystem half is asserted by the first test in this file.
    """

    import argparse

    from exmergo_dex_core import DexConfig, DexEngine, MemoryStore
    from exmergo_dex_core.maintain.commands import cmd_snapshot

    duckdb = pytest.importorskip("duckdb")
    db_path = tmp_path / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE items (id INTEGER)")
    conn.close()

    with DexEngine(
        connector="duckdb",
        path=str(db_path),
        config=DexConfig(connector="duckdb"),
        store=MemoryStore(),
    ) as engine:
        envelope = cmd_snapshot(argparse.Namespace(), engine)

    hint = envelope.data["hint"]
    assert "commit" not in hint
    assert ".dex/snapshot.json" not in hint
    assert "re-run `maintain snapshot`" in hint
    # And the location is still reported, just not as a path anyone can commit.
    assert envelope.data["snapshot_path"] == "memory:snapshot"


# --- a present baseline is not a valid one ---------------------------------------
#
# `snapshot` pinned the cache on a presence test (`cache is not None and
# bool(cache.datasets)`) where a validity test was needed. Three ways a present
# cache can be invalid: too thin (partially profiled), too old, and full of
# ghosts (fixed separately). The first two are pinned here, at the moment the
# baseline is written, because `maintain snapshot` is the command a host wires to
# "accept current state" and both make that accept silently partial.


def test_a_thin_cache_is_pinned_but_says_so(maintain_repo):
    """Past the rank cutoff most of a cache has no column detail, and pinning it
    used to report a healthy object count and nothing else."""

    maintain_repo.dex("explore", "map")
    stripped = maintain_repo.strip_column_detail(".customers", ".stg_orders")

    payload = maintain_repo.snapshot()
    baseline = payload["data"]["baseline"]
    # Still pinned: a thin baseline is better than none, and refusing here would
    # break the ordinary large-warehouse flow.
    assert baseline["dataset_count"] == 3
    # The coverage is now visible structurally, not only in prose, so a host
    # automating the accept can gate on it.
    assert baseline["column_detail_count"] == 1
    thin = [w for w in payload["warnings"] if "without column detail" in w]
    assert len(thin) == 1
    assert "explore map --full" in thin[0]
    for identifier in stripped:
        assert identifier in thin[0]


def test_a_fully_profiled_cache_pins_without_a_coverage_warning(maintain_repo):
    payload = maintain_repo.snapshot()
    assert payload["data"]["baseline"]["column_detail_count"] == 3
    assert not [w for w in payload["warnings"] if "without column detail" in w]


def test_pinning_an_aging_cache_says_the_accept_is_partial(maintain_repo):
    """The reported case: a baseline written at 16:21Z from an 02:00Z cache.

    Anything created since the capture is absent from the baseline and will
    report as drift, which is the opposite of what the operator just asked for.
    """

    maintain_repo.backdate_cache("2020-01-01T02:00:00+00:00")
    payload = maintain_repo.snapshot()
    aged = [w for w in payload["warnings"] if "captured" in w and "freshness" in w]
    assert len(aged) == 1
    assert "2020-01-01T02:00:00+00:00" in aged[0]
    assert "explore map" in aged[0]


def test_a_metadata_baseline_makes_no_cache_age_claim(dex, tmp_path: Path):
    """No cache was pinned, so there is no capture time to be stale."""

    root = tmp_path / "bare"
    (root / ".dex").mkdir(parents=True)
    db = root / "warehouse.duckdb"
    duckdb = pytest.importorskip("duckdb")
    conn = duckdb.connect(str(db))
    conn.execute("CREATE TABLE t (id INTEGER)")
    conn.close()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db}\n", encoding="utf-8"
    )

    _rc, payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert payload["data"]["baseline"]["from"] == "metadata"
    # A metadata capture reads live columns, so it is thin in grain terms but not
    # in column terms, and neither the coverage nor the age warning applies.
    assert payload["data"]["baseline"]["column_detail_count"] == 1
    assert not [w for w in payload["warnings"] if "without column detail" in w]
    assert not [w for w in payload["warnings"] if "freshness" in w]


# --- schema_version: written since v1, read by nothing until now (#243) ------


#: Every `maintain` entry point that measures against the baseline, which is
#: exactly the set of `load_snapshot()` call sites `_require_baseline` replaced.
#:
#: Parametrized rather than asserted once on `check`, because the consolidation
#: is the change: a refusal arm that runs on one command proves the helper and
#: says nothing about whether the other five reach it. Reverting five of the six
#: back to the original three lines left the entire suite green, so this is the
#: coverage that makes that mutation red.
BASELINE_READERS = ("check", "schema", "volume", "grain", "semantic", "reconcile")


def _rewrite_baseline(root: Path, **changes) -> None:
    """Edit the stored baseline in place, the way a bad migration or a hand-edit
    would. Goes through the file rather than the model so the document can hold
    a shape the model would refuse to construct."""

    path = root / ".dex" / "snapshot.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc.update(changes)
    path.write_text(json.dumps(doc), encoding="utf-8")


@pytest.mark.parametrize("subcommand", BASELINE_READERS)
def test_a_baseline_from_an_unknown_schema_version_is_refused(
    maintain_repo, subcommand
):
    """The gap this closes: the field was stamped on every write and read by
    nothing, so a document from a schema this engine does not understand was
    handed to the detectors as though it were current. That failure is the bad
    kind, because it is not an error: it is a drift report measured against a
    shape the engine misread."""

    maintain_repo.snapshot()
    _rewrite_baseline(maintain_repo.root, schema_version=99)

    code, payload = maintain_repo.dex("maintain", subcommand)

    assert code != 0
    assert payload["reason"] == "prerequisite", (
        "an unreadable baseline is a prerequisite failure: the call is well formed "
        "and a named command fixes it"
    )
    message = " ".join(payload["errors"])
    assert "99" in message and "maintain snapshot" in message


@pytest.mark.parametrize("subcommand", BASELINE_READERS)
def test_a_corrupt_baseline_is_a_prerequisite_not_a_bad_request(
    maintain_repo, subcommand
):
    """`ValidationError` subclasses `ValueError`, so a corrupt baseline reached
    the CLI catch-all and was classified as a REQUEST error. That tells an
    operator they typed something wrong when the fix is `maintain snapshot`, and
    it is the retry-versus-stop distinction `PrerequisiteError` exists to carry."""

    maintain_repo.snapshot()
    _rewrite_baseline(maintain_repo.root, warehouse="not an object")

    code, payload = maintain_repo.dex("maintain", subcommand)

    assert code != 0
    assert payload["reason"] == "prerequisite", (
        "a corrupt baseline must not report as a bad request"
    )
    message = " ".join(payload["errors"])
    assert "could not be read" in message and "maintain snapshot" in message


@pytest.mark.parametrize("subcommand", BASELINE_READERS)
def test_an_absent_baseline_still_reads_as_absent(maintain_repo, subcommand):
    """The arm that keeps the two states apart. Both remediate the same way, so
    a single error would have been defensible, and would have thrown away the
    difference between "you never took a baseline" and "yours is unreadable".
    Only the second suggests something went wrong."""

    (maintain_repo.root / ".dex" / "snapshot.json").unlink(missing_ok=True)

    code, payload = maintain_repo.dex("maintain", subcommand)

    assert code != 0
    assert payload["reason"] == "prerequisite"
    message = " ".join(payload["errors"])
    assert "no drift baseline yet" in message
    assert "could not be read" not in message


@pytest.mark.parametrize("subcommand", BASELINE_READERS)
def test_a_current_baseline_is_not_refused(maintain_repo, subcommand):
    """The quiet arm. Without it, the three assertions above are equally
    consistent with every baseline being refused, on every command."""

    maintain_repo.snapshot()
    # `reconcile` needs a drift report as well as a baseline, so give every
    # command the state it needs: this arm is about what does NOT refuse.
    maintain_repo.dex("maintain", "check")

    code, payload = maintain_repo.dex("maintain", subcommand)

    assert code == 0, payload.get("errors")
    assert payload["reason"] is None


def test_a_baseline_newer_than_the_engine_does_not_advise_overwriting_it(
    maintain_repo,
):
    """Older and newer are opposite situations and the first move differs.

    dex tells operators to commit `.dex/snapshot.json` like a lockfile, so a
    baseline newer than the engine reading it is usually a colleague on a newer
    dex rather than a broken file. Advising `maintain snapshot` first would
    resolve it by overwriting their baseline with one they cannot read, so the
    newer arm names upgrading first and says what the overwrite costs."""

    maintain_repo.snapshot()
    _rewrite_baseline(maintain_repo.root, schema_version=99)

    _, payload = maintain_repo.dex("maintain", "check")
    message = " ".join(payload["errors"])

    assert "upgrade dex" in message
    assert message.index("upgrade dex") < message.index("maintain snapshot"), (
        "the newer arm has to lead with upgrading; naming `maintain snapshot` "
        "first is what sends an operator to overwrite a shared baseline"
    )


def test_replacing_a_baseline_is_not_advertised_as_free(maintain_repo):
    """`maintain snapshot` costs nothing and cannot really fail, which is what
    makes "just re-snapshot" sound costless. The cost is that a replacement pins
    current state as known-good, so drift accumulated since the last readable
    baseline is absorbed and never reported on any axis. An operator deciding
    whether to investigate first has to be told that before they run it."""

    maintain_repo.snapshot()
    _rewrite_baseline(maintain_repo.root, schema_version=99)
    _, version_payload = maintain_repo.dex("maintain", "check")

    maintain_repo.snapshot()
    _rewrite_baseline(maintain_repo.root, warehouse="not an object")
    _, corrupt_payload = maintain_repo.dex("maintain", "check")

    for payload in (version_payload, corrupt_payload):
        message = " ".join(payload["errors"])
        assert "will not be reported" in message, message
        assert "loses no other state" not in message, (
            "the claim this replaced: true about other documents, and wrong "
            "about the only thing a baseline is for"
        )


def test_the_two_unreadable_states_are_told_apart_without_reading_prose():
    """The public commitment. `BaselineUnreadableError` covers two operational
    events (a deployment that rolled forward or back, and an integrity problem),
    and a host that pages on one and not the other would otherwise have to match
    on the message. Prose is not an interface anyone owes stability on."""

    from exmergo_dex_core import BaselineUnreadableError

    versioned = BaselineUnreadableError("...", schema_version=99)
    unparseable = BaselineUnreadableError("...")

    assert versioned.schema_version == 99
    assert unparseable.schema_version is None


def test_snapshot_project_only_reports_carried_forward(maintain_repo):
    """--project-only reports data.baseline.carried_forward: true;
    full reports false.
    """
    full_payload = maintain_repo.snapshot()
    assert full_payload["status"] == "ok"
    assert full_payload["data"]["baseline"]["carried_forward"] is False

    rc, project_only_payload = maintain_repo.dex(
        "maintain", "snapshot", "--project-only"
    )
    assert rc == 0 and project_only_payload["status"] == "ok"
    assert project_only_payload["data"]["baseline"]["carried_forward"] is True


# --- replacing a baseline from another semantic vendor (#535) ----------------


def _rewrite_semantic_layer(root: Path, **changes) -> None:
    path = root / ".dex" / "snapshot.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc["semantic_layer"].update(changes)
    path.write_text(json.dumps(doc), encoding="utf-8")


def test_snapshot_warns_when_replacing_a_different_semantic_vendor(maintain_repo):
    """Replacing a baseline written under another vendor must warn by name (#535)."""

    maintain_repo.snapshot()
    _rewrite_semantic_layer(maintain_repo.root, vendor="ossie")

    payload = maintain_repo.snapshot()
    vendor_warnings = [w for w in payload["warnings"] if "semantic layer" in w]
    assert len(vendor_warnings) == 1
    assert "'ossie'" in vendor_warnings[0]
    assert "'dbt'" in vendor_warnings[0]

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert snap.semantic_layer.vendor == "dbt"

    # Re-pinning under the same vendor emits no replacement warning.
    second = maintain_repo.snapshot()
    assert not [w for w in second["warnings"] if "semantic layer" in w]


def test_snapshot_warns_once_when_replacing_a_legacy_baseline_without_vendor(
    maintain_repo,
):
    """A pre-vendor baseline is treated as unknown and reported once on overwrite."""

    maintain_repo.snapshot()
    _rewrite_semantic_layer(maintain_repo.root, vendor=None)

    payload = maintain_repo.snapshot()
    vendor_warnings = [w for w in payload["warnings"] if "semantic layer" in w]
    assert len(vendor_warnings) == 1
    assert "no vendor" in vendor_warnings[0]
    assert "'dbt'" in vendor_warnings[0]

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert snap.semantic_layer.vendor == "dbt"

    second = maintain_repo.snapshot()
    assert not [w for w in second["warnings"] if "semantic layer" in w]


def test_snapshot_does_not_warn_for_empty_vendorless_semantic_layer(maintain_repo):
    """An unreadable empty semantic layer recorded no vendor and no definitions."""

    maintain_repo.snapshot()
    _rewrite_baseline(
        maintain_repo.root,
        semantic_layer={"notes": ["semantic definitions could not be read"]},
    )

    payload = maintain_repo.snapshot()
    assert not [w for w in payload["warnings"] if "semantic layer" in w]


def test_project_only_snapshot_warns_on_semantic_vendor_mismatch(maintain_repo):
    """--project-only also replaces the semantic layer and must warn on mismatch."""

    maintain_repo.snapshot()
    _rewrite_semantic_layer(maintain_repo.root, vendor="cube")

    rc, payload = maintain_repo.dex("maintain", "snapshot", "--project-only")
    assert rc == 0 and payload["status"] == "ok"
    vendor_warnings = [w for w in payload["warnings"] if "semantic layer" in w]
    assert len(vendor_warnings) == 1
    assert "'cube'" in vendor_warnings[0]
    assert "'dbt'" in vendor_warnings[0]


def test_snapshot_does_not_warn_when_the_other_vendor_held_nothing(maintain_repo):
    """A vendor with no definitions loses nothing when another one replaces it."""

    maintain_repo.snapshot()
    _rewrite_semantic_layer(
        maintain_repo.root, vendor="ossie", semantic_models=[], metrics=[]
    )

    payload = maintain_repo.snapshot()
    assert not [w for w in payload["warnings"] if "semantic layer" in w]


def test_snapshot_warns_when_the_new_layer_records_no_vendor(
    maintain_repo, monkeypatch
):
    """Without the new vendor's package its layer is empty, so the baseline is lost."""

    maintain_repo.snapshot()
    config = maintain_repo.root / ".dex" / "config.yml"
    config.write_text(
        config.read_text(encoding="utf-8")
        + "semantic:\n  vendor: ossie\n  ossie:\n    files: [commerce.ossie.yaml]\n",
        encoding="utf-8",
    )
    (maintain_repo.root / "commerce.ossie.yaml").write_text("{}", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "jsonschema", None)  # the extra is missing

    payload = maintain_repo.snapshot()
    [warning] = [w for w in payload["warnings"] if "previous baseline" in w]
    assert "'dbt'" in warning and "no vendor" in warning


def test_snapshot_warns_when_the_new_snapshot_has_no_semantic_layer(maintain_repo):
    """With no dbt project found, no semantic layer is read, so the baseline is lost."""

    maintain_repo.snapshot()
    for project in list(maintain_repo.root.rglob("dbt_project.yml")):
        project.rename(project.with_name("moved.txt"))

    payload = maintain_repo.snapshot()
    [warning] = [w for w in payload["warnings"] if "previous baseline" in w]
    assert "'dbt'" in warning and "no semantic layer" in warning


def test_snapshot_warns_when_neither_layer_records_a_vendor(maintain_repo, monkeypatch):
    """Two unknown vendors are not a match: the old definitions are still lost."""

    maintain_repo.snapshot()
    _rewrite_semantic_layer(maintain_repo.root, vendor=None)
    config = maintain_repo.root / ".dex" / "config.yml"
    config.write_text(
        config.read_text(encoding="utf-8")
        + "semantic:\n  vendor: ossie\n  ossie:\n    files: [commerce.ossie.yaml]\n",
        encoding="utf-8",
    )
    (maintain_repo.root / "commerce.ossie.yaml").write_text("{}", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "jsonschema", None)  # the extra is missing

    payload = maintain_repo.snapshot()
    [warning] = [w for w in payload["warnings"] if "previous baseline" in w]
    assert "(unknown)" in warning and "records no vendor" in warning
