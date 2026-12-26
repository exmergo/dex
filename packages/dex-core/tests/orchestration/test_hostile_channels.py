"""Adversarial checks on the values Dex sends into and reads from Dagster."""

from __future__ import annotations

import json
import os
import re

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.maintain.verify_codes import VerifyCheckCodes
from exmergo_dex_core.orchestration_schedule import ScheduleFileError, load_schedule
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.transform.classify import ArtifactClass, classify_content

from .demo_chain import edit_config, full_mode
from .fixture import build, requires_orchestration
from .harness import (
    FixtureLoadError,
    load_definitions,
    persistent_instance,
    query,
    serve_instance,
)
from .test_diagnosis_sensor import (
    CAST_SENTINEL,
    ROW_SENTINEL,
    SENTINELS,
    TAG_SENTINEL,
    _canary,
    _entries,
    _leaks,
)

pytestmark = [
    requires_orchestration,
    pytest.mark.skipif(os.getenv("DEX_TEST_CHANNELS") == "0", reason="unrelated PR"),
]

MODEL = "modelcanaryzq"
RELATION = f"dex_demo.main.{MODEL}"
COLUMN = "columncanaryzq"
ROW = "rowcanaryzq"
YAML = "yamlcanaryzq"


def _check(value, path=()):
    """Only exact identifiers in the verify schema may cross this boundary."""
    if isinstance(value, dict):
        for key, child in value.items():
            _check(key, (*path, "<key>"))
            _check(child, (*path, key))
    elif isinstance(value, list):
        for child in value:
            _check(child, (*path, "[]"))
    elif isinstance(value, (int, float)):
        assert value != int(ROW_SENTINEL), path
    elif isinstance(value, str):
        for marker in (MODEL, COLUMN, ROW, YAML, *SENTINELS):
            # A numeric marker can also be a substring of a run ID or timestamp.
            if marker == ROW_SENTINEL:
                if not re.search(rf"(?<!\w){marker}(?!\w)", value):
                    continue
            elif marker not in value.lower():
                continue
            if marker == MODEL and path == ("relation",):
                assert value == RELATION, path
                continue
            assert value == marker and path in {
                MODEL: {("model",)},
                COLUMN: {("column",), ("findings", "[]", "columns", "[]")},
            }.get(marker, set()), path


def test_identifiers_are_scoped_to_their_fields():
    _check({"model": MODEL, "column": COLUMN, "findings": [{"columns": [COLUMN]}]})
    _check({"relation": RELATION})
    for bad in [
        {"relation": f"dex_demo.other.{MODEL}"},
        {"relation": f"dex_demo.main.{ROW}"},
        {"data": {"relation": RELATION}},
        {"reason": RELATION},
        {"count": int(ROW_SENTINEL)},
        {"column": MODEL},
        {"model": COLUMN},
        {"reason": COLUMN},
        {"findings": [{"detail": "unknown field " + COLUMN}]},
        {"column": "missing " + COLUMN},
        {"data": {"model": MODEL}},
        {"findings": [{"columns": [ROW]}]},
        {YAML: None},
    ]:
        with pytest.raises(AssertionError):
            _check(bad)


@pytest.mark.parametrize("attach_envelope", [False, True])
def test_check_metadata(tmp_path, monkeypatch, attach_envelope, caplog, capfd):
    import dagster as dg

    fixture = build(tmp_path, "verified")
    models = fixture.dbt_dir / "models"
    (models / f"{MODEL}.sql").write_text(
        f"select '{ROW}' as payload\n", encoding="utf-8"
    )
    (models / f"{MODEL}.yml").write_text(
        f"version: 2\nmodels:\n  - name: {MODEL}\n"
        f"    columns:\n      - name: {COLUMN}\n",
        encoding="utf-8",
    )
    with fixture.defs_yaml.open("a", encoding="utf-8") as stream:
        stream.write(f"\n# {YAML}\n")
    definitions = load_definitions(fixture)
    # Capture the Dex computation separately. The upstream dbt invocation
    # prints model names by design and is outside this boundary.
    verify = DexEngine.verify_codes
    logs = []

    def recording(self, *args, **kwargs):
        capfd.readouterr()
        caplog.clear()
        entries = verify(self, *args, **kwargs)
        captured = capfd.readouterr()
        logs.append(captured.out + captured.err + caplog.text)
        return entries

    monkeypatch.setattr(DexEngine, "verify_codes", recording)
    if attach_envelope:
        shipped = VerifyCheckCodes.metadata

        def leaky(self):
            return {**shipped(self), "envelope": {"data": {"rows": [ROW]}}}

        monkeypatch.setattr(VerifyCheckCodes, "metadata", leaky)
    job = definitions.resolve_implicit_global_asset_job_def()
    with dg.DagsterInstance.ephemeral() as instance:
        run = job.execute_in_process(
            instance=instance,
            asset_selection=[dg.AssetKey(MODEL)],
            tags={"probe": TAG_SENTINEL},
        )
        evaluations = run.get_asset_check_evaluations()
    assert query(fixture, "select payload from main.modelcanaryzq") == [(ROW,)]
    assert evaluations and logs
    _check(logs)
    found = False
    for evaluation in evaluations:
        assert evaluation.asset_key.path == [MODEL]
        _check(evaluation.description)
        _check(evaluation.check_name)
        assert set(evaluation.metadata) == {"dex_verify"}
        entry = evaluation.metadata["dex_verify"].value
        assert entry["model"] == MODEL
        found |= any(f["columns"] == [COLUMN] for f in entry["findings"])
        if attach_envelope:
            with pytest.raises(AssertionError, match="envelope"):
                _check(entry)
        else:
            _check(entry)
            VerifyCheckCodes.model_validate(entry)
    assert found


def test_component_and_schedule_templates(tmp_path):
    fixture = build(tmp_path, "scheduled")
    path = fixture.defs_yaml
    text = path.read_text(encoding="utf-8")
    hostile = text.replace("target: prod", "target: '{{ env." + YAML + " }}'")
    assert YAML in hostile
    result = classify_content(hostile, path=path.relative_to(tmp_path).as_posix())
    assert result.artifact_class == ArtifactClass.EXECUTABLE
    path.write_text(hostile, encoding="utf-8")
    with pytest.raises(FixtureLoadError, match="env_name") as refusal:
        load_definitions(fixture)
    assert YAML not in str(refusal.value)
    schedule = fixture.schedule.read_text(encoding="utf-8")
    assert load_schedule(schedule).entries
    with pytest.raises(ScheduleFileError) as error:
        load_schedule(schedule + "\n# {{ " + YAML + " }}")
    assert YAML not in str(error.value)


def test_maintain_reads_the_failed_run_without_its_values(tmp_path, caplog, capfd):
    home = tmp_path / "home"
    root = tmp_path / "project"
    root.mkdir()
    with persistent_instance(home) as instance:
        canary = _canary(root, caplog, capfd, instance=instance)
        assert CAST_SENTINEL in canary.run_logs
        assert canary.run.dagster_run.tags["dex_canary"] == TAG_SENTINEL
        assert _entries(canary.tick)
        assert not _leaks(canary)
    with serve_instance(home) as served, full_mode():
        edit_config(root, {"instance": {"url": served.url}})
        with DexEngine.from_repo(str(root)) as engine:
            incidents = to_envelope(engine.incidents())
            diagnosis = to_envelope(engine.diagnose())
    assert incidents.status == diagnosis.status == "ok"
    assert incidents.data["sources"]["dagster"]["status"] == "read"
    assert incidents.data["sources"]["dagster"]["runs"] > 0
    assert incidents.data["incidents"]
    for result in (incidents, diagnosis):
        _check(json.loads(result.model_dump_json()))
