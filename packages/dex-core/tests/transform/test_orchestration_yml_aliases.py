"""An orchestration_yml edit never writes into a folder or file a disk reads as
the same name under another spelling (#1942).

A disk that ignores case opens ``Y`` as the ``y`` it holds, and one that
ignores Unicode normalisation opens a composed accent as the decomposed one it
holds. ``Path.resolve()`` spells the result as it is on disk on Windows only,
so on macOS and on a casefolded Linux folder only the folder's own listing
tells the two names apart. Each case is a pair: a spelling built to alias an
existing part, which must be refused where the disk aliases it, and the exact
spelling, which must plan on every disk.

Which arm each test reaches depends on the disk under ``tmp_path``, probed at
run time rather than assumed from the platform:

- Windows (NTFS): ignores case, keeps normalisation apart. The case rows take
  the refusing arm, the normalisation row (H9) the distinct-name arm.
- macOS (APFS, the default volume): ignores case and normalisation. Every row
  takes the refusing arm; this is the run the issue's defect reproduces on.
- Linux (ext4, as CI runs it): keeps both apart. Every row takes the
  distinct-name arm (H10).
- Linux in a casefolded folder (ext4 with ``casefold``, ``chattr +F``):
  ignores case and normalisation, and ``resolve()`` keeps the requested
  spelling, as on macOS. Every row takes the refusing arm.

``test_a_disk_that_aliases_and_keeps_the_spelling_is_refused`` simulates that
last disk on any runner, so CI's Linux jobs reach the refusing branch too; its
real-disk twins are the rows above, on macOS.
"""

from __future__ import annotations

import os
import unicodedata
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.transform.orchestration_edits import (
    OrchestrationSurface,
    admit_orchestration_edit,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

ORCH = "orchestration"
DEFS = f"{ORCH}/src/x/defs/y/defs.yaml"
ALIAS = f"{ORCH}/src/x/defs/Y/defs.yaml"
SCHEDULE = f"{ORCH}/dex_schedule.yml"

DEX_DEFS = """\
type: exmergo_dex_core.dagster.DexDbtProjectComponent
attributes:
  project: "{{ context.project_root }}/../analytics"
"""
ORIGINAL = DEX_DEFS.replace("analytics", "original")

SCHEDULE_TEXT = """\
version: 1
entries:
  - model: stg_customers
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
"""

#: A folder named with an accent, decomposed (NFD) and composed (NFC).
NFD = unicodedata.normalize("NFD", "café")
NFC = unicodedata.normalize("NFC", "café")
assert NFD != NFC


def _ignores_case(folder: Path) -> bool:
    probe = folder / "CaseProbe"
    probe.mkdir()
    try:
        return (folder / "caseprobe").exists()
    finally:
        probe.rmdir()


def _ignores_normalisation(folder: Path) -> bool:
    probe = folder / unicodedata.normalize("NFD", "probeé")
    probe.mkdir()
    try:
        return (folder / unicodedata.normalize("NFC", "probeé")).exists()
    finally:
        probe.rmdir()


def _edit(path: str, content: str | None = DEX_DEFS) -> PlanEdit:
    return PlanEdit(
        path=path,
        new_content=content,
        op=EditOp.UPSERT,
        kind=EditKind.ORCHESTRATION_YML,
    )


def _content(path: str) -> str:
    return SCHEDULE_TEXT if path.endswith("dex_schedule.yml") else DEX_DEFS


# --- H1-H4, H7, H8: a part below the orchestration root -----------------------------
# Each row: the folders and files on disk under the repository root, then the
# path the edit writes. `alias` holds a part the edit spells otherwise than
# the disk; `exact` holds the same part spelled as the edit spells it.

Layout = Callable[[Path], None]


def _folders(*paths: str) -> Layout:
    def make(root: Path) -> None:
        for path in paths:
            (root / path).mkdir(parents=True)

    return make


def _file(path: str) -> Layout:
    def make(root: Path) -> None:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(ORIGINAL, encoding="utf-8")

    return make


BELOW_ROOT = {
    # H1, the issue: `y` exists, the edit writes `Y`.
    "H1_leaf_folder": (_folders(f"{ORCH}/src/x/defs/y"), ALIAS, "Y"),
    # H2: the package folder `x` exists, the edit writes `X`.
    "H2_package_folder": (
        _folders(f"{ORCH}/src/x/defs/y"),
        f"{ORCH}/src/X/defs/y/defs.yaml",
        "X",
    ),
    # H3 and H4: `src` and `defs` are fixed by the shape rule, so the edit
    # always spells them in lower case; the alias is the disk's `Src` and
    # `Defs`. An edit spelling them otherwise is refused by shape on every
    # disk (test_an_edit_spelling_a_fixed_folder_otherwise_is_refused_by_shape).
    "H3_src_folder": (_folders(f"{ORCH}/Src/x/defs/y"), DEFS, "src"),
    "H4_defs_folder": (_folders(f"{ORCH}/src/x/Defs/y"), DEFS, "defs"),
    # H7: the file itself, `Defs.yaml` on disk where the edit writes `defs.yaml`.
    "H7_defs_yaml_file": (_file(f"{ORCH}/src/x/defs/y/Defs.yaml"), DEFS, "defs.yaml"),
    # H8: the schedule, `Dex_Schedule.yml` on disk.
    "H8_schedule_file": (
        _file(f"{ORCH}/Dex_Schedule.yml"),
        SCHEDULE,
        "dex_schedule.yml",
    ),
}

#: Each row's exact twin: the same part on disk, spelled as the edit spells it.
EXACT = {
    "H1_leaf_folder": (_folders(f"{ORCH}/src/x/defs/y"), DEFS),
    "H2_package_folder": (
        _folders(f"{ORCH}/src/x/defs/y"),
        f"{ORCH}/src/x/defs/y/defs.yaml",
    ),
    "H3_src_folder": (_folders(f"{ORCH}/src/x/defs/y"), DEFS),
    "H4_defs_folder": (_folders(f"{ORCH}/src/x/defs/y"), DEFS),
    "H7_defs_yaml_file": (_file(DEFS), DEFS),
    "H8_schedule_file": (_file(SCHEDULE), SCHEDULE),
}


@pytest.mark.parametrize("case", sorted(BELOW_ROOT))
def test_a_part_spelled_otherwise_than_on_disk_is_refused_where_the_disk_aliases_it(
    tmp_path, case
):
    """Refusing arm: Windows, macOS, a casefolded Linux folder. Distinct-name
    arm (H10): Linux as CI runs it, where the edit's spelling is a folder or
    file of its own, and the one on disk is untouched."""

    layout, path, part = BELOW_ROOT[case]
    layout(tmp_path)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    if _ignores_case(tmp_path):
        with pytest.raises(PlanError, match="spelled in another case than on disk"):
            admit_orchestration_edit(_edit(path, _content(path)), surface)
        with pytest.raises(PlanError, match=f"names '{part}'"):
            surface.contained(path)
    else:
        assert surface.contained(path) == tmp_path / path
        admit_orchestration_edit(_edit(path, _content(path)), surface)


@pytest.mark.parametrize("case", sorted(EXACT))
def test_the_same_part_spelled_as_on_disk_is_admitted(tmp_path, case):
    """Every disk."""

    layout, path = EXACT[case]
    layout(tmp_path)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    assert surface.contained(path) == tmp_path / path
    admit_orchestration_edit(_edit(path, _content(path)), surface)


@pytest.mark.parametrize(
    "path", [f"{ORCH}/Src/x/defs/y/defs.yaml", f"{ORCH}/src/x/Defs/y/defs.yaml"]
)
def test_an_edit_spelling_a_fixed_folder_otherwise_is_refused_by_shape(tmp_path, path):
    """H3 and H4 read the other way round: refused by the shape rule on every
    disk, whatever is on it."""

    _folders(f"{ORCH}/src/x/defs/y")(tmp_path)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    with pytest.raises(PlanError, match="not a file an orchestration_yml edit writes"):
        surface.contained(path)


# --- H5, H6, H9: the orchestration root itself --------------------------------------
# Each row: the folder on disk, the orchestration.path the config names.

ROOTS = {
    # H5: the root in another case.
    "H5_root": ("Orchestration", ORCH, "case"),
    # H6: a nested root whose upper folder is in another case.
    "H6_nested_root": (f"Ops/{ORCH}", f"ops/{ORCH}", "case"),
    # H9: the root composed where the disk holds it decomposed.
    "H9_root_normalisation": (NFD, NFC, "normalisation"),
}


def _aliases(folder: Path, kind: str) -> bool:
    return _ignores_case(folder) if kind == "case" else _ignores_normalisation(folder)


@pytest.mark.parametrize("case", sorted(ROOTS))
def test_an_orchestration_root_spelled_otherwise_than_on_disk_is_refused(
    tmp_path, case
):
    """Refusing arm: macOS and a casefolded Linux folder for every row,
    Windows for H5 and H6. Distinct-name arm: Linux as CI runs it for every
    row, Windows for H9 (NTFS keeps the two normalisations apart)."""

    on_disk, configured, kind = ROOTS[case]
    (tmp_path / on_disk).mkdir(parents=True)
    surface = OrchestrationSurface(repo_root=tmp_path, path=configured)
    schedule = f"{configured}/dex_schedule.yml"
    if _aliases(tmp_path, kind):
        with pytest.raises(PlanError, match=r"^orchestration\.path .*another case"):
            surface.contained(schedule)
    else:
        assert surface.contained(schedule) == tmp_path / schedule


@pytest.mark.parametrize("case", sorted(ROOTS))
def test_an_orchestration_root_spelled_as_on_disk_is_admitted(tmp_path, case):
    """Every disk."""

    on_disk, _configured, _kind = ROOTS[case]
    (tmp_path / on_disk).mkdir(parents=True)
    surface = OrchestrationSurface(repo_root=tmp_path, path=on_disk)
    schedule = f"{on_disk}/dex_schedule.yml"
    assert surface.contained(schedule) == tmp_path / schedule
    admit_orchestration_edit(_edit(schedule, SCHEDULE_TEXT), surface)


# --- the same disk, simulated ---------------------------------------------------------


def _fold(name: str) -> str:
    return unicodedata.normalize("NFD", name).casefold()


@pytest.mark.parametrize(
    ("on_disk", "path", "refusal"),
    [
        (f"{ORCH}/src/x/defs/y", ALIAS, f"^'{ALIAS}' names 'Y', which the disk opens"),
        ("Orchestration", SCHEDULE, r"^orchestration\.path \('orchestration'\) names"),
        (f"{ORCH}/src/x/defs/y/Defs.yaml", DEFS, f"^'{DEFS}' names 'defs.yaml'"),
    ],
    ids=["leaf_folder", "root", "file"],
)
def test_a_disk_that_aliases_and_keeps_the_spelling_is_refused(
    tmp_path, monkeypatch, on_disk, path, refusal
):
    """Every runner: the disk macOS and a casefolded Linux folder have, which
    opens another spelling of a name as the entry it holds and leaves
    ``resolve()`` spelling it as requested. Simulated where the lookup asks
    whether a name is there; the real-disk twins are the rows above, on
    macOS."""

    target = tmp_path / on_disk
    if target.suffix:
        target.parent.mkdir(parents=True)
        target.write_text(ORIGINAL, encoding="utf-8")
    else:
        target.mkdir(parents=True)
    real = os.path.lexists

    def lexists(candidate) -> bool:
        candidate = Path(candidate)
        if real(candidate):
            return True
        try:
            listed = [entry.name for entry in candidate.parent.iterdir()]
        except OSError:
            return False
        return any(_fold(name) == _fold(candidate.name) for name in listed)

    monkeypatch.setattr(os.path, "lexists", lexists)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    with pytest.raises(PlanError, match="spelled in another case than on disk"):
        surface.contained(path)
    with pytest.raises(PlanError, match=refusal):
        surface.contained(path)
    if target.is_file():
        assert target.read_text(encoding="utf-8") == ORIGINAL


# --- H10, H11: plan and apply through the engine ------------------------------------


def _config(repo: Path) -> None:
    document = {
        "connector": "duckdb",
        "duckdb": {"path": "dev.duckdb"},
        "dbt_project_dir": "analytics",
        "orchestration": {"vendor": "dagster", "path": ORCH},
    }
    (repo / ".dex").mkdir(exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )


@pytest.fixture(autouse=True)
def _no_load_check(monkeypatch):
    """No load check: these repositories hold no Dagster project, and what
    they test is where an edit writes (tests/transform/test_plan_load_check.py
    tests the load)."""

    from exmergo_dex_core.transform import orchestration_load_check

    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )


@pytest.fixture
def repo(dbt_project_dir: Path) -> Path:
    root = dbt_project_dir.parent
    _config(root)
    (root / ORCH).mkdir()
    return root


def _plan(root: Path, path: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("orchestration", edits=[_edit(path)])


def _apply(root: Path, plan_id: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.apply(plan_id)


def _existing(repo: Path) -> Path:
    original = repo / DEFS
    original.parent.mkdir(parents=True)
    original.write_text(ORIGINAL, encoding="utf-8")
    return original


def test_a_plan_writing_another_spelling_of_an_existing_folder(repo):
    """H10 and the plan half of H11. Refusing arm (Windows, macOS, a
    casefolded Linux folder): the plan is refused and ``y/defs.yaml`` keeps
    its bytes. Distinct-name arm (Linux as CI runs it): ``Y`` is a folder of
    its own, the plan applies there, and ``y/defs.yaml`` keeps its bytes."""

    original = _existing(repo)
    before = original.read_bytes()
    if _ignores_case(repo):
        with pytest.raises(PlanError, match="spelled in another case than on disk"):
            _plan(repo, ALIAS)
    else:
        planned = _plan(repo, ALIAS)
        assert _apply(repo, planned.plan_id).written == [ALIAS]
        assert (repo / ALIAS).read_text(encoding="utf-8") == DEX_DEFS
    assert original.read_bytes() == before


def test_an_apply_after_the_folder_appeared_in_another_spelling(repo):
    """The apply half of H11: planned while nothing was at ``y``, applied
    after ``y/defs.yaml`` appeared. Refusing arm (Windows, macOS, a casefolded
    Linux folder): apply is refused and ``y/defs.yaml`` keeps its bytes.
    Distinct-name arm (Linux as CI runs it): it writes ``Y/defs.yaml``."""

    planned = _plan(repo, ALIAS)
    original = _existing(repo)
    before = original.read_bytes()
    if _ignores_case(repo):
        with pytest.raises(PlanError, match="spelled in another case than on disk"):
            _apply(repo, planned.plan_id)
    else:
        assert _apply(repo, planned.plan_id).written == [ALIAS]
        assert (repo / ALIAS).read_text(encoding="utf-8") == DEX_DEFS
    assert original.read_bytes() == before


def test_a_document_applied_after_the_folder_appeared_in_another_spelling(repo):
    """The plan-document route of the apply half of H11, on the same arms."""

    plan_id = _plan(repo, ALIAS).plan_id
    with DexEngine.from_repo(str(repo)) as engine:
        document = engine.export_plan(plan_id).plan
    if not isinstance(document, dict):
        document = document.model_dump(mode="json")
    original = _existing(repo)
    before = original.read_bytes()
    with DexEngine.from_repo(str(repo)) as engine:
        if _ignores_case(repo):
            with pytest.raises(PlanError, match="spelled in another case"):
                engine.apply_plan_document(document, expect_digest=document["digest"])
        else:
            result = engine.apply_plan_document(
                document, expect_digest=document["digest"]
            )
            assert result.written == [ALIAS]
    assert original.read_bytes() == before


def test_a_plan_and_apply_of_the_exact_spelling_writes(repo):
    """H11's holding side, every disk: the existing file, spelled as on disk,
    is planned and written."""

    original = _existing(repo)
    planned = _plan(repo, DEFS)
    assert _apply(repo, planned.plan_id).written == [DEFS]
    assert original.read_text(encoding="utf-8") == DEX_DEFS


# --- a folder that cannot be listed -----------------------------------------------


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0,
    reason="a folder only an owner other than root can make unlistable: POSIX",
)
def test_a_folder_that_cannot_be_listed_is_refused(tmp_path):
    """macOS and Linux, both arms: a folder that can be entered and not
    listed hides whether a name in it is an alias, so it is refused, and
    once it can be listed again the same edit is admitted."""

    defs = tmp_path / ORCH / "src/x/defs"
    (defs / "y").mkdir(parents=True)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    defs.chmod(0o311)
    try:
        with pytest.raises(PlanError, match=r"'orchestration/src/x/defs' cannot be"):
            surface.contained(DEFS)
    finally:
        defs.chmod(0o755)
    assert surface.contained(DEFS) == tmp_path / DEFS


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0,
    reason="a folder only an owner other than root can make unsearchable: POSIX",
)
def test_a_folder_that_can_be_listed_and_not_searched_is_refused(tmp_path):
    """A folder that lists its names and lets none of them be read: the
    name below it is refused as one that cannot be listed, never raised as
    the permission error its link check meets reading it."""

    defs = tmp_path / ORCH / "src/x/defs"
    (defs / "y").mkdir(parents=True)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    defs.chmod(0o644)
    try:
        with pytest.raises(
            PlanError, match=r"^'orchestration/src/x/defs/y' cannot be listed"
        ):
            surface.contained(DEFS)
    finally:
        defs.chmod(0o755)
    assert surface.contained(DEFS) == tmp_path / DEFS


# --- a link on the way is refused as a link, before anything is listed (#1970) ------


def _link_out(link: Path, target: Path, kind: str) -> None:
    if kind == "junction":
        if os.name != "nt":
            pytest.skip("a junction is a Windows folder link")
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
        return
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        pytest.skip("a symbolic link needs the symlink privilege on Windows")


#: Where the link sits, and the start of the refusal the link check gives
#: there, unchanged by #1970.
LINKS = {
    "defs_folder": (
        f"{ORCH}/src/x/defs",
        f"^'{ALIAS}' does not resolve to its own path, out of orchestration.path: "
        "a symbolic link or a junction on the way",
    ),
    "orchestration_root": (
        ORCH,
        r"^orchestration\.path \('orchestration'\) resolves outside the repository, "
        "through a symbolic link or a junction",
    ),
}


@pytest.mark.parametrize("kind", ["symlink", "junction"])
@pytest.mark.parametrize("held", ["alias", "no_match", "unlistable"])
@pytest.mark.parametrize("where", sorted(LINKS))
def test_a_path_through_a_link_out_is_refused_as_a_link_whatever_is_there(
    tmp_path, monkeypatch, kind, held, where
):
    """Every disk: the folder a link leads to is never listed, so the path is
    refused by the link check, with its own message, whatever that folder
    holds: `y` on a disk that opens `Y` as `y` (listed, the alias refusal),
    nothing `Y` names, or no permission to list it (listed, "cannot be
    listed"). A symbolic link on every platform, a junction on Windows."""

    if held == "unlistable" and (os.name == "nt" or os.geteuid() == 0):
        pytest.skip("a folder only an owner other than root can make unlistable")
    at, refusal = LINKS[where]
    repo = tmp_path / "repo"
    (repo / at).parent.mkdir(parents=True)
    outside = tmp_path / "outside"
    if where == "orchestration_root":
        # The edit's path below the root, so the outside folder holding
        # `src/x/defs/y` is the one an alias check would reach.
        (outside / "src/x/defs").mkdir(parents=True)
        listed = outside / "src/x/defs"
    else:
        outside.mkdir()
        listed = outside
    if held != "no_match":
        (listed / "y").mkdir()
    _link_out(repo / at, outside, kind)
    if held == "alias":
        # The disk macOS has, on any runner, as in
        # test_a_disk_that_aliases_and_keeps_the_spelling_is_refused.
        real = os.path.lexists

        def lexists(candidate) -> bool:
            candidate = Path(candidate)
            if real(candidate):
                return True
            try:
                names = [entry.name for entry in candidate.parent.iterdir()]
            except OSError:
                return False
            return any(_fold(name) == _fold(candidate.name) for name in names)

        monkeypatch.setattr(os.path, "lexists", lexists)
    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    if held == "unlistable":
        listed.chmod(0o311)
    try:
        with pytest.raises(PlanError, match=refusal):
            surface.contained(ALIAS)
    finally:
        listed.chmod(0o755)
    assert not list(outside.rglob("defs.yaml"))


# --- a link that loops, or a resolve that fails, is refused (#1970) -----------------


@pytest.mark.parametrize(
    ("at", "path"), [(ORCH, SCHEDULE), (f"{ORCH}/src/x/defs", DEFS)]
)
def test_a_link_that_loops_on_the_way_is_refused(tmp_path, at, path):
    """A link to itself: the walk stops at it without listing behind it,
    and the path is refused rather than admitted (Python 3.13 resolves a
    loop as far as it can) or raised (3.11's resolve() raises RuntimeError)."""

    link = tmp_path / at
    link.parent.mkdir(parents=True, exist_ok=True)
    try:
        link.symlink_to(link.name, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        pytest.skip("a symbolic link needs the symlink privilege on Windows")
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)
    with pytest.raises(PlanError, match=f"^'{at}' cannot be listed"):
        surface.contained(path)


@pytest.mark.parametrize("fails", ["every_path", "the_edit_only"])
def test_a_path_that_cannot_be_resolved_is_refused(tmp_path, monkeypatch, fails):
    """Python 3.11's resolve() raises RuntimeError on a link loop, where
    later ones raise OSError: either is a refusal, never raised."""

    (tmp_path / DEFS).parent.mkdir(parents=True)
    surface = OrchestrationSurface(repo_root=tmp_path, path=ORCH)

    real = Path.resolve

    def loops(self, strict=False):
        if fails == "the_edit_only" and self != tmp_path / DEFS:
            return real(self, strict)
        raise RuntimeError(f"Symlink loop from '{self}'")

    monkeypatch.setattr(Path, "resolve", loops)
    with pytest.raises(PlanError, match=f"^'{DEFS}' cannot be resolved"):
        surface.contained(DEFS)


@pytest.mark.parametrize("kind", ["symlink", "junction"])
def test_a_root_that_links_out_is_refused_as_one_with_a_loop_behind_it(
    tmp_path, monkeypatch, kind
):
    """The edit's own path is resolved after the root checks, so a file that
    resolves to a loop in the folder outside does not change the refusal.
    resolve() raises for that file here on every version, as 3.11's does."""

    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _link_out(repo / ORCH, outside, kind)
    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    real = Path.resolve

    def resolve(self, strict=False):
        if self.name == Path(SCHEDULE).name:
            raise RuntimeError(f"Symlink loop from '{self}'")
        return real(self, strict)

    monkeypatch.setattr(Path, "resolve", resolve)
    with pytest.raises(PlanError, match=LINKS["orchestration_root"][1]):
        surface.contained(SCHEDULE)
