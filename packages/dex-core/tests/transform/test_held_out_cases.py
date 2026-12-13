"""Where dbt's ``tag:`` reading and Dex's held-out rule disagree, and what the
plan does with each case (#1886).

A materializing run excludes the held-out tests by ``tag:dex_scheduled
tag:dex_monitor``, one criterion each, which reads alike on the command line
and inside the YAML selector ``dagster-dbt`` writes for a run over 200
resources. Where a model, seed, snapshot or source the run would lose carries
a held-out tag, the component keeps one selector per test instead. The
component records each case in its graph file; the plan's load check refuses a
case its own edits make and notes one already standing.

Everything here runs without Dagster or dbt: the classification
(:func:`~exmergo_dex_core.check_cadence.held_out_cases`) over a manifest
written by hand, and the plan's reading of a graph file
(:func:`~exmergo_dex_core.transform.orchestration_load_check.held_out_check`),
directly and through ``transform plan`` with a stand-in load. What dbt and
Dagster run is in ``tests/orchestration/test_scheduled_checks.py``.

Each guarantee is a pair: a case built to break it, which must be refused or
fail, and one built to hold it, which must pass.
"""

from __future__ import annotations

import copy

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core import check_cadence as cc
from exmergo_dex_core.transform import orchestration_load_check as olc
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .schedule_helpers import sql
from .test_plan_load_check import AGREEING, _Load, _plan, _repo

P = "shop"
STG = f"model.{P}.stg"


@pytest.fixture
def load(monkeypatch):
    """The stand-in load, as ``test_plan_load_check`` gives it."""

    stand_in = _Load(AGREEING)
    monkeypatch.setattr(olc, "run_load", stand_in)
    monkeypatch.setattr(olc, "_require_dagster", lambda path: None)
    return stand_in


MART = f"model.{P}.mart"


def _test(
    name: str,
    *,
    tags=(),
    config_tags=(),
    meta=None,
    parents=(STG,),
    generic: bool = True,
    file: str = "models/schema.yml",
    patch: str | None = None,
    package: str = P,
    resource_type: str = "test",
) -> dict:
    node = {
        "unique_id": f"{'unit_test' if resource_type == 'unit_test' else 'test'}"
        f".{package}.{name}",
        "resource_type": resource_type,
        "name": name,
        "package_name": package,
        "tags": list(tags) if not isinstance(tags, str) else tags,
        "config": {
            "tags": list(config_tags)
            if not isinstance(config_tags, str)
            else config_tags,
            "meta": meta or {},
        },
        "depends_on": {"nodes": list(parents)},
        "original_file_path": file,
    }
    if resource_type == "unit_test":
        # As dbt 1.12 writes a unit test: its tags in its config alone.
        node["config"]["tags"] = [*node.pop("tags"), *node["config"]["tags"]]
    if patch is not None:
        node["patch_path"] = f"{package}://{patch}"
    if generic and resource_type == "test":
        node["test_metadata"] = {"name": "not_null"}
    return node


def _model(unique_id: str, *, tags=(), kind: str = "model", package: str = P) -> dict:
    name = unique_id.split(".", 2)[2]
    return {
        "unique_id": unique_id,
        "resource_type": kind,
        "name": name,
        "package_name": package,
        "tags": list(tags),
        "config": {"tags": list(tags)},
        "original_file_path": f"models/{name}.sql",
        "patch_path": f"{package}://models/schema.yml",
    }


def _manifest(*tests: dict, nodes=(), sources=(), unit_tests=(), disabled=()) -> dict:
    return {
        "metadata": {"project_name": P},
        "nodes": {
            STG: _model(STG),
            MART: _model(MART),
            **{n["unique_id"]: n for n in nodes},
            **{t["unique_id"]: t for t in tests},
        },
        "sources": {s["unique_id"]: s for s in sources},
        "unit_tests": {u["unique_id"]: u for u in unit_tests},
        "disabled": {d["unique_id"]: [d] for d in disabled},
    }


def _cases(manifest: dict, checks=(), materialized=(STG, MART)) -> dict[str, dict]:
    found = cc.held_out_cases(manifest, set(checks), set(materialized))
    return {case["unique_id"]: case for case in found}


def _uid(node: dict) -> str:
    return node["unique_id"]


# --- the exclude itself ---------------------------------------------------------


def _one_criterion_each(exclude) -> bool:
    """Whether each item of an exclude is one dbt criterion: no comma, which
    dbt reads as an intersection on the command line and as part of one value
    inside a YAML selector."""

    items = [part for item in exclude for part in str(item).split()]
    return bool(items) and all("," not in item for item in items)


def test_the_tag_exclude_holds_no_comma_and_a_comma_written_into_it_is_caught():
    assert cc.TAG_EXCLUDE == ("tag:dex_scheduled", "tag:dex_monitor")
    assert _one_criterion_each(cc.TAG_EXCLUDE)
    # The pair: main's per-test selector, a comma intersection, is caught.
    planted = ("fqn:shop.staging.audi[t],resource_type:test", *cc.TAG_EXCLUDE)
    assert not _one_criterion_each(planted)
    assert not _one_criterion_each(("tag:dex_scheduled,resource_type:test",))


# --- the classification: which tests disagree -----------------------------------


def test_a_test_with_both_cadence_tags_is_a_case_and_one_tag_is_not():
    both = _test("both", tags=["dex_scheduled", "dex_every_run"])
    one = _test("one", tags=["dex_scheduled"])
    every = _test("every", tags=["dex_every_run"])
    found = _cases(
        _manifest(both, one, every), checks={_uid(both), _uid(one), _uid(every)}
    )
    assert found[_uid(both)]["kind"] == cc.BOTH_CADENCES
    assert found[_uid(both)]["refusable"] is True
    assert _uid(one) not in found and _uid(every) not in found


def test_a_monitor_with_the_marker_alone_is_a_case_and_with_its_tag_is_not():
    marker = {"dex": {"monitor": {"vendor": "elementary"}}}
    alone = _test("alone", meta=marker)
    both = _test("both", tags=["dex_monitor"], meta=marker)
    # The marker read from the node's own `meta` too.
    top = _test("top", meta={})
    top["meta"] = marker
    found = _cases(
        _manifest(alone, both, top), checks={_uid(alone), _uid(both), _uid(top)}
    )
    assert found[_uid(alone)]["kind"] == cc.MARKER_WITHOUT_TAG
    assert found[_uid(top)]["kind"] == cc.MARKER_WITHOUT_TAG
    assert _uid(both) not in found


@pytest.mark.parametrize("written", [["dex_scheduled"], "dex_scheduled"])
def test_a_held_out_tag_in_config_tags_alone_is_a_case_and_in_node_tags_is_not(
    written,
):
    config_only = _test("config_only", config_tags=written)
    node_only = _test("node_only", tags=written)
    found = _cases(
        _manifest(config_only, node_only), checks={_uid(config_only), _uid(node_only)}
    )
    assert found[_uid(config_only)]["kind"] == cc.TAG_IN_CONFIG_ONLY
    # dbt's tag: reads the node's tags, a string as well as a list.
    assert _uid(node_only) not in found
    assert cc.tag_reaches(node_only, fold=False)


@pytest.mark.parametrize("variant", ["DEX_SCHEDULED", "Dex_Scheduled", "DEX_MONITOR"])
def test_a_case_variant_is_never_refusable_and_the_exact_tag_is_no_case(variant):
    folded = _test("folded", tags=[variant])
    exact = _test("exact", tags=["dex_scheduled"])
    found = _cases(_manifest(folded, exact), checks={_uid(folded), _uid(exact)})
    assert found[_uid(folded)]["kind"] == cc.CASE_VARIANT
    assert found[_uid(folded)]["refusable"] is False
    assert _uid(exact) not in found
    assert cc.tag_reaches(folded, fold=True) and not cc.tag_reaches(folded, fold=False)


def test_the_three_kinds_that_are_never_checks_are_cases_when_tagged():
    unit = _test(
        "unit", tags=["dex_scheduled"], resource_type="unit_test", parents=(MART,)
    )
    source = _test(
        "source", tags=["dex_scheduled"], parents=(f"source.{P}.raw.orders",)
    )
    singular = _test(
        "singular",
        tags=["dex_monitor"],
        parents=(STG, MART),
        generic=False,
        file="tests/singular.sql",
        patch="tests/singular.yml",
    )
    found = _cases(_manifest(source, singular, unit_tests=[unit]))
    assert {u: c["test_kind"] for u, c in found.items()} == {
        _uid(unit): "unit_test",
        _uid(source): "source_test",
        _uid(singular): "singular_test",
    }
    assert all(c["kind"] == cc.NOT_A_CHECK and c["refusable"] for c in found.values())
    # A singular test's tag sits in its properties file: both files define it.
    assert found[_uid(singular)]["files"] == [
        "tests/singular.sql",
        "tests/singular.yml",
    ]
    # The pair: the same three without the tag are no case.
    for node in (unit, source, singular):
        node["tags"] = []
        node["config"]["tags"] = []
    assert _cases(_manifest(source, singular, unit_tests=[unit])) == {}


def test_a_unit_tests_tags_are_read_from_its_config_as_dbt_reads_them():
    """The manifest writes a unit test with no ``tags``; dbt's ``tag:`` reads
    its ``config.tags``. The pair: the same tag on a data test's config alone
    is not read."""

    unit = _test("unit", resource_type="unit_test", parents=(MART,))
    assert "tags" not in unit
    unit["config"]["tags"] = ["dex_scheduled"]
    assert cc.tag_reaches(unit, fold=False)
    (case,) = _cases(_manifest(unit_tests=[unit])).values()
    assert (case["kind"], case["test_kind"]) == (cc.NOT_A_CHECK, "unit_test")
    data = _test("data", config_tags=["dex_scheduled"])
    assert not cc.tag_reaches(data, fold=False)


def test_a_source_test_the_component_makes_a_check_is_judged_as_a_check():
    source = _test(
        "source", tags=["dex_scheduled"], parents=(f"source.{P}.raw.orders",)
    )
    assert _cases(_manifest(source), checks={_uid(source)}) == {}


def test_a_singular_test_with_a_dagster_ref_or_one_model_is_no_case():
    ref = _test(
        "ref",
        tags=["dex_scheduled"],
        parents=(STG, MART),
        generic=False,
        meta={"dagster": {"ref": {"name": "stg"}}},
    )
    one = _test("one", tags=["dex_scheduled"], parents=(STG,), generic=False)
    assert _cases(_manifest(ref, one)) == {}


def test_a_held_out_test_on_a_model_this_component_does_not_select_is_no_case():
    """Q2: whether this component selects the test's model does not decide it;
    it is another component's check, or on a model nothing materializes."""

    elsewhere = _test("elsewhere", tags=["dex_scheduled", "dex_every_run"])
    assert _cases(_manifest(elsewhere), checks=set(), materialized={MART}) == {}


def test_a_disabled_held_out_test_is_no_case():
    disabled = _test("disabled", tags=["dex_scheduled", "dex_every_run"])
    manifest = _manifest(disabled=[disabled])
    assert _cases(manifest, checks={_uid(disabled)}) == {}


# --- the classification: which nodes the tag would drop -------------------------


@pytest.mark.parametrize("kind", ["model", "seed", "snapshot"])
def test_a_materialized_node_carrying_a_held_out_tag_keeps_the_per_test_form(kind):
    tagged = _model(f"{kind}.{P}.tagged", tags=["dex_scheduled"], kind=kind)
    test = _test("t", tags=["dex_scheduled"], parents=(_uid(tagged),))
    manifest = _manifest(test, nodes=[tagged])
    cases = cc.held_out_cases(manifest, {_uid(test)}, {STG, _uid(tagged)})
    (case,) = cases
    assert (case["kind"], case["refusable"], case["node"]) == (
        cc.TAGGED_NODE,
        True,
        True,
    )
    assert case["files"] == ["models/tagged.sql", "models/schema.yml"]
    assert cc.exclude_by_tag(cases, fold=False) is False
    # The pair: the same node untagged leaves the tag exclude.
    tagged["tags"] = []
    cases = cc.held_out_cases(manifest, {_uid(test)}, {STG, _uid(tagged)})
    assert cases == []
    assert cc.exclude_by_tag(cases, fold=False) is True


def test_a_tagged_source_a_check_reads_keeps_the_per_test_form_and_is_never_refusable():
    source = {
        "unique_id": f"source.{P}.raw.orders",
        "resource_type": "source",
        "package_name": P,
        "tags": ["dex_scheduled"],
        "original_file_path": "models/sources.yml",
    }
    reads = _test("reads", parents=(STG, _uid(source)))
    manifest = _manifest(reads, sources=[source])
    cases = cc.held_out_cases(manifest, {_uid(reads)}, {STG})
    (case,) = cases
    assert (case["kind"], case["refusable"]) == (cc.TAGGED_PARENT, False)
    assert cc.exclude_by_tag(cases, fold=False) is False
    # The pair: a tagged source no test this component runs reads.
    manifest = _manifest(sources=[source])
    assert cc.held_out_cases(manifest, set(), {STG}) == []


def test_a_tagged_model_another_component_materializes_counts_only_where_read():
    other = _model(f"model.{P}.other", tags=["dex_monitor"])
    relationship = _test("rel", parents=(STG, _uid(other)))
    alone = _manifest(nodes=[other])
    assert cc.held_out_cases(alone, set(), {STG}) == []
    read = _manifest(relationship, nodes=[other])
    (case,) = cc.held_out_cases(read, {_uid(relationship)}, {STG})
    assert case["kind"] == cc.TAGGED_PARENT


def test_a_node_tagged_by_case_alone_falls_back_where_dbt_folds_case():
    folded = _model(f"model.{P}.folded", tags=["DEX_SCHEDULED"])
    cases = cc.held_out_cases(_manifest(nodes=[folded]), set(), {STG, _uid(folded)})
    (case,) = cases
    assert (case["kind"], case["node"]) == (cc.CASE_VARIANT, True)
    assert cc.exclude_by_tag(cases, fold=True) is False
    assert cc.exclude_by_tag(cases, fold=False) is True


def test_a_versioned_model_is_named_by_its_versions_id_and_file():
    v2 = _model(f"model.{P}.dim_customers.v2", tags=["dex_scheduled"])
    v2["original_file_path"] = "models/dim_customers_v2.sql"
    v2["patch_path"] = f"{P}://models/dim_customers.yml"
    (case,) = cc.held_out_cases(_manifest(nodes=[v2]), set(), {_uid(v2)})
    assert case["unique_id"] == f"model.{P}.dim_customers.v2"
    assert case["files"] == ["models/dim_customers_v2.sql", "models/dim_customers.yml"]


def test_a_package_node_is_not_in_the_project():
    package = _model("model.pkg.tagged", tags=["dex_scheduled"], package="pkg")
    (case,) = cc.held_out_cases(_manifest(nodes=[package]), set(), {_uid(package)})
    assert case["in_project"] is False
    ours = _model(f"model.{P}.tagged", tags=["dex_scheduled"])
    (case,) = cc.held_out_cases(_manifest(nodes=[ours]), set(), {_uid(ours)})
    assert case["in_project"] is True


# --- the plan's reading of the graph file ---------------------------------------


def _document(*cases: dict, form: str = "tag") -> dict:
    graph = copy.deepcopy(AGREEING)
    graph["scheduled_checks"] = {
        "held_out": [],
        "unscheduled": [],
        "not_checks": [],
        "jobs": [],
        "exclude": {"form": form, "items": list(cc.TAG_EXCLUDE)},
        "cases": list(cases),
    }
    return graph


def _case(kind: str, files=("models/schema.yml",), *, in_project=True, **extra) -> dict:
    return {
        "unique_id": f"test.{P}.{kind}",
        "kind": kind,
        "files": list(files),
        "refusable": kind in cc.REFUSABLE_KINDS,
        "node": kind in (cc.TAGGED_NODE, cc.TAGGED_PARENT),
        "in_project": in_project,
        **extra,
    }


def _edit(path: str, content: str = "x\n", kind=EditKind.SCHEMA_YML) -> PlanEdit:
    return PlanEdit(path=path, new_content=content, kind=kind)


REFUSABLE = [
    cc.BOTH_CADENCES,
    cc.NOT_A_CHECK,
    cc.MARKER_WITHOUT_TAG,
    cc.TAG_IN_CONFIG_ONLY,
    cc.TAGGED_NODE,
]

#: Per kind, the defining file before the plan, and after an edit that makes
#: the case (the mark added; for a marker, the tag taken from beside it).
MADE = {
    cc.BOTH_CADENCES: (
        "tags: [dex_scheduled]\n",
        "tags: [dex_scheduled, dex_every_run]\n",
    ),
    cc.NOT_A_CHECK: ("tags: []\n", "tags: [dex_scheduled]\n"),
    cc.MARKER_WITHOUT_TAG: (
        "tags: [dex_monitor]\nmeta: {dex: {monitor: {}}}\n",
        "meta: {dex: {monitor: {}}}\n",
    ),
    cc.TAG_IN_CONFIG_ONLY: ("config: {}\n", "config: {tags: [dex_scheduled]}\n"),
    cc.TAGGED_NODE: ("config: {}\n", "config: {tags: [dex_monitor]}\n"),
}


def _reader(before: str):
    return lambda path: before if path == "models/schema.yml" else None


@pytest.mark.parametrize("kind", REFUSABLE)
def test_a_case_the_plans_edit_makes_refuses_and_a_standing_one_is_noted(kind):
    case = _case(kind, test_kind="unit_test")
    before, after = MADE[kind]
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(
            _document(case),
            [_edit("models/schema.yml", after)],
            None,
            read_before=_reader(before),
        )
    assert case["unique_id"] in str(raised.value)
    assert str(raised.value).endswith("Fix it, then plan again")
    # The pair: the same case standing, and the plan editing that same file
    # for something else (a description), adding no mark that gives it.
    unrelated = after + "description: one row per order\n"
    checked = olc.held_out_check(
        _document(case),
        [_edit("models/schema.yml", unrelated)],
        None,
        read_before=_reader(after),
    )
    assert checked.report["held_out_check"]["status"] == "noted"
    assert checked.report["held_out_check"]["cases"] == [
        {"unique_id": case["unique_id"], "kind": kind}
    ]
    (warning,) = checked.warnings
    assert case["unique_id"] in warning and "the plan goes ahead" in warning
    # And a plan editing another file notes it too.
    checked = olc.held_out_check(
        _document(case), [_edit("models/other.yml", after)], None
    )
    assert checked.report["held_out_check"]["status"] == "noted"


def test_a_new_file_defining_the_case_refuses():
    case = _case(cc.BOTH_CADENCES)
    with pytest.raises(olc.CodeLocationLoadError):
        olc.held_out_check(
            _document(case),
            [_edit("models/schema.yml", MADE[cc.BOTH_CADENCES][1])],
            None,
        )


def test_a_tagged_nodes_note_names_the_fallback_and_its_limit():
    checked = olc.held_out_check(_document(_case(cc.TAGGED_NODE)), [], None)
    (warning,) = checked.warnings
    assert "one exclude selector per held-out test" in warning
    assert "above 200 resources" in warning
    assert "remove the tag" in warning


def test_a_tagged_parent_is_noted_even_where_the_plan_edits_its_file():
    case = _case(cc.TAGGED_PARENT, files=("models/sources.yml",))
    edit = _edit("models/sources.yml", "tags: [dex_scheduled]\n")
    checked = olc.held_out_check(_document(case), [edit], None)
    assert checked.report["held_out_check"]["status"] == "noted"


@pytest.mark.parametrize("folds", [True, False])
def test_a_case_variant_is_noted_on_windows_alone_and_never_refused(folds):
    case = _case(cc.CASE_VARIANT)
    checked = olc.held_out_check(
        _document(case), [_edit("models/schema.yml")], None, case_folds=folds
    )
    noted = checked.report["held_out_check"]["cases"]
    if folds:
        assert noted == [{"unique_id": case["unique_id"], "kind": cc.CASE_VARIANT}]
        assert "Windows" in checked.warnings[0]
    else:
        assert noted == [] and checked.warnings == []
        assert checked.report["held_out_check"]["status"] == "clean"


def test_a_package_case_whose_path_the_plan_edits_is_only_noted():
    case = _case(cc.TAGGED_NODE, files=("models/x.sql",), in_project=False)
    edit = _edit("models/x.sql", "{{ config(tags=['dex_scheduled']) }}\n")
    checked = olc.held_out_check(_document(case), [edit], None)
    assert checked.report["held_out_check"]["status"] == "noted"


def test_a_case_the_component_recorded_as_unrefusable_is_only_noted():
    # The graph file's own verdict decides, whatever the kind: the edit adds
    # the second cadence tag, which would refuse a refusable record.
    case = {**_case(cc.BOTH_CADENCES), "refusable": False}
    edit = _edit("models/schema.yml", "tags: [dex_scheduled, dex_every_run]\n")
    checked = olc.held_out_check(_document(case), [edit], None)
    assert checked.report["held_out_check"]["status"] == "noted"


def test_a_deleted_file_makes_no_case():
    # Deleting the file that defined a marker with its tag takes the tag away
    # with the test itself, so it gives no marker case.
    case = _case(cc.MARKER_WITHOUT_TAG)
    before = (
        "      tags: [dex_monitor]\n      meta:\n        dex:\n          monitor: {}\n"
    )
    deleted = PlanEdit(path="models/schema.yml", kind=EditKind.SCHEMA_YML, op="delete")
    checked = olc.held_out_check(
        _document(case), [deleted], None, read_before=lambda path: before
    )
    assert checked.report["held_out_check"]["status"] == "noted"


PROJECT = "name: shop\nversion: '1.0'\nconfig-version: 2\n"


@pytest.mark.parametrize(
    ("kind", "added", "elsewhere"),
    [
        (
            cc.NOT_A_CHECK,
            "data_tests:\n  shop:\n    +tags: [dex_scheduled]\n",
            "seeds:\n  shop:\n    +tags: [dex_scheduled]\n",
        ),
        (
            cc.BOTH_CADENCES,
            "data_tests:\n  shop:\n    +tags: dex_every_run\n",
            # A model's tags never reach its tests.
            "models:\n  shop:\n    +tags: [dex_every_run]\n",
        ),
        (
            cc.TAGGED_NODE,
            "models:\n  shop:\n    staging:\n      +tags: [dex_monitor]\n",
            "data_tests:\n  shop:\n    +tags: [dex_monitor]\n",
        ),
        (
            cc.MARKER_WITHOUT_TAG,
            "data_tests:\n  shop:\n    +meta:\n      dex:\n        monitor: {}\n",
            "models:\n  shop:\n    +meta:\n      dex:\n        monitor: {}\n",
        ),
    ],
    ids=["not_a_check", "both_cadences", "tagged_node", "marker_without_tag"],
)
def test_a_dbt_project_yml_edit_adding_the_mark_refuses_and_another_is_noted(
    kind, added, elsewhere
):
    case = _case(kind, files=("models/untouched.yml",), test_kind="source_test")
    project = _edit("dbt_project.yml", PROJECT + added, EditKind.PROJECT_YML)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(_document(case), [project], PROJECT)
    assert case["unique_id"] in str(raised.value)
    # The pairs: the same mark under a key that configures another kind of
    # node, and an unrelated tag, are notes.
    for text in (elsewhere, "models:\n  shop:\n    +tags: [finance]\n"):
        other = _edit("dbt_project.yml", PROJECT + text, EditKind.PROJECT_YML)
        checked = olc.held_out_check(_document(case), [other], PROJECT)
        assert checked.report["held_out_check"]["status"] == "noted", text


def test_a_tag_moved_within_dbt_project_yml_makes_no_case():
    case = _case(cc.NOT_A_CHECK, files=("models/untouched.yml",), test_kind="unit_test")
    before = PROJECT + "data_tests:\n  shop:\n    a:\n      +tags: [dex_scheduled]\n"
    after = PROJECT + "data_tests:\n  shop:\n    b:\n      +tags: [dex_scheduled]\n"
    edit = _edit("dbt_project.yml", after, EditKind.PROJECT_YML)
    checked = olc.held_out_check(_document(case), [edit], before)
    assert checked.report["held_out_check"]["status"] == "noted"
    # The pair: written twice now, once more than before.
    twice = after + "    c:\n      +tags: [dex_scheduled]\n"
    edit = _edit("dbt_project.yml", twice, EditKind.PROJECT_YML)
    with pytest.raises(olc.CodeLocationLoadError):
        olc.held_out_check(_document(case), [edit], before)


def test_taking_the_monitor_tag_out_of_dbt_project_yml_makes_a_marker_case():
    case = _case(cc.MARKER_WITHOUT_TAG, files=("models/untouched.yml",))
    before = PROJECT + "data_tests:\n  shop:\n    +tags: [dex_monitor]\n"
    after = _edit("dbt_project.yml", PROJECT, EditKind.PROJECT_YML)
    with pytest.raises(olc.CodeLocationLoadError):
        olc.held_out_check(_document(case), [after], before)
    # The pair: taking out a tag that gives the marker case nothing.
    other = PROJECT + "data_tests:\n  shop:\n    +tags: [finance]\n"
    checked = olc.held_out_check(_document(case), [after], other)
    assert checked.report["held_out_check"]["status"] == "noted"


def test_a_graph_file_with_no_cases_is_not_checked_never_clean():
    checked = olc.held_out_check(copy.deepcopy(AGREEING), [], None)
    assert checked.report["held_out_check"] == {
        "status": "not_checked",
        "reason_code": "no_cases_recorded",
    }
    assert checked.warnings
    # The pair: a graph file that records none clean.
    assert olc.held_out_check(_document(), [], None).report["held_out_check"] == {
        "status": "clean",
        "exclude": "tag",
        "cases": [],
    }


# --- through `transform plan`, with a stand-in load --------------------------------


def test_a_plan_whose_edit_makes_a_case_is_refused_and_stores_nothing(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    load.graph = _document(_case(cc.BOTH_CADENCES, files=("models/mart.sql",)))
    tagged = (
        "{{ config(tags=['dex_scheduled', 'dex_every_run']) }}\n"
        "select id from {{ ref('stg_a') }}\n"
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, sql("mart", tagged))
    assert f"test.{P}.both_cadences" in str(raised.value)
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


def test_the_same_case_standing_is_noted_on_the_stored_plan(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    # The plan edits the very file that defines the case, adding no mark.
    load.graph = _document(_case(cc.BOTH_CADENCES, files=("models/mart.sql",)))
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.plan_id
    assert planned.orchestration["held_out_check"]["status"] == "noted"
    assert any(f"test.{P}.both_cadences" in w for w in planned.warnings)
    # The graph comparison still ran beside it.
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_an_ejected_location_reads_the_held_out_check_as_not_checked(
    tmp_path, monkeypatch, load
):
    from .schedule_helpers import ORCH

    root = _repo(tmp_path, monkeypatch)
    (root / ORCH / "dex_ejected.yml").write_text("version: 1\n", "utf-8")
    load.graph = _document(_case(cc.BOTH_CADENCES, files=("models/mart.sql",)))
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.orchestration["held_out_check"] == {
        "status": "not_checked",
        "reason_code": "ejected",
    }


def test_a_plan_stored_with_no_parse_reads_the_cases_as_not_checked(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    load.graph = _document(_case(cc.BOTH_CADENCES, files=("models/mart.sql",)))
    planned = _plan(
        root, sql("mart", "select id from {{ ref('stg_a') }}\n"), no_parse=True
    )
    assert load.calls == []
    assert planned.orchestration["held_out_check"] == {
        "status": "not_checked",
        "reason_code": "no_parse",
    }


def test_a_tagged_model_read_only_by_a_unit_test_of_a_model_left_out_is_no_case():
    """A unit test runs only in its model's build: where the component does
    not build that model, a tag on it takes nothing out of this component's
    runs. The pair: the same unit test on a model it builds."""

    other = _model(f"model.{P}.other", tags=["dex_scheduled"])
    unit = _test("unit", resource_type="unit_test", parents=(_uid(other),))
    manifest = _manifest(nodes=[other], unit_tests=[unit])
    assert cc.held_out_cases(manifest, set(), {STG}) == []
    unit["depends_on"]["nodes"].append(STG)
    (case,) = cc.held_out_cases(manifest, set(), {STG})
    assert (case["unique_id"], case["kind"]) == (_uid(other), cc.TAGGED_PARENT)


def test_a_relationships_test_from_a_model_to_a_source_is_that_models_check():
    """A source's own test reads sources alone; one reading a model as well is
    that model's check, another component's where this one does not select
    it. The pair: a test reading the source alone is a source test."""

    source = f"source.{P}.raw.orders"
    relationship = _test("rel", tags=["dex_scheduled"], parents=(STG, source))
    assert cc.not_a_check_kind(relationship) is None
    assert _cases(_manifest(relationship), materialized={MART}) == {}
    own = _test("own", tags=["dex_scheduled"], parents=(source,))
    assert cc.not_a_check_kind(own) == "source_test"


def test_a_singular_test_reading_a_seed_and_a_model_is_never_a_check():
    seed = f"seed.{P}.countries"
    singular = _test("s", tags=["dex_scheduled"], parents=(STG, seed), generic=False)
    assert cc.not_a_check_kind(singular) == "singular_test"
    # The pair: reading one seed alone is a check of that seed.
    alone = _test("a", tags=["dex_scheduled"], parents=(seed,), generic=False)
    assert cc.not_a_check_kind(alone) is None
