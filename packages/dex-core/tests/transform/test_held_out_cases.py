"""Where dbt's ``tag:`` reading and Dex's held-out rule disagree, and what the
plan does with each case (#1886).

A materializing run excludes the held-out tests by ``tag:dex_scheduled
tag:dex_monitor``, one criterion each, which reads alike on the command line
and inside the YAML selector ``dagster-dbt`` writes for a run over 200
resources. Where a model, seed, snapshot or source the run would lose carries
a held-out tag, the component keeps one selector per test instead. The
component records each case in its graph file; the plan's load check refuses a
case the project did not have before the plan and notes one already standing.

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
from pathlib import Path

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core import check_cadence as cc
from exmergo_dex_core.transform import orchestration_load_check as olc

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


def test_a_tagged_test_this_component_never_runs_is_no_case():
    """A unit test runs only in its model's build, and a singular test beside a
    model it reads: where this component builds none of them, the tag takes
    nothing out of its runs, and no plan is refused for it. The pair: the same
    tests beside a model it builds are cases."""

    other = f"model.{P}.other"
    unit = _test(
        "unit", tags=["dex_scheduled"], resource_type="unit_test", parents=(other,)
    )
    singular = _test(
        "singular",
        tags=["dex_monitor"],
        parents=(other, f"model.{P}.third"),
        generic=False,
    )
    manifest = _manifest(singular, nodes=[_model(other)], unit_tests=[unit])
    assert _cases(manifest, materialized={STG}) == {}
    found = _cases(manifest, materialized={STG, other})
    assert {u: c["kind"] for u, c in found.items()} == {
        _uid(unit): cc.NOT_A_CHECK,
        _uid(singular): cc.NOT_A_CHECK,
    }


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
#
# The plan refuses a case the code location did not have before it: a second
# load, of the location with no edit overlaid, gives the cases before the plan.
# Each test below writes the manifest before and after the plan; each graph
# file is what the component writes for one of them.


def _document(*cases: dict, form: str = "tag", items=cc.TAG_EXCLUDE) -> dict:
    graph = copy.deepcopy(AGREEING)
    graph["scheduled_checks"] = {
        "held_out": [],
        "unscheduled": [],
        "not_checks": [],
        "jobs": [],
        "exclude": {"form": form, "items": list(items)},
        "cases": list(cases),
    }
    return graph


def _written(manifest: dict, checks, materialized=(STG, MART)) -> dict:
    """The graph file the component writes for ``manifest``."""

    cases = cc.held_out_cases(manifest, set(checks), set(materialized))
    return _document(*cases)


def _before(manifest: dict, checks=(), materialized=(STG, MART)):
    """The cases the second load gives for the code location before the
    plan, ``manifest`` being its project."""

    return lambda: (cc.held_out_cases(manifest, set(checks), set(materialized)), None)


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


_MARKER = {"dex": {"monitor": {"vendor": "elementary"}}}


def _made(kind: str):
    """For each refusable kind: the manifest after a plan that makes the case,
    the one before it (the same test or node without the mark), and the
    component's checks."""

    if kind == cc.BOTH_CADENCES:
        after = _test("t", tags=["dex_scheduled", "dex_every_run"])
        before = _test("t", tags=["dex_scheduled"])
        return _manifest(after), _manifest(before), {_uid(after)}
    if kind == cc.NOT_A_CHECK:
        after = _test(
            "t", tags=["dex_scheduled"], resource_type="unit_test", parents=(MART,)
        )
        before = _test("t", resource_type="unit_test", parents=(MART,))
        return _manifest(unit_tests=[after]), _manifest(unit_tests=[before]), set()
    if kind == cc.MARKER_WITHOUT_TAG:
        after = _test("t", meta=_MARKER)
        before = _test("t", tags=["dex_monitor"], meta=_MARKER)
        return _manifest(after), _manifest(before), {_uid(after)}
    if kind == cc.TAG_IN_CONFIG_ONLY:
        after = _test("t", config_tags=["dex_scheduled"])
        before = _test("t")
        return _manifest(after), _manifest(before), {_uid(after)}
    assert kind == cc.TAGGED_NODE
    test = _test("t", tags=["dex_scheduled"], parents=(STG,))
    after = _manifest(test, nodes=[_model(STG, tags=["dex_monitor"])])
    return after, _manifest(test), {_uid(test)}


REFUSABLE = [
    cc.BOTH_CADENCES,
    cc.NOT_A_CHECK,
    cc.MARKER_WITHOUT_TAG,
    cc.TAG_IN_CONFIG_ONLY,
    cc.TAGGED_NODE,
]


@pytest.mark.parametrize("kind", REFUSABLE)
def test_a_case_new_after_the_plan_refuses_and_one_standing_before_is_noted(kind):
    after, before, checks = _made(kind)
    document = _written(after, checks)
    (case,) = document["scheduled_checks"]["cases"]
    assert case["kind"] == kind
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(document, _before(before, checks))
    assert case["unique_id"] in str(raised.value)
    assert "did not have" in str(raised.value)
    assert str(raised.value).endswith("Fix it, then plan again")
    # The pair: the same case standing before the plan is a note.
    checked = olc.held_out_check(document, _before(after, checks))
    report = checked.report["held_out_check"]
    assert report["status"] == "noted"
    assert report["cases"] == [{"unique_id": case["unique_id"], "kind": kind}]
    assert report["before"] == {"status": "compared"}
    (warning,) = checked.warnings
    assert case["unique_id"] in warning and "the plan goes ahead" in warning


def test_a_description_mentioning_the_tag_makes_no_case():
    """A description that names dex_scheduled leaves the test's tags as they
    were, so a case standing beside it stays a note. The pair: the same edit
    putting the tag in the test's tags is refused."""

    standing = _test("both", tags=["dex_scheduled", "dex_every_run"])
    described = copy.deepcopy(standing)
    described["description"] = "Runs in the dex_scheduled job and on dex_monitor."
    every = _test("every", tags=["dex_every_run"])
    checks = {_uid(standing), _uid(every)}
    before = _manifest(standing, every)
    checked = olc.held_out_check(
        _written(_manifest(described, every), checks), _before(before, checks)
    )
    assert checked.report["held_out_check"]["status"] == "noted"
    tagged = copy.deepcopy(every)
    tagged["tags"].append("dex_scheduled")
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(
            _written(_manifest(standing, tagged), checks), _before(before, checks)
        )
    assert _uid(tagged) in str(raised.value)


def test_a_tag_moved_between_tests_of_one_file_that_makes_a_case_is_refused():
    """dex_scheduled moves from A to B, which carries dex_every_run: the
    file's count of each tag is unchanged, and B now carries both cadences.
    C keeps a held-out tag, so the tag exclude stays in force."""

    a = _test("a", tags=["dex_scheduled"])
    b = _test("b", tags=["dex_every_run"])
    c = _test("c", tags=["dex_scheduled"])
    checks = {_uid(a), _uid(b), _uid(c)}
    moved_a, moved_b = copy.deepcopy(a), copy.deepcopy(b)
    moved_a["tags"] = []
    moved_b["tags"] = ["dex_every_run", "dex_scheduled"]
    after = _manifest(moved_a, moved_b, c)
    document = _written(after, checks)
    assert document["scheduled_checks"]["exclude"]["items"] == list(cc.TAG_EXCLUDE)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(document, _before(_manifest(a, b, c), checks))
    assert _uid(moved_b) in str(raised.value)


def test_a_tag_moved_between_data_tests_folders_that_makes_a_case_is_refused():
    """dbt_project.yml moves `+tags: [dex_scheduled]` from `data_tests` folder
    a to folder b, where a singular test reads two models: dbt resolves the
    folder's tag into that test's tags, and it is never a check."""

    def singular(name: str, folder: str, tags=()) -> dict:
        return _test(
            name,
            tags=list(tags),
            parents=(STG, MART),
            generic=False,
            file=f"tests/{folder}/{name}.sql",
        )

    in_a = singular("in_a", "a", tags=["dex_scheduled"])
    in_b = singular("in_b", "b")
    keep = _test("keep", tags=["dex_scheduled"])
    before = _manifest(in_a, in_b, keep)
    after = _manifest(
        singular("in_a", "a"), singular("in_b", "b", tags=["dex_scheduled"]), keep
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(_written(after, {_uid(keep)}), _before(before, {_uid(keep)}))
    assert _uid(in_b) in str(raised.value)
    assert "singular_test" in str(raised.value)


def test_a_move_that_makes_no_new_case_is_not_refused():
    """dex_scheduled moves from A to B, which carries no cadence tag: B is now
    held out and A runs in each materialization, and neither is a case. A case
    standing in the same file before the plan stays a note."""

    a = _test("a", tags=["dex_scheduled"])
    b = _test("b")
    both = _test("both", tags=["dex_scheduled", "dex_every_run"])
    checks = {_uid(a), _uid(b), _uid(both)}
    moved_a, moved_b = copy.deepcopy(a), copy.deepcopy(b)
    moved_a["tags"], moved_b["tags"] = [], ["dex_scheduled"]
    checked = olc.held_out_check(
        _written(_manifest(moved_a, moved_b, both), checks),
        _before(_manifest(a, b, both), checks),
    )
    report = checked.report["held_out_check"]
    assert report["status"] == "noted"
    assert report["cases"] == [{"unique_id": _uid(both), "kind": cc.BOTH_CADENCES}]


def test_a_new_test_that_is_a_case_refuses():
    new = _test("new", tags=["dex_scheduled", "dex_every_run"])
    with pytest.raises(olc.CodeLocationLoadError):
        olc.held_out_check(_written(_manifest(new), {_uid(new)}), _before(_manifest()))


@pytest.mark.parametrize(
    "reason",
    [
        "pre_plan_not_loadable",
        "pre_plan_load_failed",
        "pre_plan_graph_unread",
        "pre_plan_timed_out",
        "pre_plan_timed_out_unconfirmed",
    ],
)
def test_where_the_location_before_the_plan_cannot_be_judged_each_case_is_noted(
    reason,
):
    document = _document(_case(cc.BOTH_CADENCES))
    checked = olc.held_out_check(document, lambda: (None, reason))
    report = checked.report["held_out_check"]
    assert report["status"] == "noted"
    assert report["before"] == {"status": "not_compared", "reason_code": reason}
    assert any("none refused" in w for w in checked.warnings)
    # No second load to ask is read the same way.
    report = olc.held_out_check(document).report["held_out_check"]
    assert report["before"] == {
        "status": "not_compared",
        "reason_code": "pre_plan_not_loadable",
    }


def test_the_location_before_the_plan_is_loaded_only_for_a_refusable_case():
    def refuse() -> None:
        raise AssertionError("loaded the code location before the plan")

    for kind in (cc.TAGGED_PARENT, cc.CASE_VARIANT):
        checked = olc.held_out_check(_document(_case(kind)), refuse, case_folds=True)
        assert checked.report["held_out_check"]["before"] == {"status": "not_needed"}
    # The pair: a refusable case asks for it.
    called = []
    with pytest.raises(olc.CodeLocationLoadError):
        olc.held_out_check(
            _document(_case(cc.BOTH_CADENCES)),
            lambda: called.append(1) or ([], None),
        )
    assert called == [1]


@pytest.mark.parametrize(
    ("form", "items", "said", "unsaid"),
    [
        ("tag", cc.TAG_EXCLUDE, "leaves it out of each materialization", "keeps it"),
        ("per_test", ("fqn:shop.t,resource_type:test",), "keeps it", "leaves it out"),
        ("tag", (), "keeps it", "leaves it out"),
    ],
    ids=["tag_in_force", "per_test", "nothing_excluded"],
)
def test_a_case_is_described_as_the_exclude_in_force_runs_it(form, items, said, unsaid):
    """Under the tag exclude a test with both cadence tags runs nowhere; under
    one selector per test, or no exclude, dex_every_run keeps it in each
    materialization. The note and the refusal both say which."""

    case = _case(cc.BOTH_CADENCES)
    document = _document(case, form=form, items=items)
    (warning,) = olc.held_out_check(document, lambda: ([case], None)).warnings
    assert said in warning and unsaid not in warning
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        olc.held_out_check(document, lambda: ([], None))
    assert said in str(raised.value) and unsaid not in str(raised.value)


def test_a_tagged_nodes_note_names_the_fallback_and_its_limit():
    after, _, checks = _made(cc.TAGGED_NODE)
    checked = olc.held_out_check(_written(after, checks), _before(after, checks))
    (warning,) = checked.warnings
    assert "one exclude selector per held-out test" in warning
    assert "above 200 resources" in warning
    assert "remove the tag" in warning


def test_a_tagged_parent_is_noted_even_where_the_plan_makes_it():
    case = _case(cc.TAGGED_PARENT, files=("models/sources.yml",))
    checked = olc.held_out_check(_document(case), _before(_manifest()))
    assert checked.report["held_out_check"]["status"] == "noted"


@pytest.mark.parametrize("folds", [True, False])
def test_a_case_variant_is_noted_on_windows_alone_and_never_refused(folds):
    case = _case(cc.CASE_VARIANT)
    checked = olc.held_out_check(
        _document(case), _before(_manifest()), case_folds=folds
    )
    noted = checked.report["held_out_check"]["cases"]
    if folds:
        assert noted == [{"unique_id": case["unique_id"], "kind": cc.CASE_VARIANT}]
        assert "Windows" in checked.warnings[0]
    else:
        assert noted == [] and checked.warnings == []
        assert checked.report["held_out_check"]["status"] == "clean"


def test_a_case_variant_node_is_noted_as_kept_with_per_test_selectors_and_fix():
    node_case = _case(cc.CASE_VARIANT, unique_id=f"model.{P}.m", node=True)
    checked = olc.held_out_check(
        _document(node_case, form="per_test", items=("fqn:shop.t,resource_type:test",)),
        _before(_manifest()),
        case_folds=True,
    )
    (warning,) = checked.warnings
    assert checked.report["held_out_check"]["status"] == "noted"
    assert "per-test exclude selectors where possible" in warning
    assert "above 200 resources" in warning
    assert "remove the tag" in warning
    assert "excluded there" not in warning

    # A case_variant test (no node) keeps the tag-exclude and per-test texts.
    test_case = _case(cc.CASE_VARIANT)
    (tag_warning,) = olc.held_out_check(
        _document(test_case), _before(_manifest()), case_folds=True
    ).warnings
    assert "excluded there though Dex does not hold it out" in tag_warning
    (kept_warning,) = olc.held_out_check(
        _document(test_case, form="per_test", items=("fqn:shop.t,resource_type:test",)),
        _before(_manifest()),
        case_folds=True,
    ).warnings
    assert "no tag exclude is in force, so it runs where dbt runs it" in kept_warning


def test_a_case_the_component_recorded_as_unrefusable_is_only_noted():
    # The graph file's own verdict decides, whatever the kind: the case is
    # new after the plan, which would refuse a refusable record.
    after, before, checks = _made(cc.BOTH_CADENCES)
    document = _written(after, checks)
    document["scheduled_checks"]["cases"][0]["refusable"] = False
    checked = olc.held_out_check(document, _before(before, checks))
    assert checked.report["held_out_check"]["status"] == "noted"
    assert checked.report["held_out_check"]["before"] == {"status": "not_needed"}


def test_a_graph_file_with_no_cases_is_not_checked_never_clean():
    checked = olc.held_out_check(copy.deepcopy(AGREEING), _before(_manifest()))
    assert checked.report["held_out_check"] == {
        "status": "not_checked",
        "reason_code": "no_cases_recorded",
    }
    assert checked.warnings
    # The pair: a graph file that records none clean.
    clean = olc.held_out_check(_document(), _before(_manifest()))
    assert clean.report["held_out_check"] == {
        "status": "clean",
        "exclude": "tag",
        "cases": [],
        "before": {"status": "not_needed"},
    }


def _location(root):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform.orchestration_edits import SCHEDULE_FILE

    with DexEngine.from_repo(str(root)) as engine:
        path = engine.config.orchestration.path
        return root, Path(engine.project_dir()), path, f"{path}/{SCHEDULE_FILE}"


def test_the_cases_before_the_plan_are_a_second_load_with_no_edit(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    mart = (root / "analytics" / "models" / "mart.sql").read_text("utf-8")
    case = _case(cc.BOTH_CADENCES)
    load.graph = _document(case)
    assert olc.pre_plan_cases(*_location(root)) == ([case], None)
    assert len(load.calls) == 1
    # The load read the tree as it stands: no plan edit is overlaid.
    assert load.seen["mart"] == mart


@pytest.mark.parametrize("broken", ["returncode", "no_graph", "no_cases", "ejected"])
def test_each_way_the_second_load_fails_is_named(tmp_path, monkeypatch, load, broken):
    from .schedule_helpers import ORCH

    root = _repo(tmp_path, monkeypatch)
    load.graph = _document(_case(cc.BOTH_CADENCES))
    if broken == "returncode":
        load.returncode = 1
    elif broken == "no_graph":
        load.graph = None
    elif broken == "no_cases":
        load.graph = copy.deepcopy(AGREEING)
    else:
        (root / ORCH / "dex_ejected.yml").write_text("version: 1\n", "utf-8")
    expected = {
        "returncode": "pre_plan_load_failed",
        "no_graph": "pre_plan_graph_unread",
        "no_cases": "pre_plan_graph_unread",
        "ejected": "pre_plan_not_loadable",
    }[broken]
    assert olc.pre_plan_cases(*_location(root)) == (None, expected)


@pytest.mark.parametrize(
    ("cleanup_confirmed", "expected"),
    [(True, "pre_plan_timed_out"), (False, "pre_plan_timed_out_unconfirmed")],
)
def test_a_second_load_that_runs_past_its_cap_keeps_its_cleanup_result(
    tmp_path, monkeypatch, load, cleanup_confirmed, expected
):
    """The baseline load is noted, not refused on, so what it left running has
    to reach the note instead of being dropped with the timeout (#1840)."""

    root = _repo(tmp_path, monkeypatch)
    load.graph = _document(_case(cc.BOTH_CADENCES))

    def timed_out(location, scratch, *, timeout):
        output = scratch / "load.out"
        output.write_bytes(b"")
        return olc.LoadOutcome(
            returncode=None,
            timed_out=True,
            output=output,
            cleanup_confirmed=cleanup_confirmed,
        )

    monkeypatch.setattr(olc, "run_load", timed_out)
    assert olc.pre_plan_cases(*_location(root)) == (None, expected)


def test_the_warning_for_an_unconfirmed_baseline_cleanup_says_processes_may_run():
    checked = olc.held_out_check(
        _document(_case(cc.BOTH_CADENCES)),
        lambda: (None, "pre_plan_timed_out_unconfirmed"),
    )
    warning = " ".join(checked.warnings)
    assert "may still be running" in warning
    # The pair: a confirmed cleanup says only that the cap was run past.
    confirmed = olc.held_out_check(
        _document(_case(cc.BOTH_CADENCES)), lambda: (None, "pre_plan_timed_out")
    )
    assert "may still be running" not in " ".join(confirmed.warnings)


# --- through `transform plan`, with a stand-in load --------------------------------


def _stand_in(load, monkeypatch, kind: str = cc.BOTH_CADENCES, *, standing: bool):
    """The stand-in load gives the plan's copy a graph file holding one case,
    and the second load, of the location before the plan, one with the case
    or without it."""

    after, before, checks = _made(kind)
    graphs = [_written(after, checks), _written(after if standing else before, checks)]

    def run(location, scratch, *, timeout):
        load.graph = graphs[min(len(load.calls), 1)]
        return _Load.__call__(load, location, scratch, timeout=timeout)

    monkeypatch.setattr(olc, "run_load", run)


def test_a_plan_whose_edit_makes_a_case_is_refused_and_stores_nothing(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _stand_in(load, monkeypatch, standing=False)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert f"test.{P}.t" in str(raised.value)
    # The second load ran, on the location before the plan.
    assert len(load.calls) == 2
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


def test_the_same_case_standing_is_noted_on_the_stored_plan(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _stand_in(load, monkeypatch, standing=True)
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.plan_id
    assert planned.orchestration["held_out_check"]["status"] == "noted"
    assert planned.orchestration["held_out_check"]["before"] == {"status": "compared"}
    assert any(f"test.{P}.t" in w for w in planned.warnings)
    # The graph comparison still ran beside it.
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_a_file_the_plan_edits_that_changes_during_the_second_load_is_refused(
    tmp_path, monkeypatch, load
):
    """A teammate saves the model while the load of the location before the
    plan runs: the plan would pin the new text though both loads read the old
    one, so it is not stored (#1825, for the second load)."""

    root = _repo(tmp_path, monkeypatch)
    _stand_in(load, monkeypatch, standing=True)
    model = root / "analytics" / "models" / "mart.sql"

    def save():
        # Only during the second load: the first load's check passes.
        if len(load.calls) == 2:
            model.write_text("select 2 as id\n", "utf-8")

    load.during = save
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert "analytics/models/mart.sql changed while the code location was loading" in (
        str(raised.value)
    )
    assert len(load.calls) == 2
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


def test_a_file_the_plan_edits_that_stays_put_through_the_second_load_is_stored(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _stand_in(load, monkeypatch, standing=True)
    other = root / "analytics" / "models" / "stg_a.sql"

    def save():
        # A file the plan does not edit may change; it is not the plan's to pin.
        if len(load.calls) == 2:
            other.write_text("select 3 as id\n", "utf-8")

    load.during = save
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.plan_id
    # The second load ran.
    assert len(load.calls) == 2
    assert planned.orchestration["held_out_check"]["before"] == {"status": "compared"}


def test_an_ejected_location_reads_the_held_out_check_as_not_checked(
    tmp_path, monkeypatch, load
):
    from .schedule_helpers import ORCH

    root = _repo(tmp_path, monkeypatch)
    (root / ORCH / "dex_ejected.yml").write_text("version: 1\n", "utf-8")
    _stand_in(load, monkeypatch, standing=False)
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.orchestration["held_out_check"] == {
        "status": "not_checked",
        "reason_code": "ejected",
    }


def test_a_plan_stored_with_no_parse_reads_the_cases_as_not_checked(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _stand_in(load, monkeypatch, standing=False)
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
