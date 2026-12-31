"""maintain reconcile: findings -> proposals (mechanical vs advisory) -> a plan
applied through `transform apply`, never written by reconcile itself."""

from __future__ import annotations

import pytest


def _proposals_by_axis(payload: dict) -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    for proposal in payload["data"]["proposals"]:
        grouped.setdefault(proposal["axis"], []).append(proposal)
    return grouped


def test_cardinality_contraction_advice_does_not_invent_a_new_value():
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    finding = DriftFinding(
        axis="semantic",
        code="dimension_cardinality_changed",
        identifier="comparison.page",
        detail="dimension 'page' narrowed: ~80 -> 77 distinct values",
        exact=False,
        data={"distinct_before": 80, "distinct_after": 77},
    )

    action = _advisory(finding).action
    assert "missing categories" in action
    assert "new categorical value" not in action
    assert "approximate" in action


def test_cardinality_expansion_advice_does_not_claim_a_specific_new_value():
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    finding = DriftFinding(
        axis="semantic",
        code="dimension_cardinality_changed",
        identifier="comparison.page",
        detail="dimension 'page' expanded: 77 -> 80 distinct values",
        data={"distinct_before": 77, "distinct_after": 80},
    )

    action = _advisory(finding).action
    assert "additional categories" in action
    assert "new categorical value" not in action
    assert "approximate" not in action


def test_cardinality_advice_without_counts_stays_neutral():
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    finding = DriftFinding(
        axis="semantic",
        code="dimension_cardinality_changed",
        detail="cardinality changed",
        data={},
    )

    action = _advisory(finding).action
    assert "population changed" in action
    assert "missing categories" not in action
    assert "additional categories" not in action


_INTENDED_CHURN = (
    "definition or model changes since the baseline are recorded but "
    "not reconciled: if the current project state is intended, run "
    "`explore map` then `maintain snapshot` to accept it as the new "
    "baseline; otherwise repair the project through `transform plan`"
)

_GRAIN_FIRST_CHURN = (
    "definition or model changes since the baseline are recorded but "
    "not reconciled: repair the project through `transform plan` "
    "before accepting a baseline, because a high-severity grain "
    "finding is in this check; once the repair holds and the project "
    "state is intended, run `explore map` then `maintain snapshot` "
    "to accept it as the new baseline"
)


def _churn_warning(warnings: list[str]) -> str:
    return next(w for w in warnings if w.startswith("definition or model changes"))


def test_model_findings_warn_toward_resnapshot_rather_than_propose_a_fix():
    """A model added/removed/changed (#164's transform_drift) gets the same
    treatment as a semantic definition_* finding: it is the project's own
    edit, so there is no warehouse-side fix to propose. The warning names
    both ways forward: accept the state after `explore map`, or repair it
    through `transform plan`."""

    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import build
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    findings = [
        DriftFinding(
            axis="schema",
            code="model_added",
            identifier="stg_customers",
            detail="model 'stg_customers' is new since the baseline",
        ),
        DriftFinding(
            axis="schema",
            code="model_changed",
            identifier="stg_orders",
            detail="model 'stg_orders' changed since the baseline",
        ),
    ]
    snap = Snapshot(
        created_at="2026-07-03T10:00:00+00:00",
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
    )

    proposals, edits, warnings = build(findings, snap, None, None)

    assert proposals == []
    assert edits == []
    assert warnings == [_INTENDED_CHURN]
    churn = warnings[0]
    assert churn.index("`explore map`") < churn.index("`maintain snapshot`")
    assert churn.index("`maintain snapshot`") < churn.index("`transform plan`")


def test_high_severity_grain_finding_is_not_offered_a_snapshot_first():
    """definition_changed beside a high-severity key_lost_uniqueness is a
    regression, not a state to baseline. Snapshot must not be the first
    branch. A grain finding below high still uses the intended-state path."""

    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import build
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    definition = DriftFinding(
        axis="semantic",
        code="definition_changed",
        severity="low",
        detail="the definition of metric 'revenue' changed since the baseline",
        data={"kind": "metric", "name": "revenue"},
    )
    lost_key = DriftFinding(
        axis="grain",
        code="key_lost_uniqueness",
        identifier="db.main.orders",
        column="order_id",
        severity="high",
        detail="order_id on db.main.orders is no longer unique",
    )
    snap = Snapshot(
        created_at="2026-07-03T10:00:00+00:00",
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
    )

    _proposals, _edits, warnings = build([definition, lost_key], snap, None, None)
    churn = _churn_warning(warnings)
    assert churn == _GRAIN_FIRST_CHURN
    assert churn.index("`transform plan`") < churn.index("`explore map`")
    assert churn.index("`explore map`") < churn.index("`maintain snapshot`")

    damped = lost_key.model_copy(update={"severity": "medium"})
    _proposals, _edits, warnings = build([definition, damped], snap, None, None)
    assert _churn_warning(warnings) == _INTENDED_CHURN


def test_drift_added_column_honors_pii_override():
    """A drift-added column gets a name-based flag at base confidence (no
    aggregates exist yet, so it blocks until the next profile); an override
    clears it with the audit recorded."""

    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _added_column

    finding = DriftFinding(
        axis="schema",
        code="column_added",
        identifier="db.main.orders",
        column="customer_name",
        detail="column customer_name added",
        data={"data_type": "VARCHAR"},
    )

    added = _added_column("db.main.orders", finding, set())
    assert added.pii is not None and added.pii.confidence == 0.6

    added = _added_column("db.main.orders", finding, {"db.main.orders.customer_name"})
    assert added.pii is None
    assert added.pii_overridden is not None


def test_drift_added_column_honors_pattern_pii_override():
    """A pattern-form override (column_name + scope) reaches drift-added
    columns the same way an exact override does: this is the path
    `maintain/commands.py` feeds through `pii_override_paths()`."""

    from exmergo_dex_core.config import PIIOverride, pii_override_paths
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _added_column

    finding = DriftFinding(
        axis="schema",
        code="column_added",
        identifier="db.raw_orders_qa",
        column="customer_name",
        detail="column customer_name added",
        data={"data_type": "VARCHAR"},
    )
    matcher = pii_override_paths(
        [PIIOverride(column_name="customer_name", scope="db.raw_*")]
    )

    added = _added_column("db.raw_orders_qa", finding, matcher)
    assert added.pii is None
    assert added.pii_overridden is not None


def test_orphan_relation_action_names_the_macro_and_the_one_relation():
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import build
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    finding = DriftFinding(
        axis="schema",
        code="orphan_relation",
        identifier="db.marts.old_fct_orders",
        detail="relation exists with no backing model or source",
        data={"drop_statement": "DROP TABLE db.marts.old_fct_orders;"},
    )
    snap = Snapshot(
        created_at="2026-07-03T10:00:00+00:00",
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
        warehouse_from="metadata",
    )

    proposals, edits, warnings = build([finding], snap, None, None)

    assert edits == []
    orphan = next(p for p in proposals if p.finding_code == "orphan_relation")
    assert orphan.kind == "advisory"
    assert "transform macro drop_orphan_relations" in orphan.action
    assert "dbt run-operation drop_orphan_relations" in orphan.action
    assert '"db.marts.old_fct_orders"' in orphan.action
    # A single orphan does not earn the batched-invocation warning.
    assert not any("orphan relations found" in w for w in warnings)


def test_multiple_orphans_also_get_one_batched_invocation_warning():
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import build
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    findings = [
        DriftFinding(
            axis="schema",
            code="orphan_relation",
            identifier=identifier,
            detail="relation exists with no backing model or source",
            data={"drop_statement": f"DROP TABLE {identifier};"},
        )
        for identifier in ("db.marts.old_dim_orders", "db.marts.old_fct_orders")
    ]
    snap = Snapshot(
        created_at="2026-07-03T10:00:00+00:00",
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
        warehouse_from="metadata",
    )

    proposals, _edits, warnings = build(findings, snap, None, None)

    assert sum(p.finding_code == "orphan_relation" for p in proposals) == 2
    batched = next(w for w in warnings if "orphan relations found" in w)
    assert "dbt run-operation drop_orphan_relations" in batched
    assert '"db.marts.old_dim_orders"' in batched
    assert '"db.marts.old_fct_orders"' in batched


def test_reconcile_needs_a_drift_report(maintain_repo):
    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex("maintain", "reconcile")
    assert rc == 1 and payload["status"] == "error"
    assert "maintain check" in payload["errors"][0]


def test_no_drift_reconciles_to_nothing(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.dex("maintain", "check")
    rc, payload = maintain_repo.dex("maintain", "reconcile")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["proposal_count"] == 0
    assert "no drift" in payload["data"]["hint"]


def test_schema_drift_is_mechanical_and_splices_the_model(maintain_repo):
    # A dex-scaffolded staging model, which reconcile edits in place.
    rc, payload = maintain_repo.dex(
        "transform", "plan", "--scaffold", "orders", "scaffold stg_orders"
    )
    assert payload["status"] == "ok"
    maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders DROP status",
    )
    maintain_repo.dex("maintain", "schema")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert rc == 0 and payload["status"] == "ok"
    proposal = _proposals_by_axis(payload)["schema"][0]
    assert proposal["kind"] == "mechanical"
    assert "models/staging/stg_orders.sql" in proposal["paths"]

    # The spliced model reflects the drift: discount in, status out.
    sql_diff = next(
        d for d in payload["diffs"] if d["path"] == "models/staging/stg_orders.sql"
    )
    assert "discount" in sql_diff["unified"]
    assert any(
        line.startswith("-") and "status" in line
        for line in sql_diff["unified"].splitlines()
    )

    # Reconcile proposes; it does not write. The model on disk is untouched
    # until transform apply runs.
    assert (
        "discount"
        not in (
            maintain_repo.project_dir / "models" / "staging" / "stg_orders.sql"
        ).read_text()
    )

    plan_id = payload["data"]["plan_id"]
    assert f"transform apply {plan_id}" in payload["data"]["hint"]
    rc, applied = maintain_repo.dex("transform", "apply", plan_id)
    assert applied["status"] == "ok"
    assert (
        "discount"
        in (
            maintain_repo.project_dir / "models" / "staging" / "stg_orders.sql"
        ).read_text()
    )


def _scaffolded(repo):
    """A dex-authored staging pair on disk, which the mechanical path requires."""

    _rc, payload = repo.dex(
        "transform", "plan", "--scaffold", "orders", "scaffold stg_orders"
    )
    assert payload["status"] == "ok", payload
    repo.dex("transform", "apply", payload["data"]["plan_id"])


def test_a_retype_alone_is_advisory_and_stores_no_plan(maintain_repo):
    """A type change reconciles to nothing, so it proposes nothing.

    Neither the model SQL nor the schema.yml dex writes carries a type, so
    re-scaffolding from a retyped profile reproduces both files byte for byte.
    That used to come back `mechanical` with a stored plan whose every diff was
    empty, which reads as a fix and applies as nothing.
    """

    _scaffolded(maintain_repo)
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql("ALTER TABLE orders ALTER amount TYPE DECIMAL(10,2)")
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")

    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"].get("plan_id") is None
    assert not payload.get("diffs")
    retyped = next(
        p for p in payload["data"]["proposals"] if p["finding_code"] == "column_retyped"
    )
    assert "DOUBLE -> DECIMAL(10,2)" in retyped["action"]


def test_a_retype_riding_along_with_a_drop_still_re_scaffolds(maintain_repo):
    """The positive control for the test above.

    A run reporting "no edit" proves nothing unless the same harness reports an
    edit when one is due. Identical project, identical fixtures; the added column
    is the only difference, and the retype rides along on the re-scaffold rather
    than blocking it.
    """

    _scaffolded(maintain_repo)
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql(
        "ALTER TABLE orders ALTER amount TYPE DECIMAL(10,2)",
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
    )
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")

    assert payload["data"]["mechanical_count"] == 1
    assert payload["data"]["plan_id"] is not None
    sql_diff = next(
        d for d in payload["diffs"] if d["path"] == "models/staging/stg_orders.sql"
    )
    assert "discount" in sql_diff["unified"]
    # The retype is still surfaced, and the mechanical proposal does not claim it.
    mechanical = next(
        p for p in payload["data"]["proposals"] if p["kind"] == "mechanical"
    )
    assert "column retyped" not in mechanical["action"]
    assert any(
        p["finding_code"] == "column_retyped" and p["kind"] == "advisory"
        for p in payload["data"]["proposals"]
    )


def test_the_unique_test_edit_is_a_one_line_splice_not_a_reprinted_file(maintain_repo):
    """The test edit changes the line it is about and leaves the rest alone.

    It used to parse the file, mutate the tree and print it back, which reflows
    every line and drops every comment, so the diff a reviewer reads to approve a
    one-word change describes the whole document.
    """

    maintain_repo.edit(
        "models/staging/stg_orders.yml",
        "version: 2\n"
        "\n"
        "models:\n"
        "  # built from the orders source\n"
        "  - name: stg_orders\n"
        "    columns:\n"
        "      - name: order_id\n"
        "        tests: [not_null]\n"
        "      - name: customer_id\n"
        "        tests: [not_null]\n",
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")
    maintain_repo.dex("maintain", "grain")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")

    diff = next(
        d for d in payload["diffs"] if d["path"] == "models/staging/stg_orders.yml"
    )
    assert diff["additions"] == 1 and diff["deletions"] == 1, diff["unified"]

    maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    written = (maintain_repo.root / "models" / "staging" / "stg_orders.yml").read_text()
    assert "# built from the orders source" in written
    # The added `unique` carries the unsampled flag a declaration renders (#1306).
    assert (
        "tests: [not_null, {unique: {config: {meta: {disable_test_samples: true}}}}]"
    ) in written


def test_schema_and_grain_drift_produce_one_edit_for_the_shared_yaml(maintain_repo):
    """A table that drifted both ways writes its schema.yml once.

    Both axes reach the same file. Two edits on one path pin the same content
    hash, so the second overwrote the first: the apply reported `ok`, listed the
    path twice as written, and the added column never reached the declaration
    while the model SQL that selects it did.
    """

    _scaffolded(maintain_repo)
    yml = maintain_repo.root / "models" / "staging" / "stg_orders.yml"
    import yaml

    parsed_before = yaml.safe_load(yml.read_text(encoding="utf-8"))
    order_col = next(
        c for c in parsed_before["models"][0]["columns"] if c["name"] == "order_id"
    )
    # A key carrying no unique test, which is what makes the grain axis propose one.
    order_col["data_tests"] = [
        t
        for t in order_col.get("data_tests", [])
        if (t if isinstance(t, str) else next(iter(t))) != "unique"
    ]
    yml.write_text(yaml.safe_dump(parsed_before, sort_keys=False), encoding="utf-8")
    before_parsed = yaml.safe_load(yml.read_text(encoding="utf-8"))
    before_tests = before_parsed["models"][0]["columns"][0]["data_tests"]
    assert [t if isinstance(t, str) else next(iter(t)) for t in before_tests] == [
        "not_null"
    ]
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10",
    )
    maintain_repo.dex("maintain", "schema")
    maintain_repo.dex("maintain", "grain")

    _rc, payload = maintain_repo.dex("maintain", "reconcile")

    paths = [d["path"] for d in payload["diffs"]]
    assert paths.count("models/staging/stg_orders.yml") == 1, paths

    _rc, applied = maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    assert applied["status"] == "ok", applied.get("errors")
    written = yml.read_text(encoding="utf-8")
    assert "- name: discount" in written, written
    after_order = next(
        c
        for c in yaml.safe_load(written)["models"][0]["columns"]
        if c["name"] == "order_id"
    )
    assert any(
        isinstance(t, dict)
        and "unique" in t
        and (
            t["unique"].get("config", {}).get("meta", {}).get("disable_test_samples")
            is True
        )
        for t in after_order["data_tests"]
    )


def test_grain_drift_is_advisory_with_a_visibility_test(maintain_repo):
    # A staging model whose key carries no unique test (a common omission):
    # the break would pass builds silently until reconcile proposes the test.
    maintain_repo.edit(
        "models/staging/stg_orders.yml",
        "version: 2\n"
        "models:\n"
        "  - name: stg_orders\n"
        "    columns:\n"
        "      - name: order_id\n"
        "        tests: [not_null]\n",
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")
    maintain_repo.dex("maintain", "grain")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok"
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    assert proposal["kind"] == "advisory"
    assert "decide" in proposal["action"]
    # The advisory is backed by a unique test that makes the break visible in
    # builds, but the dedup decision stays with the human.
    yml_diff = next(
        d for d in payload["diffs"] if d["path"] == "models/staging/stg_orders.yml"
    )
    assert "unique" in yml_diff["unified"]


def test_staging_grain_drift_uses_existing_unique_test(maintain_repo):
    """A drift on stg_orders must resolve its existing declaration."""
    maintain_repo.dex("explore", "map", "--verify")
    maintain_repo.snapshot()
    maintain_repo.sql(
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE order_id <= 10"
    )
    rc, grain = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and any(
        finding["code"] == "key_lost_uniqueness"
        and finding["identifier"].endswith(".stg_orders")
        for finding in grain["data"]["findings"]
    ), grain

    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert payload["diffs"] == []
    assert not any("stg_stg_orders" in warning for warning in payload["warnings"])
    assert not any("add a `unique` test" in warning for warning in payload["warnings"])
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    assert "fails on these duplicates" in proposal["action"]


def test_grain_drift_adds_no_test_when_one_already_alerts(maintain_repo):
    # The fixture's stg_orders.yml already tests order_id for uniqueness, so a
    # broken key already fails builds; reconcile does not add a redundant test.
    maintain_repo.snapshot()
    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")
    maintain_repo.dex("maintain", "grain")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["mechanical_count"] == 0
    assert payload["diffs"] == []
    # The drift is on the source, so the staging model's own test may still pass:
    # the proposal says the test exists, not that it is failing.
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    assert "already declares a unique test on order_id" in proposal["action"]
    assert "fails on these duplicates" not in proposal["action"]


def test_a_source_table_that_is_the_relation_keeps_the_staging_convention():
    """A source whose identifier names the relation is ambiguous with a same-named
    model, so the finding keeps resolving to the source's staging model (#1274)."""

    from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
    from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed

    files = {
        "models/marts/dim_customers.sql": "select 1 as id\n",
        "models/marts/dim_customers.yml": (
            "version: 2\nmodels:\n  - name: dim_customers\n    columns:\n"
            "      - name: id\n"
        ),
        "models/staging/stg_dim_customers.sql": "select 1 as id\n",
        "models/staging/_sources.yml": (
            "version: 2\nsources:\n  - name: raw\n    tables:\n"
            "      - name: customer_input\n        identifier: dim_customers\n"
        ),
        "models/staging/stg_dim_customers.yml": (
            "version: 2\nmodels:\n  - name: stg_dim_customers\n    columns:\n"
            "      - name: id\n"
        ),
    }
    view = DbtProjectView(
        root=".",
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in files.items()
        },
    )
    placed = DeclarationEdits(view, None).resolve("dim_customers")
    assert isinstance(placed, Placed), placed
    assert placed.model == "stg_dim_customers" and not placed.built


def test_an_alias_keeps_the_staging_convention():
    """Without a compiled manifest a filename does not say which model an alias
    builds as, so an alias on either side keeps the convention (#1274)."""

    from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
    from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed

    def resolve(files: dict[str, str], table: str):
        view = DbtProjectView(
            root=".",
            project_name="p",
            profile_name="p",
            files={
                path: SourceFile(path=path, content=content, sha256="x")
                for path, content in files.items()
            },
        )
        return DeclarationEdits(view, None).resolve(table)

    yml = "version: 2\nmodels:\n  - name: {0}\n    columns:\n      - name: id\n"
    # orders.sql builds archived_orders; current_orders.sql builds orders
    swapped = {
        "models/marts/orders.sql": (
            "{{ config(alias='archived_orders') }}\nselect 1 as id\n"
        ),
        "models/marts/orders.yml": yml.format("orders"),
        "models/marts/current_orders.sql": (
            "{{ config(alias='orders') }}\nselect 1 as id\n"
        ),
    }
    # the alias is in the YAML instead
    renamed = {
        "models/marts/dim_x.sql": "select 1 as id\n",
        "models/marts/dim_x.yml": (
            yml.format("dim_x") + "    config:\n      alias: dim_x_live\n"
        ),
    }
    for files, table in ((swapped, "orders"), (renamed, "dim_x")):
        placed = resolve(files, table)
        assert not (isinstance(placed, Placed) and placed.built), placed


def _lost_key_on_a_mart(maintain_repo, id_tests: str) -> dict:
    """A mart outside models/staging/ whose key repeats after the snapshot (#1274)."""

    maintain_repo.edit(
        "models/marts/dim_customers.sql",
        "select * from {{ source('main', 'customers') }}\n",
    )
    maintain_repo.edit(
        "models/marts/dim_customers.yml",
        "version: 2\n"
        "\n"
        "models:\n"
        "  - name: dim_customers\n"
        "    columns:\n"
        "      - name: id\n"
        f"        tests: [{id_tests}]\n",
    )
    maintain_repo.sql("CREATE TABLE dim_customers AS SELECT * FROM customers")
    maintain_repo.dex("explore", "map", "--verify")
    maintain_repo.snapshot()
    # Only the key repeats: the other columns stay unique, so `id` is the one
    # lost key reconcile has to place.
    maintain_repo.sql(
        "INSERT INTO dim_customers SELECT id, name || '_again', "
        "'again' || email, created_at + 1000 FROM dim_customers WHERE id <= 5"
    )
    rc, grain = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and any(
        finding["code"] == "key_lost_uniqueness"
        and finding["identifier"].endswith(".dim_customers")
        for finding in grain["data"]["findings"]
    ), grain
    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert not any("stg_dim_customers" in w for w in payload["warnings"]), payload[
        "warnings"
    ]
    return payload


def test_a_lost_key_on_a_mart_gets_the_unique_test_in_the_marts_yaml(maintain_repo):
    payload = _lost_key_on_a_mart(maintain_repo, "not_null")
    diff = next(
        d for d in payload["diffs"] if d["path"] == "models/marts/dim_customers.yml"
    )
    assert "unique" in diff["unified"]


def test_a_lost_key_on_a_mart_keeps_its_existing_unique_test(maintain_repo):
    payload = _lost_key_on_a_mart(maintain_repo, "unique, not_null")
    assert payload["diffs"] == []
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    action = proposal["action"]
    assert "on id in models/marts/dim_customers.yml fails on these" in action
    assert not any("add a `unique` test" in w for w in payload["warnings"]), payload[
        "warnings"
    ]


def test_a_filtered_unique_test_on_a_mart_is_named_not_called_failing(maintain_repo):
    """A `where` filter can leave the duplicates out of the test, so the proposal
    says the test exists rather than that it fails (#1274)."""

    payload = _lost_key_on_a_mart(
        maintain_repo, "{unique: {config: {where: 'id > 100'}}}, not_null"
    )
    assert payload["diffs"] == []
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    action = proposal["action"]
    assert "models/marts/dim_customers.yml already declares a unique test on id" in (
        action
    )
    assert "fails on these duplicates" not in action


# --- a declared composite grain outranks a column-level unique -----------------
#
# The reported case (#337). A model declares its grain as a combination, one
# member of that combination was unique in the data at profile time and no longer
# is, and reconcile used to propose a column-level `unique` on it. dbt runs that
# test alongside the composite one, so it fails every build from then on and can
# only go green by changing the declared grain; a project format that resolves the
# two the way dbt's semantics imply discards it and the plan applies having
# changed nothing.
#
# Drift is induced on `orders` here so the test edit is proposed on a different
# model. Drift on `stg_orders` is separately covered by the regression above.

_COMPOSITE_GRAIN = (
    "    tests:\n"
    "      - dbt_utils.unique_combination_of_columns:\n"
    "          combination_of_columns: [order_id, customer_id, ordered_at]\n"
)

_STG_ORDERS_YML = (
    "version: 2\n"
    "models:\n"
    "  - name: stg_orders\n"
    "{grain}"
    "    columns:\n"
    "      - name: order_id\n"
    "        tests: [not_null]\n"
    "      - name: customer_id\n"
    "        tests: [not_null]\n"
    "      - name: ordered_at\n"
)


def _drift_a_member_of_the_grain(repo, *, grain: str) -> dict:
    """Reconcile a lost single-column key against ``grain`` on stg_orders.

    The UPDATE breaks `order_id` alone while leaving every declared combination
    intact, which is the situation the report describes: the grain the project
    declares still holds, and only a column measurement once proved unique does
    not.
    """

    repo.edit("models/staging/stg_orders.yml", _STG_ORDERS_YML.format(grain=grain))
    repo.dex("explore", "map", "--verify")
    repo.snapshot()
    repo.sql("UPDATE orders SET order_id = 1 WHERE order_id BETWEEN 2 AND 5")
    rc, grain_payload = repo.dex("maintain", "grain")
    assert rc == 0 and any(
        f["code"] == "key_lost_uniqueness" and f["column"] == "order_id"
        for f in grain_payload["data"]["findings"]
    ), grain_payload

    rc, payload = repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def test_a_declared_composite_grain_gets_no_column_level_unique(maintain_repo):
    payload = _drift_a_member_of_the_grain(maintain_repo, grain=_COMPOSITE_GRAIN)

    assert payload["diffs"] == []
    assert payload["data"].get("plan_id") is None
    # The warning names the combination, because that is the fact that decides
    # what the operator does next: re-baseline if this is still the grain, or go
    # find what relied on the column alone.
    declined = next(w for w in payload["warnings"] if "declares a composite grain" in w)
    assert "order_id, customer_id, ordered_at" in declined

    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    assert proposal["paths"] == []
    # The advisory used to promise a test unconditionally, so the payload said an
    # edit was in the plan while the plan was empty.
    assert "unique test" not in proposal["action"]


def test_without_the_composite_the_same_drift_still_gets_the_unique_edit(
    maintain_repo,
):
    """The positive control, and it is not optional.

    A run that reports "no edit" proves nothing unless the same harness reports
    an edit when one is due. Identical project, identical SQL, identical
    findings; the composite declaration is the only difference, so anything that
    differs below is attributable to it.
    """

    payload = _drift_a_member_of_the_grain(maintain_repo, grain="")

    yml_diff = next(
        d for d in payload["diffs"] if d["path"] == "models/staging/stg_orders.yml"
    )
    assert "unique" in yml_diff["unified"]
    assert not [w for w in payload["warnings"] if "composite grain" in w]

    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "key_lost_uniqueness"
    )
    assert proposal["paths"] == ["models/staging/stg_orders.yml"]
    assert "the unique test keeps the break visible in builds" in proposal["action"]


def test_a_composite_grain_not_covering_the_drifted_column_still_gets_the_edit(
    maintain_repo,
):
    # The decline is about *this* column being a member, not about the model
    # carrying a composite test at all: a grain over other columns says nothing
    # either way about whether order_id is unique.
    payload = _drift_a_member_of_the_grain(
        maintain_repo,
        grain=(
            "    tests:\n"
            "      - dbt_utils.unique_combination_of_columns:\n"
            "          combination_of_columns: [customer_id, ordered_at, status]\n"
        ),
    )

    assert [d["path"] for d in payload["diffs"]] == ["models/staging/stg_orders.yml"]
    assert not [w for w in payload["warnings"] if "composite grain" in w]


def test_a_declared_grain_that_never_held_is_advisory_and_proposes_no_edit(
    maintain_repo,
):
    # `declared_grain_not_unique` is a different fact from a lost key: nothing
    # lapsed, the project asserts a grain the data does not have. Reconcile has no
    # edit for it either, because widening or narrowing a declared grain is
    # choosing one.
    maintain_repo.edit(
        "models/staging/stg_orders.yml",
        _STG_ORDERS_YML.format(grain=_COMPOSITE_GRAIN),
    )
    maintain_repo.dex("explore", "map", "--verify")
    maintain_repo.snapshot()
    maintain_repo.sql(
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE order_id <= 10"
    )
    maintain_repo.dex("maintain", "grain")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "declared_grain_not_unique"
    )
    assert proposal["kind"] == "advisory"
    assert "declaration to fix" in proposal["action"]
    assert proposal["paths"] == []
    # Not the fallback text a code with no entry in the action table would get.
    assert "no automatic fix applies" not in proposal["action"]


def test_reconcile_surfaces_what_the_format_could_not_supply(maintain_repo):
    """`ProjectDefinitions.notes` reaches the envelope.

    Reconcile was the one project-reading command that dropped layer notes, and
    the declarations channel was one no command read at all. A stale manifest is
    the shipped format saying its declarations may lag the files, which is
    exactly the caveat that matters when the declarations are what decided
    whether to propose an edit.
    """

    from conftest import write_manifest

    write_manifest(
        maintain_repo.project_dir,
        models={"stg_orders": '"warehouse"."main"."stg_orders"'},
        generated_at="2020-01-01T00:00:00+00:00",
    )
    maintain_repo.snapshot()
    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")
    maintain_repo.dex("maintain", "grain")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert any("older than the model sources" in w for w in payload["warnings"]), (
        payload["warnings"]
    )


def test_semantic_and_volume_drift_are_advisory_only(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "DELETE FROM orders WHERE order_id > 20",
        "INSERT INTO stg_orders VALUES (999, 1, 5.0, 'refunded', NULL)",
    )
    maintain_repo.dex("maintain", "check")

    rc, payload = maintain_repo.dex("maintain", "reconcile")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"]["advisory_count"] >= 2
    # Nothing to apply: no plan is minted when every proposal is advisory
    # without a backing test edit.
    assert "plan_id" not in payload["data"]
    assert payload["diffs"] == []

    by_axis = _proposals_by_axis(payload)
    assert all(p["kind"] == "advisory" for p in by_axis["volume"])
    assert all(p["kind"] == "advisory" for p in by_axis["semantic"])


def test_reconcile_conflict_surfaces_at_apply_not_reconcile(maintain_repo):
    _rc, payload = maintain_repo.dex(
        "transform", "plan", "--scaffold", "orders", "scaffold stg_orders"
    )
    maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    maintain_repo.sql("ALTER TABLE orders ADD COLUMN discount DOUBLE")
    maintain_repo.dex("maintain", "schema")
    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    plan_id = payload["data"]["plan_id"]

    # A human edits the model after reconcile planned against it.
    maintain_repo.edit(
        "models/staging/stg_orders.sql", "select 1 as id -- hand-tuned\n"
    )
    _rc, apply1 = maintain_repo.dex("transform", "apply", plan_id)
    assert apply1["status"] == "needs_confirmation"
    assert apply1["data"]["conflicts"]
    assert (
        "hand-tuned"
        in (
            maintain_repo.project_dir / "models" / "staging" / "stg_orders.sql"
        ).read_text()
    )

    _rc, apply2 = maintain_repo.dex("transform", "apply", plan_id, "--confirm")
    assert apply2["status"] == "ok"
    assert apply2["data"]["conflicts_overridden"]


def test_reconcile_warns_on_stale_drift_report(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE customers ADD COLUMN phone VARCHAR")
    maintain_repo.dex("maintain", "schema")
    # Re-snapshot after the check: the report now predates the baseline.
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()

    _rc, payload = maintain_repo.dex("maintain", "reconcile")
    assert any("older snapshot" in w for w in payload["warnings"])


def test_dropped_source_reconcile_is_advisory_when_no_scaffold(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("DROP TABLE orders")
    maintain_repo.dex("maintain", "schema")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert rc == 0 and payload["status"] == "ok"
    # stg_orders exists but was hand-written (not the dex scaffold shape); the
    # table_dropped / dangling_source findings are advisory regardless.
    assert all(p["kind"] == "advisory" for p in payload["data"]["proposals"])
    codes = {p["finding_code"] for p in payload["data"]["proposals"]}
    assert "dangling_source" in codes or "table_dropped" in codes


def test_orphan_relation_reconcile_proposes_the_governed_macro(maintain_repo):
    maintain_repo.snapshot()
    (maintain_repo.project_dir / "models" / "staging" / "stg_orders.sql").unlink()
    maintain_repo.dex("maintain", "schema")

    rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert rc == 0 and payload["status"] == "ok"
    by_axis = _proposals_by_axis(payload)
    orphan_proposals = [
        p for p in by_axis["schema"] if p["finding_code"] == "orphan_relation"
    ]
    assert orphan_proposals and all(p["kind"] == "advisory" for p in orphan_proposals)
    action = orphan_proposals[0]["action"]
    assert "transform macro drop_orphan_relations" in action
    assert "dbt run-operation drop_orphan_relations" in action
    assert "warehouse.main.stg_orders" in action


def test_the_no_format_fallback_answers_exactly_what_dbt_answers():
    """`_placed(None, ...)` is `DbtProject.edit_path` inlined, including its `None`.

    The fallback exists for callers holding no format and is documented as the
    dbt scaffold convention, so the two have to agree about every kind or the
    convention has two definitions. Declining is the half that is easy to lose:
    a suffix picked by "SQL or otherwise" answers a `models/staging/*.yml` path
    for kinds that have nothing to do with staging models, and a path is not
    `None`, so the caller builds an edit instead of degrading to the advisory it
    produces for a kind nobody can place.
    """

    from exmergo_dex_core.adapters.project import DbtProject
    from exmergo_dex_core.maintain.reconcile import _placed
    from exmergo_dex_core.transform.plans import EditKind

    for kind in EditKind:
        assert _placed(None, kind, "orders") == DbtProject().edit_path(kind, "orders")

    # And the two kinds reconcile proposes still resolve, so the parity above is
    # not both sides having gone silent.
    staged = "models/staging/stg_orders"
    assert _placed(None, EditKind.MODEL_SQL, "orders") == f"{staged}.sql"
    assert _placed(None, EditKind.SCHEMA_YML, "orders") == f"{staged}.yml"
    for kind, suffix in ((EditKind.MODEL_SQL, "sql"), (EditKind.SCHEMA_YML, "yml")):
        assert _placed(None, kind, "stg_orders") == f"{staged}.{suffix}"
        assert DbtProject().edit_path(kind, "stg_orders") == f"{staged}.{suffix}"
    # `None` is a complete answer, not a gap: reconcile proposes staging models
    # and their schema.yml, and a kind it does not propose gets no path this
    # class would be inventing.
    for unplaced in (
        EditKind.MACRO_SQL,
        EditKind.SNAPSHOT_SQL,
        EditKind.SEED_CSV,
        EditKind.TEST_SQL,
        EditKind.ANALYSIS_SQL,
    ):
        assert _placed(None, unplaced, "orders") is None


# --- #713: minimal edits, never a regenerated model ----------------------------

_STG_SQL = "models/staging/stg_orders.sql"
_STG_YML = "models/staging/stg_orders.yml"


def _edit_sql(repo, old: str, new: str) -> None:
    path = repo.root / _STG_SQL
    content = path.read_text(encoding="utf-8")
    assert old in content, content
    path.write_text(content.replace(old, new, 1), encoding="utf-8")


def _reconcile_after(repo, *statements: str) -> dict:
    repo.dex("explore", "map")
    repo.snapshot()
    repo.sql(*statements)
    repo.dex("maintain", "schema")
    _rc, payload = repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload.get("errors")
    return payload


def _diff(payload: dict, path: str) -> dict:
    return next(d for d in payload["diffs"] if d["path"] == path)


def test_a_hand_edited_staging_model_keeps_its_edit_when_a_column_drops(
    maintain_repo,
):
    """The issue's repro: one dropped column, one hand-written cast beside it.

    Regenerating from the scaffold template reverted the cast while removing the
    column, under a `mechanical` label. The splice removes the one line.
    """

    _edit_sql(
        maintain_repo,
        "        amount,\n",
        "        cast(amount as decimal(12,2)) as amount,\n",
    )

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders DROP status")

    mechanical = [p for p in payload["data"]["proposals"] if p["kind"] == "mechanical"]
    assert len(mechanical) == 1 and _STG_SQL in mechanical[0]["paths"]
    diff = _diff(payload, _STG_SQL)
    assert (diff["additions"], diff["deletions"]) == (0, 1), diff["unified"]
    assert "-        status," in diff["unified"]

    maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    written = (maintain_repo.root / _STG_SQL).read_text(encoding="utf-8")
    assert "cast(amount as decimal(12,2)) as amount" in written
    assert "status" not in written


def test_a_dropped_column_projected_through_its_own_cast_loses_only_that_line(
    maintain_repo,
):
    _edit_sql(
        maintain_repo,
        "        status,\n",
        "        cast(status as varchar) as status,\n",
    )

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders DROP status")

    diff = _diff(payload, _STG_SQL)
    assert (diff["additions"], diff["deletions"]) == (0, 1), diff["unified"]
    assert "-        cast(status as varchar) as status," in diff["unified"]


def test_a_dropped_column_hand_written_logic_reads_is_advisory_and_unedited(
    maintain_repo,
):
    """What `order_status` becomes without its input is the model's decision."""

    _edit_sql(maintain_repo, "        status,\n", "        status as order_status,\n")

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders DROP status")

    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"].get("plan_id") is None
    dropped = next(
        p for p in payload["data"]["proposals"] if p["finding_code"] == "column_dropped"
    )
    assert dropped["kind"] == "advisory"
    assert "order_status" in dropped["action"]


def test_reconcile_does_not_edit_a_staging_model_reading_another_source(maintain_repo):
    _edit_sql(
        maintain_repo,
        "source('main', 'orders')",
        "ref('something_else')",
    )
    payload = _reconcile_after(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders DROP status",
    )
    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"].get("plan_id") is None
    assert payload["diffs"] == []
    advisories = [
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] in {"column_added", "column_dropped"}
    ]
    assert len(advisories) == 2
    assert all(p["kind"] == "advisory" for p in advisories)
    assert all("does not read source" in p["action"] for p in advisories)


def test_reconcile_accepts_case_insensitive_qualified_source_name(maintain_repo):
    # The declared source in another case: a source() resolves through its
    # declaration now (#2213), so an undeclared name no longer counts.
    _edit_sql(
        maintain_repo,
        "source('main', 'orders')",
        "source('MAIN', 'ORDERS')",
    )
    payload = _reconcile_after(
        maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE"
    )
    assert payload["data"]["mechanical_count"] == 1
    assert "discount" in _diff(payload, _STG_SQL)["unified"]


def test_an_unedited_model_still_gets_a_mechanical_add_of_one_line(maintain_repo):
    payload = _reconcile_after(
        maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE"
    )

    assert payload["data"]["mechanical_count"] == 1
    sql = _diff(payload, _STG_SQL)
    assert "+        discount" in sql["unified"]
    assert (sql["additions"], sql["deletions"]) == (2, 1), sql["unified"]  # the comma
    yml = _diff(payload, _STG_YML)
    assert (yml["additions"], yml["deletions"]) == (1, 0), yml["unified"]


def test_a_model_documented_in_a_shared_schema_yml_is_edited_there(maintain_repo):
    """Comment item 1: no parallel `stg_orders.yml`, which dbt refuses at parse."""

    staged = maintain_repo.root / _STG_YML
    shared = maintain_repo.root / "models" / "schema.yml"
    shared.write_text(staged.read_text(encoding="utf-8"), encoding="utf-8")
    staged.unlink()

    payload = _reconcile_after(
        maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE"
    )

    paths = sorted(d["path"] for d in payload["diffs"])
    assert paths == ["models/schema.yml", _STG_SQL], paths
    maintain_repo.dex("transform", "apply", payload["data"]["plan_id"])
    assert not staged.exists()
    assert "- name: discount" in shared.read_text(encoding="utf-8")


def test_a_model_declared_in_two_files_is_named_rather_than_guessed(maintain_repo):
    staged = maintain_repo.root / _STG_YML
    for name in ("a.yml", "b.yml"):
        (maintain_repo.root / "models" / name).write_text(
            staged.read_text(encoding="utf-8"), encoding="utf-8"
        )
    staged.unlink()

    payload = _reconcile_after(
        maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE"
    )

    assert [d["path"] for d in payload["diffs"]] == [_STG_SQL]
    assert any("more than one file" in w for w in payload["warnings"])


def test_no_test_is_invented_for_an_added_column(maintain_repo):
    """Comment item 2: the template put `unique` on a column one profile found
    distinct, which is a guess about the grain rather than a fact."""

    payload = _reconcile_after(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN captured_at TIMESTAMP",
        "UPDATE orders SET captured_at = "
        "TIMESTAMP '2024-01-01' + order_id * INTERVAL 1 MINUTE",
    )

    added = [
        line
        for line in _diff(payload, _STG_YML)["unified"].splitlines()
        if line.startswith("+") and not line.startswith("+++")
    ]
    assert added == ["+      - name: captured_at"], added


def test_aliased_source_rename_is_covered_without_yaml_edit(maintain_repo):
    """#983: model already maps renamed source column; do not stage YAML from source.

    Loader renames ``status`` -> ``st``. Staging keeps its contract with
    ``st as status``. SQL splices are no-ops; YAML must not drop ``status`` /
    add ``st`` (that would break the model contract).
    """

    _edit_sql(maintain_repo, "        status,\n", "        st as status,\n")
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN st VARCHAR",
        "UPDATE orders SET st = status",
        "ALTER TABLE orders DROP status",
    )
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload.get("errors")
    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"].get("plan_id") is None
    # No YAML (or SQL) diff for the absorbed rename.
    yml_diffs = [
        d for d in payload.get("diffs") or [] if d["path"].endswith("stg_orders.yml")
    ]
    assert not yml_diffs
    covered = next(
        p
        for p in payload["data"]["proposals"]
        if p["kind"] == "advisory" and p["finding_code"] == "schema_drift"
    )
    assert "already reflects" in covered["action"]


def test_star_model_drop_still_stages_stale_yaml(maintain_repo):
    """#1117 / CodeRabbit: star SQL no-op must not skip YAML removal.

    ``select *`` cannot be rewritten to exclude a dropped source column, but the
    model output no longer contains it. Stale YAML ``not_null`` on that column
    would fail the build if reconcile reported the drift as covered.
    """

    (maintain_repo.root / _STG_SQL).write_text(
        "select * from {{ source('main', 'orders') }}\n", encoding="utf-8"
    )
    yml = maintain_repo.root / _STG_YML
    yml.write_text(
        yml.read_text(encoding="utf-8") + "      - name: status\n"
        "        tests: [not_null]\n",
        encoding="utf-8",
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE orders DROP status")
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload.get("errors")
    assert payload["data"]["mechanical_count"] == 1
    assert "-      - name: status" in _diff(payload, _STG_YML)["unified"]
    covered = [
        p
        for p in payload["data"]["proposals"]
        if p["kind"] == "advisory"
        and p["finding_code"] == "schema_drift"
        and "already reflects" in p["action"]
    ]
    assert not covered


def test_hand_removed_sql_column_still_stages_stale_yaml(maintain_repo):
    """#1117 / CodeRabbit: SQL already dropped the column; YAML must still go."""

    _edit_sql(maintain_repo, "        status,\n", "")
    yml = maintain_repo.root / _STG_YML
    yml.write_text(
        yml.read_text(encoding="utf-8") + "      - name: status\n"
        "        tests: [not_null]\n",
        encoding="utf-8",
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE orders DROP status")
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload.get("errors")
    assert payload["data"]["mechanical_count"] == 1
    assert "-      - name: status" in _diff(payload, _STG_YML)["unified"]


def test_absorbed_alias_drop_does_not_warn_downstream_readers(maintain_repo):
    """#1117 / CodeRabbit: preserved alias must not claim downstream will break."""

    maintain_repo.edit(
        "models/marts/fct_orders.sql",
        "select order_id, status from {{ ref('stg_orders') }}\n",
    )
    _edit_sql(maintain_repo, "        status,\n", "        st as status,\n")
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN st VARCHAR",
        "UPDATE orders SET st = status",
        "ALTER TABLE orders DROP status",
    )
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload.get("errors")
    assert payload["data"]["mechanical_count"] == 0
    assert not any("still read it" in w for w in payload.get("warnings") or [])


def test_drift_the_project_already_reflects_is_advisory_and_stores_no_plan(
    maintain_repo,
):
    """Comment item 4: a plan already applied the change, so there is no edit."""

    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _edit_sql(
        maintain_repo, "        ordered_at\n", "        ordered_at,\n        discount\n"
    )
    yml = maintain_repo.root / _STG_YML
    yml.write_text(
        yml.read_text(encoding="utf-8") + "      - name: discount\n", encoding="utf-8"
    )
    maintain_repo.dex("maintain", "schema")

    _rc, payload = maintain_repo.dex("maintain", "reconcile", "schema")

    assert payload["data"]["mechanical_count"] == 0
    assert payload["data"].get("plan_id") is None
    assert not payload.get("diffs")
    covered = next(
        p for p in payload["data"]["proposals"] if p["finding_code"] == "schema_drift"
    )
    assert covered["kind"] == "advisory"
    assert "already reflects" in covered["action"]
    assert "maintain snapshot" in covered["action"]


def test_a_model_still_reading_a_dropped_column_downstream_is_named(maintain_repo):
    maintain_repo.edit(
        "models/marts/fct_orders.sql",
        "select order_id, status from {{ ref('stg_orders') }}\n",
    )

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders DROP status")

    assert payload["data"]["mechanical_count"] == 1
    reader = next(w for w in payload["warnings"] if "still read it" in w)
    assert "models/marts/fct_orders.sql:1" in reader


def test_a_declaration_spelled_in_another_case_is_still_the_column(maintain_repo):
    """Snowflake reports `CHECKSUM` for the `checksum` a person wrote. Matching
    by exact case read the entry as already gone and called the drift covered."""

    yml = maintain_repo.root / _STG_YML
    yml.write_text(
        yml.read_text(encoding="utf-8") + "      - name: STATUS\n", encoding="utf-8"
    )

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders DROP status")

    assert payload["data"]["mechanical_count"] == 1
    assert "-      - name: STATUS" in _diff(payload, _STG_YML)["unified"]


@pytest.mark.parametrize(
    ("vendor", "command"),
    [
        ("dbt", "semantic update"),
        (None, "semantic update"),
        ("ossie", "semantic ossie update"),
        ("slayer", "semantic slayer update"),
        ("cube", "semantic cube update"),
    ],
)
def test_dangling_reference_names_the_vendor_authoring_command(vendor, command):
    """#974: name the vendor's own authoring command, not dbt's."""
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    finding = DriftFinding(
        axis="semantic",
        code="dangling_reference",
        identifier="orders.revenue",
        detail="metric references a measure that is gone",
    )
    action = _advisory(finding, semantic_vendor=vendor).action
    assert f"`{command}`" in action
    if command != "semantic update":
        assert "`semantic update`" not in action
    assert "restore the model/column it references" in action


def test_dangling_reference_under_an_unauthored_vendor_names_no_command(
    monkeypatch,
):
    """A vendor dex reads but does not author gets no route to run, never dbt's
    `semantic update`, which would edit a layer nobody reads. Databricks was the
    one such vendor until #1258; the tuple is narrowed to keep the rule tested."""
    from exmergo_dex_core import config
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    monkeypatch.setattr(
        config,
        "SEMANTIC_DOCUMENT_AUTHORING",
        tuple(v for v in config.SEMANTIC_DOCUMENT_AUTHORING if v != "databricks"),
    )

    finding = DriftFinding(
        axis="semantic",
        code="dangling_reference",
        identifier="orders.revenue",
        detail="metric references a measure that is gone",
    )
    action = _advisory(finding, semantic_vendor="databricks").action
    assert "`semantic" not in action
    assert "edit the semantic definition in its file" in action
    assert "restore the model/column it references" in action


def test_semantic_update_command_helper():
    from exmergo_dex_core.maintain.reconcile import _semantic_update_command

    assert _semantic_update_command("dbt") == "semantic update"
    assert _semantic_update_command("OSSIE") == "semantic ossie update"
    assert _semantic_update_command(None) == "semantic update"
    # Databricks Metric Views are authored natively since #1258.
    assert _semantic_update_command("databricks") == "semantic databricks update"


def test_dangling_reference_under_snowflake_names_its_route():
    """Snowflake Semantic Views are authored through `semantic snowflake` (#1292),
    so a finding on that layer names the route."""
    from exmergo_dex_core.config import SEMANTIC_DOCUMENT_AUTHORING
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    assert "snowflake" in SEMANTIC_DOCUMENT_AUTHORING
    finding = DriftFinding(
        axis="semantic",
        code="dangling_reference",
        identifier="sales.orders.revenue",
        detail="metric references a measure that is gone",
    )
    action = _advisory(finding, semantic_vendor="snowflake").action
    assert "`semantic snowflake update`" in action


def test_a_vendor_with_no_authoring_route_names_its_file(monkeypatch):
    """A layer dex reads but does not author names the file to edit, never a
    route that would refuse."""
    from exmergo_dex_core import config
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    monkeypatch.setattr(
        config,
        "SEMANTIC_DOCUMENT_AUTHORING",
        tuple(v for v in config.SEMANTIC_DOCUMENT_AUTHORING if v != "snowflake"),
    )
    dangling = DriftFinding(
        axis="semantic",
        code="dangling_reference",
        identifier="sales.orders.revenue",
        detail="metric references a measure that is gone",
    )
    action = _advisory(dangling, semantic_vendor="snowflake").action
    assert "`semantic" not in action
    assert "edit the semantic definition in its file" in action
    grain = DriftFinding(
        axis="grain",
        code="declared_grain_not_unique",
        identifier="demo.main.orders",
        detail="not unique",
        data={"claim": "primary", "declared_by": "snowflake"},
    )
    assert "change the primary key in its file" in (
        _advisory(grain, semantic_vendor="snowflake").action
    )


def test_a_contradicted_primary_key_names_the_vendor_route():
    """Snowflake's and Cube's primary keys are changed through their own routes."""
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _advisory

    def action(vendor: str) -> str:
        finding = DriftFinding(
            axis="grain",
            code="declared_grain_not_unique",
            identifier="demo.main.orders",
            detail="not unique",
            data={"claim": "primary", "declared_by": vendor},
        )
        return _advisory(finding, semantic_vendor=vendor).action

    assert "`semantic snowflake update`" in action("snowflake")
    assert "`semantic cube update`" in action("cube")


def test_two_added_columns_on_one_table_keep_order_and_emit_yaml_edit():
    """Coalescing equal-offset insertions keeps YAML column order aligned (#2147)."""
    import yaml

    from exmergo_dex_core.cache import ColumnProfile
    from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
    from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed

    path = "models/staging/stg_sessions.yml"
    content = (
        "version: 2\n"
        "models:\n"
        "  - name: stg_sessions\n"
        "    columns:\n"
        "      - name: session_id\n"
        "      - name: user_id\n"
    )
    view = DbtProjectView(
        root=".",
        project_name="web",
        profile_name="web",
        files={path: SourceFile(path=path, content=content, sha256="x")},
    )
    edits = DeclarationEdits(view, None)
    placed = edits.resolve("sessions")
    assert isinstance(placed, Placed), placed

    assert (
        edits.add_column(placed, ColumnProfile(name="country", data_type="VARCHAR"))
        is None
    )
    assert (
        edits.add_column(placed, ColumnProfile(name="device", data_type="VARCHAR"))
        is None
    )

    built = edits.edits()
    assert edits.refused == set()
    assert edits.warnings == []
    assert [e.path for e in built] == [path]
    parsed = yaml.safe_load(built[0].new_content)
    cols = [c["name"] for c in parsed["models"][0]["columns"]]
    assert cols == ["session_id", "user_id", "country", "device"]


def test_disagreement_still_refuses_dropped_or_renamed_column():
    from exmergo_dex_core.cache import ColumnProfile
    from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
    from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed

    path = "models/staging/stg_sessions.yml"
    content = (
        "version: 2\n"
        "models:\n"
        "  - name: stg_sessions\n"
        "    columns:\n"
        "      - name: session_id\n"
        "      - name: user_id\n"
    )
    view = DbtProjectView(
        root=".",
        project_name="web",
        profile_name="web",
        files={path: SourceFile(path=path, content=content, sha256="x")},
    )
    edits = DeclarationEdits(view, None)
    placed = edits.resolve("sessions")
    assert isinstance(placed, Placed), placed
    assert (
        edits.add_column(placed, ColumnProfile(name="country", data_type="VARCHAR"))
        is None
    )

    staged = edits._staged[path]
    dropped = content.replace("      - name: user_id\n", "") + "      - name: country\n"
    assert edits._disagreement(content, dropped, staged) is not None
    renamed = content + "      - name: nation\n"
    assert edits._disagreement(content, renamed, staged) is not None


def test_partial_refusal_reports_finding_is_not_answered_in_full():
    from exmergo_dex_core.maintain.reconcile import Proposal, _drop_empty_proposals

    sql_path = "models/staging/stg_sessions.sql"
    yml_path = "models/staging/stg_sessions.yml"
    proposal = Proposal(
        axis="schema",
        finding_code="column_added",
        identifier="sessions",
        kind="mechanical",
        action="add column 'country'",
        paths=[sql_path, yml_path],
    )
    proposals = [proposal]
    _drop_empty_proposals(proposals, written={sql_path}, refused={yml_path})
    assert proposals[0].kind == "mechanical"
    assert "does not answer the finding in full" in proposals[0].action
    assert yml_path in proposals[0].action


def test_two_added_columns_reconcile_emits_both_files_in_matching_order(maintain_repo):
    """Two `column_added` findings on one table edit SQL & YAML in order (#2147)."""
    import re

    import yaml

    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN device VARCHAR",
        "ALTER TABLE orders ADD COLUMN country VARCHAR",
    )
    _rc, check_payload = maintain_repo.dex("maintain", "check")
    added = [
        f for f in check_payload["data"]["findings"] if f["code"] == "column_added"
    ]
    assert len(added) == 2

    def _check_plan(argv: list[str]) -> None:
        rc, payload = maintain_repo.dex(*argv)
        assert rc == 0 and payload["status"] == "ok"
        diffs = {d["path"]: d for d in payload["diffs"]}
        assert sorted(diffs) == [
            "models/staging/stg_orders.sql",
            "models/staging/stg_orders.yml",
        ]
        assert not any("did not say" in w for w in payload["warnings"])
        # Extract the appended column order from both unified diffs and compare.
        sql_added = [
            re.search(r"\b(device|country)\b", line).group(1)
            for line in diffs["models/staging/stg_orders.sql"]["unified"].splitlines()
            if line.startswith("+")
            and not line.startswith("+++")
            and re.search(r"\b(device|country)\b", line)
        ]
        yml_added = [
            re.search(r"-\s*name:\s*(device|country)\b", line).group(1)
            for line in diffs["models/staging/stg_orders.yml"]["unified"].splitlines()
            if line.startswith("+")
            and re.search(r"-\s*name:\s*(device|country)\b", line)
        ]
        assert sql_added == yml_added
        assert set(yml_added) == {"device", "country"}

    _check_plan(["maintain", "reconcile"])
    _check_plan(
        [
            "maintain",
            "reconcile",
            *[arg for f in added for arg in ("--finding", f["finding_id"])],
        ]
    )
    # Apply the default plan and confirm YAML parses cleanly with both columns.
    _rc, final = maintain_repo.dex("maintain", "reconcile")
    maintain_repo.dex("transform", "apply", final["data"]["plan_id"])
    parsed = yaml.safe_load(
        (maintain_repo.root / "models" / "staging" / "stg_orders.yml").read_text()
    )
    cols = [c["name"] for c in parsed["models"][0]["columns"]]
    assert (
        cols[-2:] == [c for c in cols if c in {"device", "country"}]
        and len({c for c in cols if c in {"device", "country"}}) == 2
    )


# --- #2213: a staging model counts only where its source() is the relation ------

_DDL = {
    "column_dropped": "ALTER TABLE {table} DROP status",
    "column_added": "ALTER TABLE {table} ADD COLUMN discount DOUBLE",
}


def _declare_source(repo, name: str, schema: str, table: str, **fields: str) -> None:
    path = repo.root / "models" / "staging" / "_dex_sources.yml"
    extra = "".join(f"        {key}: {value}\n" for key, value in fields.items())
    path.write_text(
        path.read_text(encoding="utf-8")
        + f'  - name: {name}\n    schema: "{schema}"\n    tables:\n'
        + f"      - name: {table}\n{extra}",
        encoding="utf-8",
    )


def _with_legacy_orders(repo, schema: str = "legacy") -> None:
    """A second `orders` in schema `legacy`, which stg_orders reads instead."""

    repo.sql(
        "CREATE SCHEMA legacy", "CREATE TABLE legacy.orders AS SELECT * FROM orders"
    )
    _declare_source(repo, "legacy", schema, "orders")
    _edit_sql(repo, "source('main', 'orders')", "source('legacy', 'orders')")


def _schema_proposals(payload: dict, code: str) -> list[dict]:
    return [p for p in payload["data"]["proposals"] if p["finding_code"] == code]


@pytest.mark.parametrize("code", sorted(_DDL))
def test_a_same_named_table_in_another_source_leaves_the_model_alone(
    maintain_repo, code
):
    _with_legacy_orders(maintain_repo)

    payload = _reconcile_after(maintain_repo, _DDL[code].format(table="main.orders"))

    assert [d["path"] for d in payload["diffs"]] == []
    (proposal,) = _schema_proposals(payload, code)
    assert proposal["kind"] == "advisory"
    assert proposal["reason_code"] == "model_not_found"
    assert proposal["identifier"].endswith("main.orders")


@pytest.mark.parametrize("code", sorted(_DDL))
def test_the_source_the_model_reads_still_gets_its_plan(maintain_repo, code):
    _with_legacy_orders(maintain_repo)

    payload = _reconcile_after(maintain_repo, _DDL[code].format(table="legacy.orders"))

    assert payload["data"]["mechanical_count"] >= 1
    assert _STG_SQL in {d["path"] for d in payload["diffs"]}


def test_a_source_whose_identifier_differs_from_its_name_gets_its_plan(
    maintain_repo,
):
    """stg_orders_v2 reads source('shop', 'orders'), declared as `orders_v2`."""

    maintain_repo.sql("CREATE TABLE orders_v2 AS SELECT * FROM orders")
    _declare_source(maintain_repo, "shop", "main", "orders", identifier="orders_v2")
    staged = maintain_repo.root / _STG_SQL
    v2 = maintain_repo.root / "models" / "staging" / "stg_orders_v2.sql"
    v2.write_text(
        staged.read_text(encoding="utf-8").replace(
            "source('main', 'orders')", "source('shop', 'orders')"
        ),
        encoding="utf-8",
    )

    payload = _reconcile_after(maintain_repo, "ALTER TABLE orders_v2 DROP status")

    assert "models/staging/stg_orders_v2.sql" in {d["path"] for d in payload["diffs"]}
    assert (
        "-        status,"
        in _diff(payload, "models/staging/stg_orders_v2.sql")["unified"]
    )


def test_a_source_schema_written_in_jinja_is_advisory(maintain_repo):
    _with_legacy_orders(maintain_repo, schema="{{ var('legacy_schema', 'legacy') }}")

    payload = _reconcile_after(maintain_repo, "ALTER TABLE legacy.orders DROP status")

    assert _STG_SQL not in {d["path"] for d in payload["diffs"]}
    (proposal,) = _schema_proposals(payload, "column_dropped")
    assert proposal["kind"] == "advisory"
    assert proposal["reason_code"] == "model_not_found"
