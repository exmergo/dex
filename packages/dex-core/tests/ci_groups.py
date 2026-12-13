"""How CI splits the suite into groups that run as parallel jobs.

The one source of truth for the split: ci.yml builds its matrix from
``GROUPS`` (through ``scripts/check_test_groups.py matrix``) rather than listing
the groups itself, and the same script checks afterwards that the groups that
ran add up to the whole suite. Stdlib only, because that script reads this file
without installing the package.

A test belongs to a group by its file unless a prefix names the test itself.
Each named group lists prefixes relative to ``packages/dex-core``: a path
prefix (a directory, a file, or the start of a file name) takes every test in
the files it matches, and ``file::test_name`` takes that one test and its
parameters, never a longer name it happens to begin. The longest prefix that
matches decides, so a single slow file can be carved out of a directory another
group holds, and a slow test out of its file. Cut a file test by test only when
it holds no module- or class-scoped fixture, or that fixture is built once in
every group the file's tests run in. The catch-all takes every test no prefix
names. That is what keeps a new test file from falling between the groups: it
lands in the catch-all until someone moves it, and it runs either way.

Rebalance by moving prefixes when one job becomes the long pole (each job
prints its slowest tests and uploads JUnit timings). One prefix may not sit in
two groups, which ``tests/test_ci_groups.py`` holds.

Every group runs on every supported Python, and a job is held to five minutes
including setup (about a minute of checkout and sync), so each group is cut to
at most about three minutes of tests on the slowest interpreter. The figures
beside the groups below are seconds of test time from the 2026-11-09 run, the
slowest of the four Pythons. Real dbt subprocesses dominate; keep those
acceptance tests intact and split them rather than trimming them.
"""

from __future__ import annotations

CATCH_ALL = "rest"

_T = "tests/transform/"
_O = "tests/orchestration/"
_INPUTS = f"{_O}test_build_through_dagster_inputs.py"


def _tests(file: str, *names: str) -> tuple[str, ...]:
    """Prefixes naming single tests of ``file`` (relative to ``tests/transform``)."""

    return tuple(f"{_T}{file}::{name}" for name in names)


def _cut(file: str, *names: str) -> tuple[str, ...]:
    """Prefixes naming single tests of ``file`` (relative to the package)."""

    return tuple(f"{file}::{name}" for name in names)


GROUPS: dict[str, tuple[str, ...]] = {
    # Real mutation runs, one file each; coverage is split by test (229s).
    "mutation-coverage": (f"{_T}test_mutation_coverage.py",),  # 136s
    "mutation-coverage-strength": _tests(  # 93s
        "test_mutation_coverage.py",
        "test_a_stronger_suite_catches_more_planted_defects",
    ),
    "mutation-equivalence": (f"{_T}test_mutation_equivalence.py",),  # 168s
    "mutation-downstream": (f"{_T}test_mutation_downstream.py",),  # 192s
    "mutation-incremental": (f"{_T}test_mutation_incremental.py",),  # 103s
    "mutation-versions": (f"{_T}test_mutation_versions.py",),
    "transform-build": (  # 148s
        f"{_T}test_build",
        f"{_T}test_previous_build",
        f"{_T}test_artifact_runtime",
        f"{_T}test_macro.py",
    ),
    # Cold reinstalls (261s in one file), split by test.
    "transform-deps": (  # 126s
        f"{_T}test_cold_deps.py",
        f"{_T}test_deps.py",
        f"{_T}test_guarded_deps.py",
        f"{_T}test_prerequisites.py",
        f"{_T}test_packages_install_path_readers.py",
    ),
    "transform-deps-cold": _tests(  # 138s
        "test_cold_deps.py",
        "test_an_edit_under_dbt_packages_passes_warm_and_is_lost_cold",
        "test_an_override_gives_way_to_a_repair_of_the_projects_own_data",
        "test_cold_artifacts_stay_apart_from_the_last_ordinary_build",
        "test_a_skipped_report_with_a_stale_relation_is_not_built",
        "test_a_plan_that_breaks_a_model_is_not_called_preexisting",
        "test_a_prose_population_is_named_apart_from_a_measured_one",
        "test_a_relative_local_package_keeps_the_lockfile_of_the_others",
    ),
    "transform-edits": (  # 172s
        f"{_T}test_seed_",
        f"{_T}test_snapshot_edit.py",
        f"{_T}test_analysis_edit.py",
        f"{_T}test_singular_test_edit.py",
    ),
    "transform-control-flow": (f"{_T}test_control_flow_compile.py",),  # 163s
    # Multi-build feature-flag cases, each real-dbt file in its own jobs.
    "transform-retirement": (f"{_T}test_retirement",),  # 110s
    "transform-retirement-intentions": _tests(  # 118s
        "test_retirement_build.py",
        "test_each_intention_verifies_from_the_same_project",
    ),
    "transform-retirement-scoped": (f"{_T}test_retirement_scoped.py",),  # 177s
    # Plan-time retirement contracts compile both branches (291s), split by test.
    "transform-retirement-plan": (f"{_T}test_retirement_plan.py",),  # 150s
    "transform-retirement-plan-b": _tests(  # 141s
        "test_retirement_plan.py",
        "test_the_mirror_failure_is_caught_too",
        "test_a_contract_naming_the_wrong_branch_is_caught",
        "test_a_join_kept_without_its_column_is_caught",
        "test_an_unread_cte_and_an_orphaned_model_are_named",
        "test_a_removed_column_still_read_downstream_is_named",
        "test_a_semantic_or_schema_reference_to_a_removed_column_is_named",
        "test_a_stale_plan_is_not_compared_and_a_conflict_is_not_overwritten",
    ),
    # Toggle builds (398s in one file), split by test.
    "transform-toggle": (f"{_T}test_toggle_build.py",),  # 132s
    "transform-toggle-compare": _tests(  # 118s
        "test_toggle_build.py",
        "test_compare_refuses_a_parent_that_moves_with_the_flag",
        "test_compare_refuses_a_parent_only_the_on_branch_reads",
    ),
    "transform-toggle-producers": _tests(  # 149s
        "test_toggle_build.py",
        "test_every_producer_gated_is_satisfied_and_builds_clean",
        "test_an_off_build_of_the_mart_only_plan_is_contradicted",
        "test_an_on_build_keeps_every_producer",
        "test_a_gated_select_list_a_macro_read_and_a_disabled_model",
    ),
    # Native model versions on real dbt: several cold builds and a promotion.
    "transform-versions": (f"{_T}test_model_versions_build.py",),  # 70s
    "transform-refactor": (  # 94s
        f"{_T}test_refactor",
        f"{_T}test_multiset_compare.py",
    ),
    # transform compare on real dbt (245s in one file), split by test.
    "transform-compare": (f"{_T}test_transform_compare.py",),  # 125s
    "transform-compare-b": _tests(  # 120s
        "test_transform_compare.py",
        "test_no_plan_id_names_the_plan_compared",
        "test_a_rename_needs_a_mapping_and_declares_itself_with_one",
        "test_an_accepted_type_change_still_compares_its_rows",
        "test_a_macro_edit_that_moves_an_untouched_parent_is_not_checked",
        "test_the_issues_join_extraction_is_caught_through_a_same_plan_intermediate",
        "test_a_positive_refactor_is_equivalent_on_the_compared_inputs",
        "test_a_rewritten_parent_is_inlined_on_both_sides",
        "test_a_key_gives_per_key_counts",
    ),
    "transform-compare-expect": (  # 126s
        f"{_T}test_transform_compare_expect.py",
        f"{_T}test_expected_change.py",
    ),
    # Contracts and semantic derivation (308s on 2026-11-26, Python 3.11),
    # split three ways: the derivation file alone, its cross-mart naming
    # cases by test, and the rest of the contracts.
    "transform-semantic-derivation": (f"{_T}test_semantic_derivation.py",),  # 87s
    "transform-semantic-derivation-names": _tests(  # 129s
        "test_semantic_derivation.py",
        "test_a_child_joins_the_renamed_entity_of_a_parent_derived_in_the_same_plan",
        "test_a_replacement_name_stays_clear_of_another_mart_in_the_plan",
        "test_marts_that_reference_each_other_join_by_final_entity_names",
        "test_a_settled_primary_name_holds_whichever_mart_derives_first",
        "test_two_settled_primary_names_never_meet",
        "test_a_reference_to_a_non_grain_column_joins_the_same_name_in_a_cycle",
        "test_a_numbered_entity_never_takes_a_parent_join_name",
        "test_a_foreign_key_joins_a_parent_column_that_is_itself_a_planned_foreign_key",
        "test_foreign_keys_that_only_reference_each_other_are_not_derived",
        "test_a_foreign_key_to_an_anchored_entity_this_model_holds_is_not_derived",
        "test_a_fallback_that_only_shares_an_authored_name_does_not_propagate",
        "test_a_foreign_key_to_a_planned_mart_that_derives_nothing_is_not_derived",
    ),
    "transform-contracts": (  # 92s
        f"{_T}test_semantic",
        f"{_T}test_native_",
        f"{_T}test_parse.py",
        f"{_T}test_declar",
        f"{_T}test_contradictions.py",
    ),
    "transform-frames": (  # 160s
        f"{_T}test_mutation_interval_frames.py",
        f"{_T}test_portable_plan.py",
    ),
    "transform-packages": (  # 133s
        f"{_T}test_package_override_introspection.py",
        f"{_T}test_package_documented_override.py",
        f"{_T}test_package_parent_build.py",
        f"{_T}test_init.py",
    ),
    "transform-scaffold": (  # 98s
        f"{_T}test_scaffold.py",
        f"{_T}test_unit_test_scaffold_incremental.py",
        f"{_T}test_unit_tests.py",
    ),
    # Generated tests held to maintain verify on real dbt (189s in one file),
    # split by test. Figures below from the 2026-11-20 run, Python 3.11.
    "transform-parity": (  # 154s
        f"{_T}test_generated_parity.py",
        f"{_T}test_unit_range.py",
        f"{_T}test_unique_combination.py",
    ),
    "transform-parity-b": (  # 160s
        *_tests(
            "test_generated_parity.py",
            "test_the_plan_writes_the_shipped_macro_beside_the_rendered_test",
            "test_the_plan_writes_the_population_filter_macro",
            "test_a_macro_that_lets_a_null_into_an_includes_list_fails_the_harness",
            "test_the_parent_rows_agree_and_the_plan_writes_their_macro",
            "test_a_macro_that_ignores_the_filters_fails_the_harness",
            "test_a_left_join_read_as_optional_despite_its_references_fails_the_harness",
            "test_the_unit_rows_agree_and_a_percent_renders_nothing",
        ),
        f"{_T}test_generated_tests.py",
        f"{_T}test_change_scope.py",
    ),
    # dex_join_coverage (#1456): its parity rows and its own file.
    "transform-parity-join": (
        *_tests(
            "test_generated_parity.py",
            "test_the_join_rows_agree_and_a_left_join_renders_nothing",
            "test_a_macro_reading_the_output_misses_the_inner_join_and_fails_the_harness",
            "test_a_macro_ignoring_the_filter_fails_the_harness",
        ),
        f"{_T}test_join_coverage_render.py",
    ),
    # dex_referenced_key (#1457): its parity row and its own file.
    "transform-parity-referenced": (
        *_tests(
            "test_generated_parity.py",
            "test_the_referenced_key_row_agrees_and_renders_on_the_parent",
            "test_a_macro_counting_null_keys_fails_the_harness_on_the_clean_parent",
        ),
        f"{_T}test_referenced_key.py",
    ),
    # dex_temporal_contract (#1458): its parity rows and its own file, whose
    # macro cases each run a dbt build.
    "transform-parity-temporal": (
        *_tests(
            "test_generated_parity.py",
            "test_the_temporal_rows_agree_and_the_plan_writes_their_macro",
            "test_a_temporal_macro_returning_a_flag_fails_the_harness",
        ),
        f"{_T}test_temporal_contract_render.py",
    ),
    # dex_freshness (#1460): its parity rows and its own file, whose macro
    # cases each run a dbt build.
    "transform-parity-freshness": (
        *_tests(
            "test_generated_parity.py",
            "test_the_freshness_rows_agree_and_the_plan_writes_their_macro",
            "test_a_freshness_macro_reading_an_empty_model_as_fresh_fails_the_harness",
            "test_a_freshness_macro_reading_the_limit_as_exclusive_fails_the_harness",
        ),
        f"{_T}test_freshness.py",
        # What each generated test costs per production run (#1462).
        f"{_T}test_generated_test_cost.py",
    ),
    # dex_continuity (#1461): its parity rows, its planted macros, and its own
    # file, whose last cases each run a dbt build.
    "transform-parity-continuity": (
        *_tests(
            "test_generated_parity.py",
            "test_the_continuity_rows_hold_and_the_plan_writes_their_macro",
            "test_a_continuity_macro_counting_empty_buckets_fails_on_the_count",
            "test_a_continuity_macro_counting_an_edge_fails_on_the_clean_fixture",
        ),
        f"{_T}test_continuity.py",
    ),
    "transform-e2e": (  # 148s
        f"{_T}test_package_repair_e2e.py",
        f"{_T}test_test_only_plan_e2e.py",
    ),
    "transform-impact": (  # 171s
        f"{_T}test_population_delta_build.py",
        f"{_T}test_introduced_findings_e2e.py",
        f"{_T}test_downstream_impact_e2e.py",
    ),
    "transform-population": (  # 147s
        f"{_T}test_population_filter.py",
        f"{_T}test_parent_population.py",
        f"{_T}test_row_attribution.py",
        f"{_T}test_identifier_conversion.py",
    ),
    # Elementary monitors written from declarations (146s), and the PII
    # stamps and tags (154s), each a dbt parse per case.
    "transform-monitors": (f"{_T}test_monitors.py",),  # 146s
    "transform-pii": (f"{_T}test_pii_",),  # 154s
    # Planning and the fast mutation command doubles; also catches every new
    # transform file by default.
    "transform": (_T,),  # 82s
    # Explore and maintain (654s on 2026-11-26, Python 3.12), split by file.
    "explore": ("tests/explore/", "tests/demo/"),  # 125s
    "maintain-incidents": (  # 157s
        "tests/maintain/test_elementary_incidents.py",
        "tests/maintain/test_incident_sources.py",
        "tests/maintain/test_dagster_incidents.py",
    ),
    "maintain-coverage": (  # 134s
        "tests/maintain/test_coverage_refresh.py",
        "tests/maintain/test_coverage_strength.py",
    ),
    "maintain-diagnose": (  # 105s, plus 20s for the cause kinds (#1476)
        "tests/maintain/test_diagnose.py",
        "tests/maintain/test_diagnose_kinds.py",
        "tests/maintain/test_coverage_dbt.py",
    ),
    "maintain": ("tests/maintain/",),  # 132s
    "packaging": ("tests/test_packaging.py",),  # 58s
    # The native semantic vendors (141s on 2026-11-26, Python 3.11).
    "semantic-vendors": (
        "tests/cube_vendor/",
        "tests/metric_views_vendor/",
        "tests/ossie/",
        "tests/semantic_views_vendor/",
        "tests/slayer_vendor/",
    ),
    # Connectors, guards, storage, top-level contracts, integration (skipped
    # without credentials), and any new test directory.
    # The orchestration fixture (tests/orchestration/, #1719): real Dagster and
    # real dbt over the demo warehouse, run here since DEX_TEST_ORCHESTRATION is
    # set on the test step. It took seventeen minutes as one job (2026-12-13,
    # 3.14); the figures are seconds from that run. Each module builds its
    # fixture variants once per group (`built`, module-scoped, a `dbt parse`
    # each), so a file is cut test by test only where its tests pay for it.
    "orchestration-build-inputs": (_INPUTS,),  # 128s
    "orchestration-build-interrupts": _cut(  # 122s
        _INPUTS,
        "test_a_dbt_that_outlives_the_cap_is_stopped_and_the_build_says_so",
        "test_ctrl_c_during_the_run_stops_dbt_and_the_build_says_so",
        "test_ctrl_c_before_any_step_runs_stops_the_build_and_the_build_says_so",
        "test_a_run_that_fails_after_dbt_exits_0_is_a_failed_build",
        "test_a_run_that_succeeds_after_dbt_exits_0_is_a_successful_build",
        "test_a_hanging_dbt_is_stopped_at_the_cap",
        "test_a_dbt_that_ignores_the_interrupt_does_not_outlive_the_build",
        "test_a_versioned_model_is_named_by_its_label",
    ),
    "orchestration-build-through": (  # 116s
        f"{_O}test_build_through_dagster.py",
        f"{_O}test_dagster_reader.py",
        f"{_O}test_dagster_incident_source.py",
    ),
    "orchestration-scheduled-checks": (f"{_O}test_scheduled_checks.py",),  # 117s
    "orchestration-load-check": (f"{_O}test_plan_load_check.py",),  # 107s
    "orchestration-component": (f"{_O}test_component.py",),  # 100s
    "orchestration-partitions": (  # 112s
        f"{_O}test_partitions.py",
        f"{_O}test_eject.py",
    ),
    "orchestration-sensors": (  # 97s
        f"{_O}test_diagnosis_sensor.py",
        f"{_O}test_observation_sensor.py",
        f"{_O}test_derived_schedule.py",
    ),
    # The fixture itself, edits, init, variants and the schedule file (130s).
    "orchestration": (_O,),
    CATCH_ALL: (),  # 118s
}


def matches(nodeid: str, prefix: str) -> bool:
    """Whether ``prefix`` names ``nodeid`` (a test id or a bare file path)."""

    if not nodeid.startswith(prefix):
        return False
    if "::" not in prefix:
        return True
    # A test prefix names that test and its parameters, not a longer name.
    rest = nodeid[len(prefix) :]
    return not rest or rest[0] in "[:"


def group_of(nodeid: str) -> str:
    """The group the test ``nodeid`` (relative, ``/``-separated) runs in.

    A bare file path answers for the tests no ``file::test`` prefix carves out.
    """

    found = [
        (len(prefix), name)
        for name, prefixes in GROUPS.items()
        for prefix in prefixes
        if matches(nodeid, prefix)
    ]
    return max(found)[1] if found else CATCH_ALL
