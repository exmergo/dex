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
prints its slowest tests and its group's time, and uploads JUnit timings). One
prefix may not sit in two groups, which ``tests/test_ci_groups.py`` holds.

Every group runs on the oldest and the newest supported Python on each push to
a pull request, and on every supported Python in the merge queue (``PYTHONS``,
``PER_PUSH`` and ``pythons_for`` below).

A group's time is its pytest run, from collection to the last teardown, which
its report records as ``seconds``. Checkout and sync are not counted: a cold
cache adds minutes to a job and says nothing about how a group is cut. CI holds
that time to two limits (``scripts/check_test_groups.py time``, a step of every
group's job): past five minutes the job carries a warning naming the group, and
past ten it fails. ``timeout-minutes`` in ci.yml is over both, and is there to
stop a job that hangs.

One runner is a third slower than the next, so a group is cut to about three
minutes, and cut again once its slowest run passes four. The figures beside the
groups below are seconds of a group's run: its tests on the slowest of eight
runs (two merge-queue runs of 2026-12-28, four Pythons each) plus the 43
seconds a group spends collecting the suite. Real dbt subprocesses dominate;
keep those acceptance tests intact and split them rather than trimming them.
"""

from __future__ import annotations

CATCH_ALL = "rest"

_T = "tests/transform/"
_O = "tests/orchestration/"
_INPUTS = f"{_O}test_build_through_dagster_inputs.py"
_COMPONENT = f"{_O}test_component.py"
_SCHEDULED = f"{_O}test_scheduled_checks.py"
_LOAD_CHECK = f"{_O}test_plan_load_check.py"
_BY_TAG = f"{_O}test_exclude_by_tag.py"
_FIRST_INPUTS = f"{_O}test_first_full_refresh_inputs.py"
_JOB_REACH = f"{_O}test_job_reach.py"
_POOLS = f"{_O}test_pools.py"


def _tests(file: str, *names: str) -> tuple[str, ...]:
    """Prefixes naming single tests of ``file`` (relative to ``tests/transform``)."""

    return tuple(f"{_T}{file}::{name}" for name in names)


def _cut(file: str, *names: str) -> tuple[str, ...]:
    """Prefixes naming single tests of ``file`` (relative to the package)."""

    return tuple(f"{file}::{name}" for name in names)


GROUPS: dict[str, tuple[str, ...]] = {
    # Real mutation runs, one file each; coverage is split by test.
    "mutation-coverage": (f"{_T}test_mutation_coverage.py",),  # 182s
    "mutation-coverage-strength": _tests(  # 139s
        "test_mutation_coverage.py",
        "test_a_stronger_suite_catches_more_planted_defects",
    ),
    # Equivalence (265s in one file on the 2026-12-29 pull request run), split
    # by test.
    "mutation-equivalence": (f"{_T}test_mutation_equivalence.py",),  # 132s
    "mutation-equivalence-b": _tests(  # 129s
        "test_mutation_equivalence.py",
        "test_survivors_are_labelled_by_what_the_dev_data_can_tell_apart",
        "test_a_model_that_does_not_reproduce_itself_is_caught_by_the_self_check",
    ),
    # Downstream routing in one file, split by test.
    "mutation-downstream": (f"{_T}test_mutation_downstream.py",),  # 132s
    "mutation-downstream-routing": _tests(  # 137s
        "test_mutation_downstream.py",
        "test_a_model_with_only_downstream_tests_is_measured",
        "test_a_versioned_downstream_model_is_routed_by_its_version_label",
    ),
    "mutation-incremental": (f"{_T}test_mutation_incremental.py",),  # 141s
    "mutation-versions": (f"{_T}test_mutation_versions.py",),  # 153s
    "transform-build": (  # 188s
        f"{_T}test_build",
        f"{_T}test_previous_build",
        f"{_T}test_artifact_runtime",
        f"{_T}test_macro.py",
    ),
    # Cold reinstalls in one file, split by test.
    "transform-deps": (  # 152s
        f"{_T}test_cold_deps.py",
        f"{_T}test_deps.py",
        f"{_T}test_guarded_deps.py",
        f"{_T}test_prerequisites.py",
        f"{_T}test_packages_install_path_readers.py",
    ),
    "transform-deps-cold": _tests(  # 168s
        "test_cold_deps.py",
        "test_an_edit_under_dbt_packages_passes_warm_and_is_lost_cold",
        "test_an_override_gives_way_to_a_repair_of_the_projects_own_data",
        "test_cold_artifacts_stay_apart_from_the_last_ordinary_build",
        "test_a_skipped_report_with_a_stale_relation_is_not_built",
        "test_a_plan_that_breaks_a_model_is_not_called_preexisting",
        "test_a_prose_population_is_named_apart_from_a_measured_one",
        "test_a_relative_local_package_keeps_the_lockfile_of_the_others",
    ),
    "transform-edits": (  # 186s
        f"{_T}test_seed_",
        f"{_T}test_snapshot_edit.py",
        f"{_T}test_analysis_edit.py",
        f"{_T}test_singular_test_edit.py",
    ),
    "transform-control-flow": (f"{_T}test_control_flow_compile.py",),  # 167s
    # Multi-build feature-flag cases, each real-dbt file in its own jobs.
    "transform-retirement": (f"{_T}test_retirement",),  # 154s
    "transform-retirement-intentions": _tests(  # 161s
        "test_retirement_build.py",
        "test_each_intention_verifies_from_the_same_project",
    ),
    "transform-retirement-scoped": (f"{_T}test_retirement_scoped.py",),  # 217s
    # Plan-time retirement contracts compile both branches, split by test.
    "transform-retirement-plan": (f"{_T}test_retirement_plan.py",),  # 197s
    "transform-retirement-plan-b": _tests(  # 193s
        "test_retirement_plan.py",
        "test_the_mirror_failure_is_caught_too",
        "test_a_contract_naming_the_wrong_branch_is_caught",
        "test_a_join_kept_without_its_column_is_caught",
        "test_an_unread_cte_and_an_orphaned_model_are_named",
        "test_a_removed_column_still_read_downstream_is_named",
        "test_a_semantic_or_schema_reference_to_a_removed_column_is_named",
        "test_a_stale_plan_is_not_compared_and_a_conflict_is_not_overwritten",
    ),
    # Toggle builds in one file, split by test.
    "transform-toggle": (f"{_T}test_toggle_build.py",),  # 144s
    "transform-toggle-compare": _tests(  # 162s
        "test_toggle_build.py",
        "test_compare_refuses_a_parent_that_moves_with_the_flag",
        "test_compare_refuses_a_parent_only_the_on_branch_reads",
    ),
    "transform-toggle-producers": _tests(  # 167s
        "test_toggle_build.py",
        "test_every_producer_gated_is_satisfied_and_builds_clean",
        "test_an_off_build_of_the_mart_only_plan_is_contradicted",
        "test_an_on_build_keeps_every_producer",
    ),
    # What still reads a governed column with the flag off: a model that does
    # not compile, a semantic definition, a test and a macro read.
    "transform-toggle-readers": _tests(  # 158s
        "test_toggle_build.py",
        "test_one_model_that_does_not_compile_leaves_the_rest_judged",
        "test_a_semantic_definition_over_a_governed_column_is_named",
        "test_a_test_still_running_off_on_a_governed_column_is_named",
        "test_a_gated_select_list_a_macro_read_and_a_disabled_model",
    ),
    # Native model versions on real dbt: several cold builds and a promotion.
    "transform-versions": (f"{_T}test_model_versions_build.py",),  # 118s
    "transform-refactor": (  # 140s
        f"{_T}test_refactor",
        f"{_T}test_multiset_compare.py",
    ),
    # transform compare on real dbt in one file, split by test.
    "transform-compare": (f"{_T}test_transform_compare.py",),  # 166s
    "transform-compare-b": _tests(  # 151s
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
    # Seed, project and profiles edits beside the compared model, and the dev
    # file a second connection holds.
    "transform-compare-c": _tests(  # 179s
        "test_transform_compare.py",
        "test_a_seed_edit_blocks_a_model_below_it_and_names_the_seed",
        "test_a_seed_edit_does_not_block_a_model_that_does_not_read_it",
        "test_a_proposal_that_stops_reading_the_seed_is_compared",
        "test_a_project_edit_that_moves_an_untouched_parent_is_not_checked",
        "test_a_regenerated_feature_compares_the_one_model_it_changes",
        "test_a_profiles_edit_beside_a_model_rewrite_is_compared_through_ancestors",
        "test_a_verified_build_releases_the_dev_file_for_a_second_engine",
        "test_a_dev_file_another_connection_holds_is_reported_as_locked",
    ),
    "transform-compare-expect": (  # 176s
        f"{_T}test_transform_compare_expect.py",
        f"{_T}test_expected_change.py",
    ),
    # Contracts and semantic derivation (308s on 2026-11-26, Python 3.11),
    # split three ways: the derivation file alone, its cross-mart naming
    # cases by test, and the rest of the contracts.
    "transform-semantic-derivation": (f"{_T}test_semantic_derivation.py",),  # 126s
    "transform-semantic-derivation-names": _tests(  # 161s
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
    "transform-contracts": (  # 136s
        f"{_T}test_semantic",
        f"{_T}test_native_",
        f"{_T}test_parse.py",
        f"{_T}test_declar",
        f"{_T}test_contradictions.py",
    ),
    # Planning and the schedule it derives, out of the catch-all by file: the
    # orchestration edit kind, the schedule and its jobs, and plans.
    "transform-orchestration-yml": (  # 175s
        f"{_T}test_orchestration_yml",
        f"{_T}test_init_orchestrator.py",
    ),
    "transform-schedule": (  # 161s
        f"{_T}test_job_reach.py",
        f"{_T}test_plan_load_check.py",
        f"{_T}test_schedule_derivation",
        f"{_T}test_scheduled_checks_job.py",
        f"{_T}test_plan_schedule_view.py",
    ),
    "transform-plan": (  # 138s
        f"{_T}test_plan.py",
        f"{_T}test_date_format.py",
        f"{_T}test_partitions_declaration.py",
        f"{_T}test_watched_build.py",
    ),
    "transform-frames": (  # 197s
        f"{_T}test_mutation_interval_frames.py",
        f"{_T}test_portable_plan.py",
    ),
    "transform-packages": (  # 188s
        f"{_T}test_package_override_introspection.py",
        f"{_T}test_package_documented_override.py",
        f"{_T}test_package_parent_build.py",
        f"{_T}test_init.py",
    ),
    "transform-scaffold": (  # 140s
        f"{_T}test_scaffold.py",
        f"{_T}test_unit_test_scaffold_incremental.py",
        f"{_T}test_unit_tests.py",
    ),
    # The partition window (#1739): plans and builds on real dbt, split by
    # test: the hour grain and the project's window vars run with the builds.
    "transform-partition-window": (f"{_T}test_partition_window",),  # 174s
    "transform-partition-window-b": (  # 184s
        *_tests(
            "test_partition_window.py",
            "test_an_hour_grain_on_a_date_cast_is_refused_and_a_timestamp_plans",
            "test_an_hour_grain_on_an_unread_type_is_a_warning",
            "test_an_hour_grain_over_a_source_identifier_refuses_a_date_and_plans_a_timestamp",
            "test_an_hour_grain_on_a_yaml_date_is_refused_and_a_datetime_plans",
            "test_a_retained_hour_grain_reads_the_cache_and_refuses_a_date",
            "test_plan_warns_only_about_the_root_projects_window_vars",
            "test_the_project_vars_warning_says_how_replay_counts_the_test",
            "test_one_project_window_var_is_named_as_the_watermark_arm",
        ),
        f"{_T}test_partition_window_build.py",
    ),
    # Generated tests held to maintain verify on real dbt: one file across
    # these three groups and the six below, split by test.
    "transform-parity": (f"{_T}test_generated_parity.py",),  # 167s
    "transform-parity-b": _tests(  # 182s
        "test_generated_parity.py",
        "test_the_plan_writes_the_shipped_macro_beside_the_rendered_test",
        "test_a_macro_that_lets_a_null_into_an_includes_list_fails_the_harness",
        "test_the_parent_rows_agree_and_the_plan_writes_their_macro",
        "test_a_macro_that_ignores_the_filters_fails_the_harness",
    ),
    "transform-parity-c": _tests(  # 156s
        "test_generated_parity.py",
        "test_a_macro_that_counts_rows_not_keys_fails_on_the_count",
        "test_a_macro_that_counts_groups_not_rows_fails_on_the_count",
        "test_a_broken_macro_for_another_dialect_leaves_duckdb_agreeing",
        "test_a_macro_missing_the_lower_bound_fails_on_the_count",
        "test_a_date_format_macro_reading_the_shape_alone_disagrees",
        "test_a_dialect_the_test_does_not_support_renders_nothing_and_says_so",
        "test_a_macro_that_passes_a_duplicated_key_fails_the_harness",
        "test_the_plan_writes_the_population_filter_macro",
        "test_the_unit_rows_agree_and_a_percent_renders_nothing",
        "test_a_left_join_read_as_optional_despite_its_references_fails_the_harness",
    ),
    # The generated tests' own files: what a plan renders, which cadence a
    # build selects, and the change scope a plan reports.
    "transform-generated-tests": (  # 158s
        f"{_T}test_unit_range.py",
        f"{_T}test_generated_tests.py",
        f"{_T}test_change_scope.py",
    ),
    # dex_join_coverage (#1456): its parity rows and its own file.
    "transform-parity-join": (  # 138s
        *_tests(
            "test_generated_parity.py",
            "test_the_join_rows_agree_and_a_left_join_renders_nothing",
            "test_a_macro_reading_the_output_misses_the_inner_join_and_fails_the_harness",
            "test_a_macro_ignoring_the_filter_fails_the_harness",
        ),
        f"{_T}test_join_coverage_render.py",
    ),
    # dex_referenced_key (#1457): its parity row and its own file, and the
    # other key test's file, the unique combination.
    "transform-parity-referenced": (  # 129s
        *_tests(
            "test_generated_parity.py",
            "test_the_referenced_key_row_agrees_and_renders_on_the_parent",
            "test_a_macro_counting_null_keys_fails_the_harness_on_the_clean_parent",
        ),
        f"{_T}test_referenced_key.py",
        f"{_T}test_unique_combination.py",
    ),
    # dex_temporal_contract (#1458): its parity rows and its own file, whose
    # macro cases each run a dbt build.
    "transform-parity-temporal": (  # 129s
        *_tests(
            "test_generated_parity.py",
            "test_the_temporal_rows_agree_and_the_plan_writes_their_macro",
            "test_a_temporal_macro_returning_a_flag_fails_the_harness",
        ),
        f"{_T}test_temporal_contract_render.py",
    ),
    # dex_freshness (#1460): its parity rows and its own file, whose macro
    # cases each run a dbt build.
    "transform-parity-freshness": (  # 140s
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
    # dex_not_future (#2053): its parity rows and its own file, whose last
    # cases each run a dbt build.
    "transform-parity-not-future": (  # 104s
        *_tests(
            "test_generated_parity.py",
            "test_the_not_future_rows_agree_and_the_plan_writes_their_macro",
            "test_a_not_future_macro_that_disagrees_fails_the_harness",
        ),
        f"{_T}test_not_future.py",
    ),
    # dex_continuity (#1461): its parity rows, its planted macros, and its own
    # file, whose last cases each run a dbt build.
    "transform-parity-continuity": (  # 137s
        *_tests(
            "test_generated_parity.py",
            "test_the_continuity_rows_hold_and_the_plan_writes_their_macro",
            "test_a_continuity_macro_counting_empty_buckets_fails_on_the_count",
            "test_a_continuity_macro_counting_an_edge_fails_on_the_clean_fixture",
        ),
        f"{_T}test_continuity.py",
    ),
    "transform-e2e": (  # 190s
        f"{_T}test_package_repair_e2e.py",
        f"{_T}test_test_only_plan_e2e.py",
    ),
    # What a plan did to rows, on real dbt: the population delta apart from
    # the two end-to-end files.
    "transform-impact": (f"{_T}test_population_delta_build.py",),  # 139s
    "transform-impact-e2e": (  # 145s
        f"{_T}test_introduced_findings_e2e.py",
        f"{_T}test_downstream_impact_e2e.py",
    ),
    "transform-population": (  # 200s
        f"{_T}test_population_filter.py",
        f"{_T}test_parent_population.py",
        f"{_T}test_row_attribution.py",
        f"{_T}test_identifier_conversion.py",
    ),
    # Elementary monitors written from declarations (146s), and the PII
    # stamps and tags (154s), each a dbt parse per case.
    "transform-monitors": (f"{_T}test_monitors.py",),  # 174s
    "transform-pii": (f"{_T}test_pii_",),  # 185s
    # Staging recipes for a declared raw log (#2113): each case a plan and a
    # dbt build, split by test. The file reached the catch-all after the
    # 2026-12-28 runs and took it to 364s; its figures are the pull request
    # run's of 2026-12-29, Python 3.11.
    "transform-raw-log": (f"{_T}test_raw_log_recipes.py",),  # 142s
    "transform-raw-log-b": _tests(  # 148s
        "test_raw_log_recipes.py",
        "test_the_unit_test_of_the_next_run_passes_on_a_correct_model",
        "test_each_recipe_holds_its_rows_through_every_load",
        "test_a_wide_number_keeps_its_row_and_a_broken_payload_fails_the_test",
        "test_a_model_declared_in_another_file_keeps_its_payload_and_unit_tests",
        "test_a_payload_path_after_observed_at_and_a_payload_with_a_space",
        "test_a_project_with_no_test_path_still_scaffolds",
    ),
    # The fast mutation command doubles and what no group above names; also
    # catches every new transform file by default.
    "transform": (_T,),  # 134s
    # Explore and maintain, split by file.
    "explore": ("tests/explore/",),  # 163s
    # dex demo: the project and its commands, and what it writes for Dagster,
    # held without Dagster (#1741).
    "demo": ("tests/demo/",),  # 135s
    "maintain-incidents": (  # 184s
        "tests/maintain/test_elementary_incidents.py",
        "tests/maintain/test_incident_sources.py",
        "tests/maintain/test_dagster_incidents.py",
    ),
    "maintain-coverage": (  # 167s
        "tests/maintain/test_coverage_refresh.py",
        "tests/maintain/test_coverage_strength.py",
    ),
    "maintain-diagnose": (  # 186s
        "tests/maintain/test_diagnose.py",
        "tests/maintain/test_diagnose_kinds.py",
        "tests/maintain/test_coverage_dbt.py",
    ),
    # The rest of maintain, out of its catch-all by file: reconcile, what
    # maintain reads of a schedule, and the snapshot with the drift axes read
    # against it.
    "maintain-reconcile": ("tests/maintain/test_reconcile",),  # 143s
    "maintain-schedule": (  # 169s
        "tests/maintain/test_diagnose_schedule_repair.py",
        "tests/maintain/test_diagnose_arrival.py",
        "tests/maintain/test_deadline_risk.py",
        "tests/maintain/test_coverage_schedule.py",
        "tests/maintain/test_verify_orchestration.py",
        "tests/maintain/test_orchestration_drift.py",
    ),
    "maintain-drift": (  # 152s
        "tests/maintain/test_snapshot",
        "tests/maintain/test_shape_drift.py",
        "tests/maintain/test_values_free_drift.py",
        "tests/maintain/test_declaration_drift.py",
        "tests/maintain/test_unreadable_drift.py",
        "tests/maintain/test_raw_log_drift.py",
        "tests/maintain/test_schema.py",
        "tests/maintain/test_grain.py",
    ),
    "maintain": ("tests/maintain/",),  # 177s
    "packaging": ("tests/test_packaging.py",),  # 119s
    # The native semantic vendors (141s on 2026-11-26, Python 3.11).
    "semantic-vendors": (  # 188s
        "tests/cube_vendor/",
        "tests/metric_views_vendor/",
        "tests/ossie/",
        "tests/semantic_views_vendor/",
        "tests/slayer_vendor/",
    ),
    # The safety spine, values-free mode, the cost guards, adapters, storage
    # and the mirror, out of the catch-all.
    "guards": (  # 144s
        "tests/guards/",
        "tests/adapters/",
        "tests/storage/",
        "tests/mirror/",
        "tests/test_safety_spine.py",
        "tests/test_values_free",
    ),
    # The orchestration fixture (tests/orchestration/, #1719): real Dagster and
    # real dbt over the demo warehouse, run here since DEX_TEST_ORCHESTRATION is
    # set on the test step, where each dbt run is slower than in a job that
    # installs only DuckDB and Dagster. Each module builds its fixture variants
    # once per group (`built`, module-scoped, a `dbt parse` each), so a file
    # cut test by test pays that again in each of its groups.
    "orchestration-build-inputs": (_INPUTS,),  # 170s
    "orchestration-build-inputs-b": _cut(  # 175s
        _INPUTS,
        "test_a_dbt_that_outlives_the_cap_is_stopped_and_the_build_says_so",
        "test_a_run_that_succeeds_after_dbt_exits_0_is_a_successful_build",
        "test_a_second_asset_over_a_dbt_key_is_refused",
        "test_a_team_defs_file_that_raises_is_refused_naming_the_file",
        "test_an_unapplied_plan_builds_the_tree_as_a_plain_build_does_and_says_so",
        "test_dbt_ran_on_the_dev_target_with_the_builds_flags",
        "test_select_naming_none_of_the_plans_selection_is_refused",
    ),
    "orchestration-build-inputs-c": _cut(  # 176s
        _INPUTS,
        "test_a_component_over_another_dbt_project_is_refused",
        "test_a_dex_error_a_team_file_raises_is_withheld_like_any_other",
        "test_a_hanging_dbt_is_stopped_at_the_cap",
        "test_a_plan_with_orchestration_off_builds_as_it_always_has",
        "test_a_run_that_fails_after_dbt_exits_0_is_a_failed_build",
        "test_ctrl_c_during_the_run_stops_dbt_and_the_build_says_so",
        "test_the_run_runs_only_dbt_no_team_check_and_no_metadata_query",
    ),
    # What a team's defs may write into the load's refusal and the CLI's
    # stdout (#1876), and what --select does to the plan's selection.
    "orchestration-build-inputs-d": _cut(  # 141s
        _INPUTS,
        "test_a_team_file_raising_duplicate_key_text_is_withheld",
        "test_a_defs_module_that_prints_keeps_stdout_one_json_document",
        "test_select_narrows_the_plans_selection_and_never_widens_it",
        "test_the_build_engine_runs_on_the_narrowed_selection",
        "test_select_on_a_plan_the_manifest_lacks_is_refused",
    ),
    "orchestration-component": (_COMPONENT,),  # 186s
    "orchestration-component-b": _cut(  # 167s
        _COMPONENT,
        "test_a_component_file_named_defs_yml_with_its_attributes_alone_loads",
        "test_a_policy_dagster_refuses_refuses_naming_the_entry",
        "test_a_schedule_naming_a_model_the_manifest_lacks_refuses_naming_it",
        "test_a_target_set_through_a_dbt_variable_loads",
        "test_an_on_cron_entry_is_exactly_its_condition_when_every_source_is_observed",
        "test_an_owner_dagster_cannot_take_is_left_out_and_logged",
        "test_code_references_turned_off_leave_none",
        "test_dexs_own_build_runs_dbt_on_the_dev_target",
        "test_dg_check_defs_loads_the_same_project_on_its_own_target",
        "test_dg_check_defs_refuses_a_defs_yaml_on_dexs_dev_target",
        "test_the_clean_schedule_loads_and_each_asset_carries_its_condition",
        "test_the_graph_gives_a_ref_of_a_versioned_model_the_latest_versions_key",
        "test_with_the_ignore_the_consumer_materializes_on_its_tick",
    ),
    # The scheduled checks in one file, cut by the module fixtures each test
    # builds: the failing job and the dev-build plan, each read by two tests,
    # in -b, and the colliding names in -c.
    "orchestration-scheduled-checks": (_SCHEDULED,),  # 168s
    "orchestration-scheduled-checks-b": _cut(  # 155s
        _SCHEDULED,
        "test_a_dev_build_leaves_the_held_out_tests_out",
        "test_a_dev_build_without_the_exclusion_fails_on_a_held_out_test",
        "test_a_failed_error_severity_scheduled_test_does_not_stop_the_child",
        "test_a_failing_monitor_never_blocks_the_child",
        "test_the_job_runs_the_held_out_tests_and_never_a_model",
    ),
    "orchestration-scheduled-checks-c": _cut(  # 169s
        _SCHEDULED,
        "test_a_bare_fqn_exclusion_drops_the_model_under_the_test",
        "test_a_job_whose_tests_name_begins_a_models_builds_no_model",
        "test_a_model_under_a_held_out_tests_name_is_still_built",
        "test_a_held_out_check_never_blocks_so_a_parent_re_run_does_not_stop_the_child",
        "test_a_dex_every_run_test_runs_in_the_materialization",
    ),
    "orchestration-load-check": (_LOAD_CHECK,),  # 172s
    "orchestration-load-check-b": _cut(  # 134s
        _LOAD_CHECK,
        "test_a_python_error_in_a_teams_defs_file_is_refused_naming_it",
        "test_a_schedule_naming_a_model_the_manifest_lacks_is_refused",
        "test_a_stale_state_copied_into_the_load_is_refreshed_not_read",
        "test_an_ejected_location_loads_and_is_not_compared",
        "test_the_same_component_on_its_own_target_loads",
        "test_the_same_project_with_no_package_installed_is_refused_naming_it",
    ),
    # The tag exclude (#1886): cut by the module fixtures each test builds (a
    # copy and a `dbt parse` each). The rest, materializations over `by_tag`,
    # stays in the first group.
    "orchestration-exclude-by-tag": (_BY_TAG,),  # 92s
    # Plans through a real load: each two `dg check defs` (the location as
    # the plan leaves it, and as it stood) and the plan's own parse, so two
    # to a group.
    "orchestration-exclude-by-tag-b": _cut(  # 129s
        _BY_TAG,
        "test_a_plan_adding_the_second_cadence_tag_is_refused_naming_the_test",
        "test_the_standing_cases_are_noted_and_the_plan_goes_ahead",
    ),
    "orchestration-exclude-by-tag-e": _cut(  # 137s
        _BY_TAG,
        "test_a_plan_tagging_a_model_dex_scheduled_is_refused_naming_it",
        "test_the_same_model_already_tagged_is_noted_with_the_fallback",
    ),
    "orchestration-exclude-by-tag-f": _cut(  # 127s
        _BY_TAG,
        "test_a_tag_moved_between_data_tests_folders_is_refused_where_it_makes_a_case",
        "test_the_same_move_to_a_folder_holding_no_test_makes_no_case",
    ),
    "orchestration-exclude-by-tag-g": _cut(  # 127s
        _BY_TAG,
        "test_a_case_new_on_the_components_target_is_refused_though_dev_had_it",
        "test_a_case_standing_on_the_components_target_alone_stays_a_note",
    ),
    "orchestration-exclude-by-tag-c": _cut(  # 122s, the per-test form
        _BY_TAG,
        "test_the_per_test_form_over_200_still_runs_them_as_main_does",
        "test_the_twins_on_the_per_test_form_leave_the_held_out_one_in",
        "test_a_tagged_model_builds_with_its_own_tests_over_200",
        "test_the_tag_exclude_on_a_tagged_model_would_drop_it_and_its_tests",
        "test_on_the_per_test_form_the_same_case_is_logged_as_that_form_runs_it",
    ),
    "orchestration-exclude-by-tag-d": _cut(  # 121s, the configured variants
        _BY_TAG,
        "test_a_tag_a_test_inherits_reaches_its_node_tags_and_is_excluded",
        "test_a_tagged_model_the_component_leaves_out_does_not_hold_the_tag_form",
        "test_source_tests_made_checks_are_held_out_not_refused_cases",
        "test_with_asset_checks_off_a_tagged_test_stays_where_dbt_runs_it",
    ),
    # Builds through Dagster in one file, split by test: the load under this
    # build and the blocking test run apart from the plans and the guard.
    "orchestration-build-through": (f"{_O}test_build_through_dagster.py",),  # 128s
    "orchestration-build-through-b": _cut(  # 114s
        f"{_O}test_build_through_dagster.py",
        "test_the_same_project_loads_and_materializes_under_this_build",
        "test_a_failing_blocking_test_skips_its_children",
        "test_with_the_test_at_warn_its_children_are_built",
    ),
    "orchestration-runs": (  # 148s
        f"{_O}test_dagster_reader.py",
        f"{_O}test_dagster_incident_source.py",
    ),
    "orchestration-partitions": (f"{_O}test_partitions.py",),  # 157s
    # Each partitioned run reads its relation first and the model's first full
    # refresh runs once per module (#1740): the checks job and the dev builds
    # run apart.
    "orchestration-partitions-b": _cut(  # 146s
        f"{_O}test_partitions.py",
        "test_a_job_of_checks_reaches_a_partitioned_asset_with_no_partition",
        "test_a_dev_build_builds_the_model_unpartitioned_and_says_so",
        "test_a_dev_build_not_selecting_the_model_names_no_partitions",
    ),
    # The first full refresh (#1740): real dbt runs, a whole range among them,
    # cut so each group builds its variants once.
    "orchestration-first-full-refresh": (f"{_O}test_first_full_refresh.py",),  # 119s
    "orchestration-first-full-refresh-b": (  # 152s
        *_cut(
            f"{_O}test_first_full_refresh.py",
            "test_a_job_of_checks_reads_no_relation_and_passes_no_flag",
        ),
        *_cut(
            f"{_O}test_eject.py",
            "test_the_ejected_location_refuses_a_never_built_partitioned_run",
        ),
    ),
    "orchestration-first-full-refresh-inputs": (_FIRST_INPUTS,),  # 172s
    "orchestration-first-full-refresh-inputs-b": _cut(  # 130s
        _FIRST_INPUTS,
        "test_a_model_in_a_custom_schema_is_read_there",
        "test_a_relation_written_in_another_case_is_read_as_dbt_reads_it",
    ),
    "orchestration-first-full-refresh-inputs-c": _cut(  # 100s
        _FIRST_INPUTS, "test_each_group_judges_the_range_on_its_own_definition"
    ),
    # Where a profile puts the relation: the build's own, and one naming its
    # schema from the orchestrator.
    "orchestration-first-full-refresh-inputs-d": _cut(  # 168s
        _FIRST_INPUTS,
        "test_a_model_built_under_the_builds_own_profile_is_read_there",
        "test_a_profile_naming_its_schema_from_the_orchestrator_is_read_there",
    ),
    # Replaying a partition with the window rewrite (#1739): each test builds
    # its own variant and opens with the model's whole-range first full refresh
    # (#1740), so the file is cut by test.
    "orchestration-partition-window": (f"{_O}test_partition_window_replay.py",),  # 123s
    "orchestration-partition-window-b": _cut(  # 122s
        f"{_O}test_partition_window_replay.py",
        "test_a_day_run_twice_under_append_holds_its_rows_twice",
    ),
    # One cumulative story of thirteen runs and nine ticks: it cannot be cut,
    # so it runs alone.
    "orchestration-diagnosis": (f"{_O}test_diagnosis_sensor.py",),  # 165s
    "orchestration-channels": (f"{_O}test_hostile_channels.py",),  # 120s
    "orchestration-sensors": (  # 148s
        f"{_O}test_diagnosis_sensor.py::test_the_canary_finds_every_sentinel_where_it_was_planted",
        f"{_O}test_diagnosis_sensor.py::test_a_reader_that_takes_event_messages_turns_the_canary_red",
        f"{_O}test_observation_sensor.py",
        f"{_O}test_derived_schedule.py",
    ),
    # What else a scheduled-checks job runs (#1887): fixture copies, each
    # loaded once, and dbt run directly over each job's selection. Cut by
    # fixture: the twins, the quiet job, a second job and selection by name
    # here, the folder named as a check, its relationships test, the op's
    # exclude and the ejected load in -b.
    "orchestration-job-reach": (_JOB_REACH,),  # 93s
    "orchestration-job-reach-b": _cut(  # 93s
        _JOB_REACH,
        "test_a_folder_named_as_a_check_records_the_test_under_it",
        "test_a_model_a_name_reaches_records_its_relationships_test",
        "test_the_folders_record_is_what_dbt_runs",
        "test_the_relationships_record_is_what_dbt_runs",
        "test_the_ops_own_exclude_takes_its_tests_out_of_the_reach",
        "test_an_ejected_location_logs_each_test_its_job_reaches",
    ),
    # A job whose checks sit on two dbt ops (#1976): each op's build held to
    # dbt, and its pair, in -c; the job run as its schedule runs it, counting
    # each test's runs across its two builds, in -d.
    "orchestration-job-reach-c": _cut(  # 81s
        _JOB_REACH,
        "test_a_two_op_jobs_records_are_what_each_build_runs",
        "test_a_two_op_job_reaching_nothing_more_records_nothing",
    ),
    "orchestration-job-reach-d": _cut(  # 104s
        _JOB_REACH,
        "test_a_run_of_a_two_op_job_runs_each_test_as_often_as_recorded",
    ),
    "orchestration-fixture": (f"{_O}test_fixture.py",),  # 163s
    # The edit kind and the eject: the ejected location's relations test
    # builds its own variant, so it runs with the edits, apart from the tests
    # that share the eject's module fixture.
    "orchestration-edits": (  # 175s
        f"{_O}test_orchestration_edits.py",
        *_cut(
            f"{_O}test_eject.py",
            "test_the_ejected_location_reads_relations_under_its_job_environment",
        ),
    ),
    "orchestration-eject": (f"{_O}test_eject.py",),  # 119s
    # dex demo's orchestration project, loaded and run (#1741): one module-
    # scoped demo, a dbt parse and a build.
    "orchestration-demo": (  # 124s
        f"{_O}test_demo_orchestration.py",
        # The README install of the built wheel, then the printed `dg dev` (#1897).
        f"{_O}test_demo_installed.py",
    ),
    # The end-to-end acceptance on dex demo (#1744): one story, steps 1 to 8
    # run once by a module-scoped fixture and read by a test per stage. It is
    # over the three minutes a group is cut to, and cutting it would run the
    # chain twice, so it runs alone, as orchestration-diagnosis does. Its break
    # cases run in groups of their own: the clean batch, the same chain through
    # step 7, and the breaks at steps 2 and 8, each on a demo of its own.
    "orchestration-demo-chain": (f"{_O}test_demo_chain.py",),  # 220s
    "orchestration-demo-chain-clean": (f"{_O}test_demo_chain_clean.py",),  # 141s
    "orchestration-demo-chain-breaks": (f"{_O}test_demo_chain_breaks.py",),  # 205s
    # The concurrency pool under Dagster (#1753): the pool derived at load, the
    # guard, the slot and the dbt a failed step left, a partitioned run and
    # Dex's own build here; the runs launched at the same moment, and the two
    # steps of one run, in -b.
    "orchestration-pools": (_POOLS,),
    "orchestration-pools-b": _cut(
        _POOLS,
        "test_two_materializations_on_duckdb_never_overlap",
        "test_an_ephemeral_instance_serializes_its_own_runs",
        "test_two_steps_of_one_run_never_overlap_under_run_granularity",
        "test_a_step_killed_in_its_hold_does_not_keep_the_pool",
        "test_runs_no_queue_admitted_never_overlap_under_run_granularity",
    ),
    # The rest of the fixture, out of its catch-all by file: source keys and
    # the cron inputs, then the variants and verify's checks.
    "orchestration-sources": (  # 163s
        f"{_O}test_source_keys.py",
        f"{_O}test_cron_inputs_contract.py",
    ),
    "orchestration-variants": (  # 163s
        f"{_O}test_variants.py",
        f"{_O}test_verify_checks.py",
    ),
    # Init, the schedule file, and any new file.
    "orchestration": (_O,),  # 125s
    # Top-level contracts, integration (skipped without credentials), and any
    # new test directory.
    CATCH_ALL: (),  # 146s
}


#: The parts the groups run in, one ci.yml job each: GitHub expands a job's
#: matrix to at most 256 jobs, and the merge queue runs every group on every
#: supported Python, so a part holds at most 64 groups.
PARTS = ("engine", "transform", "orchestration")
#: Every supported Python, oldest first. The merge queue runs every group on
#: each, so the matrix limit is counted against all of them.
PYTHONS = ("3.11", "3.12", "3.13", "3.14")
#: The Pythons a push to a pull request runs every group on: the oldest and the
#: newest supported, read from ``PYTHONS`` so a new Python moves the newest.
PER_PUSH = (PYTHONS[0], PYTHONS[-1])
#: The events that run only ``PER_PUSH``.
PER_PUSH_EVENTS = ("pull_request",)
MATRIX_LIMIT = 256


def pythons_for(event: str | None) -> tuple[str, ...]:
    """The Pythons ci.yml runs every group on for the GitHub ``event``.

    Only a push to a pull request takes the pair. Every other event, the merge
    queue's ``merge_group`` and any event this does not know, takes every
    supported Python, so a typo or a new trigger costs runner time rather than
    coverage. ``scripts/check_test_groups.py verify --event`` expects the same
    set.
    """

    return PER_PUSH if event in PER_PUSH_EVENTS else PYTHONS


def part_of(group: str) -> str:
    """The ci.yml job ``group`` runs in, by the start of its name: the
    orchestration fixture's groups and the transform groups each in their own,
    everything else in the engine's."""

    for part in ("orchestration", "transform"):
        if group.startswith(part):
            return part
    return "engine"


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
