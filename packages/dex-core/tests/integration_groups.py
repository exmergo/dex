"""How the integration workflow splits its slow jobs into groups that run in parallel.

The integration counterpart of ``tests/ci_groups.py``, held the same way:
integration.yml builds each split job's matrix from ``JOBS`` (through
``scripts/check_test_groups.py matrix --suite integration --job NAME``), every
group writes a report of what it collected and selected, and the
``integration-groups`` job checks afterwards that a job's groups ran its whole
suite between them, once each. Stdlib only, because that script reads this file
without installing the package.

``JOBS`` maps a job in integration.yml to its groups. Every group of a job runs
the same pytest command (the job's suite, selected by marker or by file) with
``--integration-group JOB/GROUP``, so all of them collect one whole and each
keeps its own part. A test belongs to a group by the rules ``ci_groups.py``
states: a path prefix takes every test in the files it matches,
``file::test_name`` takes that test and its parameters, and an exact test id
(``file::test[param]``) takes that one case; the longest matching prefix
decides, and the catch-all takes every test no prefix names, so a new test
always lands in a group and runs.

What a cut has to respect, beyond time:

- Fixtures shared across tests (a session-scoped package install, an upgrade
  arm several cases read) are built once in every group that runs one of their
  tests, so a cut either keeps the readers together or pays the build twice.
- On a live warehouse the groups of one job run at the same time against the
  same scratch scope. Every test that writes that scope, or proves a command
  wrote nothing there by listing it, stays in one group; the exception is the
  generated-test parity harness, whose relations are all ``dex_parity_*`` and
  which those listings leave out (``beside_parity`` in
  ``tests/integration/conftest.py``).

A job is held to four minutes including setup (about a minute of checkout,
services and sync), so each group is cut to at most about two and a half
minutes of tests. Rebalance by moving prefixes when one group becomes the long
pole: every group prints its slowest tests (``--durations``).
"""

from __future__ import annotations

CATCH_ALL = "rest"

_I = "tests/integration/"
_ELEMENTARY = "tests/transform/test_elementary_fixture.py"
_PG_ELEMENTARY = f"{_I}test_postgres_elementary.py"


def _parity(connector: str) -> str:
    return (
        f"{_I}test_{connector}_transform.py::"
        "test_generated_tests_agree_with_maintain_verify_live"
    )


def _raw_log(connector: str) -> str:
    """The staging recipes' live case (#2113): six builds, of ``dex_parity_*``
    relations, so it can run beside the transform suite."""

    return (
        f"{_I}test_{connector}_transform.py::"
        "test_the_raw_log_recipes_hold_their_rows_live"
    )


def _cases(file: str, test: str, *params: str) -> tuple[str, ...]:
    """Exact ids of the parameterized cases ``params`` of ``file::test``."""

    return tuple(f"{file}::{test}[{param}]" for param in params)


_VARIANTS = ("a", "b", "c", "d", "e", "f")
_UNFIXED = (
    "test_without_the_fix_a_mutation_run_leaves_rows_in_the_dev_elementary_schema"
)
_TAGGED = "test_a_failing_test_on_a_column_dex_tags_leaves_no_sample_of_its_rows"


def _upgrade(*baselines: str) -> tuple[str, ...]:
    """Every case reading the upgrade arms of ``baselines``, so each arm is
    built in one group only."""

    cases: list[str] = []
    for baseline in baselines:
        cases += _cases(
            _ELEMENTARY,
            "test_an_elementary_upgrade_reports_no_project_drift_on_any_axis",
            baseline,
        )
        cases += _cases(
            _ELEMENTARY,
            "test_a_column_renamed_beside_the_upgrade_is_reported",
            baseline,
        )
        for test in (
            "test_maintain_check_leaves_the_package_s_own_relations_out",
            "test_maintain_check_include_elementary_reports_the_package_s_own_relations",
        ):
            cases += _cases(
                _ELEMENTARY, test, *(f"{baseline}-{c}" for c in ("upgrade", "rerun"))
            )
    return tuple(cases)


JOBS: dict[str, dict[str, tuple[str, ...]]] = {
    # --- the Elementary fixture, which installs the package from the hub -------
    # 78 cases took 22 to 28 minutes as one step on main (2026-12-06), and 13
    # locally. The figures are local seconds (2026-12-06; CI runs about 1.9
    # times slower). A release is installed once a session per group that reads
    # it, a few seconds; an upgrade arm (baseline, change) is built once a
    # session, so each baseline's cases stay together.
    "elementary_duckdb": {
        **{
            f"mutation-{pair}": _cases(  # 58 to 61s
                _ELEMENTARY,
                "test_a_mutation_run_leaves_the_dev_warehouse_as_it_found_it",
                *(f"0.26.1-{variant}" for variant in pair),
            )
            for pair in ("ab", "cd", "ef")
        },
        "mutation-0.23.0": (  # 61s
            *_cases(
                _ELEMENTARY,
                "test_a_mutation_run_leaves_the_dev_warehouse_as_it_found_it",
                "0.23.0-a",
            ),
            *_cases(_ELEMENTARY, _UNFIXED, "0.23.0"),
        ),
        "unfixed": (  # 58s
            *_cases(_ELEMENTARY, _UNFIXED, "0.26.1"),
            *_cases(_ELEMENTARY, _TAGGED, "0.26.1"),
        ),
        "samples-0.23.0": (  # 64s
            *_cases(_ELEMENTARY, _TAGGED, "0.23.0"),
            f"{_ELEMENTARY}::"
            "test_a_release_above_the_newest_tested_is_unchecked_and_the_copy_stays_inert",
        ),
        "builds": (  # 79s
            f"{_ELEMENTARY}::"
            "test_each_variant_parses_builds_and_carries_the_four_kinds_of_test",
        ),
        "changes": (  # 78s
            f"{_ELEMENTARY}::test_each_variant_changes_what_elementary_does_in_a_run",
            f"{_ELEMENTARY}::test_the_incident_reader_reads_each_run_the_package_recorded",
        ),
        "upgrade-map": _upgrade("map", "map_included"),  # 81s
        "upgrade-metadata": (  # 70s
            *_upgrade("metadata"),
            f"{_ELEMENTARY}::test_the_resolver_reads_what_each_variant_does_on_dev",
            f"{_ELEMENTARY}::"
            "test_the_resolver_reads_variant_d_as_enabled_where_the_project_enables_it",
        ),
        "explore": (  # 63s
            f"{_ELEMENTARY}::test_explore_map_on_the_fixture_ranks_no_elementary_table",
            f"{_ELEMENTARY}::"
            "test_explore_diagram_and_relationships_on_the_fixture_leave_the_package_out",
            f"{_ELEMENTARY}::"
            "test_a_model_whose_only_tests_are_monitoring_tests_is_refused_as_untested",
            f"{_ELEMENTARY}::"
            "test_a_mutation_run_refuses_where_a_root_shim_keeps_elementary_s_materialization",
        ),
        # The census, the cost and release readings, the reader's layouts and
        # any new case (50s).
        CATCH_ALL: (),
    },
    # 35 cases took 12 to 13 minutes as one step (2026-12-06). Cut by release:
    # the package is installed once a session per release (elementary_installs),
    # so a group reading one release pays that install once.
    "elementary_postgres": {
        **{
            f"builds-{version}": _cases(
                _PG_ELEMENTARY,
                "test_each_variant_builds_at_each_postgres_slot",
                *(f"{variant}-{version}" for variant in _VARIANTS),
            )
            for version in ("0.20.0", "0.16.4", "0.15.2")
        },
        "0.20.0": (
            *_cases(
                _PG_ELEMENTARY,
                "test_a_mutation_run_leaves_the_dev_schemas_as_it_found_them",
                "0.20.0-a",
                "0.20.0-e",
            ),
            *_cases(
                _PG_ELEMENTARY,
                "test_without_the_fix_a_mutation_run_leaves_rows_in_the_dev_elementary_schema",
                "0.20.0",
            ),
            *_cases(
                _PG_ELEMENTARY,
                "test_the_per_test_sampling_switch_is_ignored_before_0_20",
                "0.20.0-1",
                "0.26.1-1",
            ),
            f"{_PG_ELEMENTARY}::"
            "test_a_failing_rendered_test_keeps_no_sample_from_the_sample_flag_boundary",
        ),
        "0.16.4": (
            *_cases(
                _PG_ELEMENTARY,
                "test_a_mutation_run_leaves_the_dev_schemas_as_it_found_them",
                "0.16.4-a",
                "0.16.4-e",
            ),
            *_cases(
                _PG_ELEMENTARY,
                "test_without_the_fix_a_mutation_run_leaves_rows_in_the_dev_elementary_schema",
                "0.16.4",
            ),
            *_cases(
                _PG_ELEMENTARY,
                "test_the_per_test_sampling_switch_is_ignored_before_0_20",
                "0.16.4-2",
            ),
            f"{_PG_ELEMENTARY}::"
            "test_the_reader_reads_what_0_16_4_recorded_and_refuses_a_dropped_column",
        ),
        # Four builds across three releases in one case.
        "declaring": (
            f"{_PG_ELEMENTARY}::"
            "test_declaring_a_model_warns_when_installed_elementary_ignores_sampling_flag",
        ),
        # 0.15.2's mutation, unfixed and sampling cases, and any new case.
        CATCH_ALL: (),
    },
    # --- live warehouses: the parity harness alone, then the rest of the
    # transform suite with every other test that writes the scratch scope, then
    # the tests that only read ---------------------------------------------------
    "bigquery": {
        "parity": (_parity("bigquery"),),
        "raw-log": (_raw_log("bigquery"),),
        # The transform suite lists the scratch dataset, so the explore and
        # SLayer fixtures that write tables into it run beside it, not against it.
        "transform": (
            f"{_I}test_bigquery_transform.py",
            f"{_I}test_bigquery_init.py",
            f"{_I}test_bigquery_explore.py::"
            "test_temporal_continuity_reports_the_seeded_hour_grain_hole",
            f"{_I}test_bigquery_explore.py::"
            "test_key_value_shapes_ignore_short_codes_and_still_catch_mixed_ids",
            f"{_I}test_bigquery_explore.py::test_shape_answers_every_shared_case",
            f"{_I}test_bigquery_explore.py::"
            "test_the_drift_of_a_payload_against_its_pinned_shape",
            f"{_I}test_bigquery_explore.py::"
            "test_a_declared_raw_log_is_judged_by_its_own_loads",
            f"{_I}test_slayer_query.py::test_bigquery_answers_a_governed_slayer_query",
        ),
        # Explore over public data, connect, and the refactor comparison's
        # literal statements.
        CATCH_ALL: (),
    },
    "snowflake": {
        # These two run under the dbt key pair (integration.yml), the rest under
        # the keyless workload identity.
        "parity": (_parity("snowflake"),),
        "transform": (f"{_I}test_snowflake_transform.py",),
        # Each deploys into a schema of its own (SV_<random>).
        "semantic-views": (f"{_I}test_snowflake_semantic_views.py",),
        # Explore, SLayer (each in a fixed schema of its own), connect, and the
        # refactor comparison.
        CATCH_ALL: (),
    },
    "databricks": {
        "parity": (_parity("databricks"),),
        "raw-log": (_raw_log("databricks"),),
        "transform": (
            f"{_I}test_databricks_transform.py",
            f"{_I}test_json_shape_live.py",
        ),
        CATCH_ALL: (),
    },
    "redshift": {
        # These two run with the dbt_dev password (integration.yml).
        "parity": (_parity("redshift"),),
        "transform": (f"{_I}test_redshift_transform.py",),
        CATCH_ALL: (),
    },
}


def matches(nodeid: str, prefix: str) -> bool:
    """Whether ``prefix`` names ``nodeid`` (a test id or a bare file path).

    The rule ``ci_groups.matches`` applies, kept apart so each file stays
    loadable on its own: a test prefix names that test and its parameters, and
    an exact parameterized id names only itself.
    """

    if not nodeid.startswith(prefix):
        return False
    if "::" not in prefix:
        return True
    rest = nodeid[len(prefix) :]
    return not rest or rest[0] in "[:"


def groups(job: str) -> list[str]:
    """The groups of ``job``, in the order integration.yml's matrix lists them."""

    return list(JOBS[job])


def group_of(job: str, nodeid: str) -> str:
    """The group of ``job`` the test ``nodeid`` (relative, ``/``-separated) runs in."""

    found = [
        (len(prefix), name)
        for name, prefixes in JOBS[job].items()
        for prefix in prefixes
        if matches(nodeid, prefix)
    ]
    return max(found)[1] if found else CATCH_ALL


def choices() -> list[str]:
    """Every ``JOB/GROUP`` the ``--integration-group`` option accepts."""

    return [f"{job}/{group}" for job, cut in JOBS.items() for group in cut]
