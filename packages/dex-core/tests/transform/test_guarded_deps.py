"""Dependency policy: install for an interactive user, refuse for a sandbox.

A build that reaches out to a package registry is right at a terminal and wrong
inside a sandbox with no network and a pinned dependency set. The refusal has to
name the packages, which a dbt failure to reach a registry does not, and it has
to fire before any subprocess runs, because that is the only place the name is
still available.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from exmergo_dex_core import MissingPackagesError
from exmergo_dex_core.transform.build import (
    DependencyPolicy,
    assert_packages_installed,
    build,
    declared_packages,
    has_package_shortfall,
    installed_packages,
    missing_packages,
    unverifiable_packages,
)


def _installed_package(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    (path / "dbt_project.yml").write_text(f"name: {path.name}\n", encoding="utf-8")
    models = path / "models"
    models.mkdir(exist_ok=True)
    (models / "model.sql").write_text("select 1 as id\n", encoding="utf-8")


PACKAGES = """packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.0
  - git: "https://github.com/org/repo.git"
    revision: 0.1.0
  - local: ../shared
"""


def test_every_declaration_shape_is_read(dbt_project_dir: Path):
    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    declared = {p.name: p for p in declared_packages(dbt_project_dir)}

    assert declared["dbt-labs/dbt_utils"].source == "hub"
    assert declared["dbt-labs/dbt_utils"].version == "1.3.0"
    assert declared["dbt-labs/dbt_utils"].install_name == "dbt_utils"

    # A repository name is not a dbt package name, and dbt installs under the
    # latter, so this one is left unknown rather than guessed.
    assert declared["https://github.com/org/repo.git"].install_name is None
    assert declared["../shared"].install_name == "shared"


def test_dependencies_yml_is_read_too(dbt_project_dir: Path):
    (dbt_project_dir / "dependencies.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    assert [p.name for p in declared_packages(dbt_project_dir)] == ["a/b"]


def test_nothing_declared_means_nothing_missing(dbt_project_dir: Path):
    assert declared_packages(dbt_project_dir) == []
    assert missing_packages(dbt_project_dir) == []


def test_an_empty_dbt_packages_means_every_declaration_is_missing(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    assert len(missing_packages(dbt_project_dir)) == 3


def test_an_installed_package_is_recognised_by_directory_or_declared_name(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    installed = dbt_project_dir / "dbt_packages" / "dbt_utils"
    installed.mkdir(parents=True)
    (installed / "dbt_project.yml").write_text(
        'name: dbt_utils\nversion: "1.3.0"\n', encoding="utf-8"
    )

    _installed_package(installed)
    assert "dbt_utils" in installed_packages(dbt_project_dir)
    assert missing_packages(dbt_project_dir) == []


def test_manifest_only_package_is_missing_and_requires_deps(dbt_project_dir: Path):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    package = dbt_project_dir / "dbt_packages" / "dbt_utils"
    package.mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        'name: dbt_utils\nversion: "1.3.0"\n', encoding="utf-8"
    )

    assert "dbt_utils" not in installed_packages(dbt_project_dir)
    assert [p.name for p in missing_packages(dbt_project_dir)] == ["dbt-labs/dbt_utils"]
    assert needs_deps(dbt_project_dir)
    with pytest.raises(MissingPackagesError, match="dbt_utils"):
        assert_packages_installed(dbt_project_dir)

    _installed_package(package)
    assert not needs_deps(dbt_project_dir)
    assert missing_packages(dbt_project_dir) == []


def test_a_declaration_dex_cannot_check_is_named_rather_than_guessed_missing(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    something = dbt_project_dir / "dbt_packages" / "dbt_utils"
    _installed_package(something)

    # The git declaration cannot be checked by name, so it is not reported as
    # missing on a guess; `unverifiable_packages` is how a caller learns that.
    assert [p.name for p in missing_packages(dbt_project_dir)] == ["../shared"]
    assert [p.name for p in unverifiable_packages(dbt_project_dir)] == [
        "https://github.com/org/repo.git"
    ]


def test_the_refusal_names_the_packages_and_fires_before_any_subprocess(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")

    def refuse(_argv):
        raise AssertionError("a subprocess ran before the dependency refusal")

    with pytest.raises(MissingPackagesError) as caught:
        build(
            dbt_project_dir,
            target="dev",
            runner=refuse,
            dependencies=DependencyPolicy.REFUSE,
        )

    message = str(caught.value)
    # `dbt_packages/` is empty, so every declaration is missing and every one is
    # named, the git URL included: there is nothing installed for it to be
    # unverifiable against.
    assert "dbt-labs/dbt_utils@1.3.0" in message
    assert "https://github.com/org/repo.git@0.1.0" in message
    assert "../shared" in message
    assert "transform deps" in message
    assert len(caught.value.packages) == 3
    assert caught.value.unverifiable == []


def test_the_refusal_is_a_prerequisite_a_caller_can_resolve(dbt_project_dir: Path):
    """`PrerequisiteError` is the one family a caller can act on automatically:
    run the named command and retry."""

    from exmergo_dex_core import PrerequisiteError
    from exmergo_dex_core.envelope import Reason, reason_for

    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    with pytest.raises(PrerequisiteError) as caught:
        build(
            dbt_project_dir,
            target="dev",
            runner=lambda _argv: None,
            dependencies=DependencyPolicy.REFUSE,
        )
    assert reason_for(caught.value) is Reason.PREREQUISITE


def test_the_default_policy_still_installs(dbt_project_dir: Path, monkeypatch):
    """Nothing an interactive user sees changes: the first build still never
    fails on a `dbt deps` step the agent has no verb for."""

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    ran: list[list[str]] = []

    class Completed:
        returncode = 0
        stdout = ""
        stderr = ""

    def runner(argv):
        ran.append(argv)
        if argv[1] == "deps":
            packages = dbt_project_dir / "dbt_packages" / "b"
            packages.mkdir(parents=True, exist_ok=True)
        return Completed()

    build(dbt_project_dir, target="dev", runner=runner)
    assert [argv[1] for argv in ran] == ["deps", "build"]


def test_the_refusal_does_not_fire_when_the_packages_are_present(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    _installed_package(dbt_project_dir / "dbt_packages" / "b")

    class Completed:
        returncode = 0
        stdout = ""
        stderr = ""

    ran: list[list[str]] = []

    def runner(argv):
        ran.append(argv)
        return Completed()

    build(
        dbt_project_dir,
        target="dev",
        runner=runner,
        dependencies=DependencyPolicy.REFUSE,
    )
    assert [argv[1] for argv in ran] == ["build"]


def test_refuse_policy_does_not_assume_unknown_package_is_installed(dbt_project_dir):
    (dbt_project_dir / "packages.yml").write_text(
        'packages:\n  - git: "https://github.com/org/unknown.git"\n'
    )
    _installed_package(dbt_project_dir / "dbt_packages/something")
    with pytest.raises(MissingPackagesError) as caught:
        build(
            dbt_project_dir,
            target="dev",
            dependencies=DependencyPolicy.REFUSE,
            runner=lambda _: pytest.fail("unverifiable package reached dbt"),
        )
    assert caught.value.packages == []
    assert len(caught.value.unverifiable) == 1


def test_a_configured_packages_install_path_is_honoured(dbt_project_dir: Path):
    """dbt may be told to install packages somewhere other than dbt_packages/;
    checking the default anyway would refuse a project that is complete."""

    config = dbt_project_dir / "dbt_project.yml"
    config.write_text(
        config.read_text(encoding="utf-8")
        + 'packages-install-path: "vendor/packages"\n',
        encoding="utf-8",
    )
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    installed = dbt_project_dir / "vendor" / "packages" / "dbt_utils"
    installed.mkdir(parents=True)
    (installed / "dbt_project.yml").write_text(
        'name: dbt_utils\nversion: "1.3.0"\n', encoding="utf-8"
    )

    _installed_package(installed)
    assert "dbt_utils" in installed_packages(dbt_project_dir)
    assert missing_packages(dbt_project_dir) == []
    assert_packages_installed(dbt_project_dir)


def test_a_git_token_is_not_named_in_the_refusal(dbt_project_dir: Path):
    """The refusal is readable by anyone who can run a plan; a credential in a
    git URL must not travel with it, with or without a colon in the userinfo."""

    (dbt_project_dir / "packages.yml").write_text(
        'packages:\n  - git: "https://TOKEN@github.com/org/repo.git"\n'
        "    revision: 0.1.0\n",
        encoding="utf-8",
    )

    with pytest.raises(MissingPackagesError) as caught:
        assert_packages_installed(dbt_project_dir)

    message = str(caught.value)
    assert "TOKEN" not in message
    assert "https://github.com/org/repo.git@0.1.0" in message


def test_an_installed_but_unverifiable_package_does_not_refuse_a_plan(
    dbt_project_dir: Path,
):
    """A git package's directory name comes from its own dbt_project.yml, not
    its URL. Once something is installed, the plan gate must not refuse the
    whole project for a name it cannot check; the build's REFUSE still does."""

    (dbt_project_dir / "packages.yml").write_text(
        'packages:\n  - git: "https://github.com/org/unknown.git"\n',
        encoding="utf-8",
    )
    _installed_package(dbt_project_dir / "dbt_packages" / "something")

    with pytest.raises(MissingPackagesError):
        assert_packages_installed(dbt_project_dir)
    assert_packages_installed(dbt_project_dir, unverifiable_is_fatal=False)


def test_a_partly_installed_project_refuses_before_dbt_reports_deps(
    dbt_project_dir: Path,
):
    """One installed hub package beside a missing git one is a definite
    shortfall, even though the git package cannot be named as missing. The plan
    must route the user to `transform deps` rather than let dbt say `dbt deps`.
    """

    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    _installed_package(dbt_project_dir / "dbt_packages" / "dbt_utils")
    _installed_package(dbt_project_dir / "dbt_packages" / "shared")

    assert missing_packages(dbt_project_dir) == []
    assert has_package_shortfall(dbt_project_dir) is True

    with pytest.raises(MissingPackagesError) as caught:
        assert_packages_installed(dbt_project_dir, unverifiable_is_fatal=False)

    message = str(caught.value)
    assert "transform deps" in message
    assert "https://github.com/org/repo.git" in message


def test_a_fully_installed_project_has_no_shortfall(dbt_project_dir: Path):
    (dbt_project_dir / "packages.yml").write_text(PACKAGES, encoding="utf-8")
    for name in ("dbt_utils", "repo", "shared"):
        _installed_package(dbt_project_dir / "dbt_packages" / name)

    assert has_package_shortfall(dbt_project_dir) is False
    assert_packages_installed(dbt_project_dir, unverifiable_is_fatal=False)


@pytest.mark.parametrize("folder", ["seeds", "tests", "snapshots"])
def test_a_package_with_no_models_or_macros_is_installed(
    dbt_project_dir: Path, folder: str
):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    (package / folder).mkdir(parents=True)
    (package / "dbt_project.yml").write_text("name: b\n", encoding="utf-8")
    (package / folder / "example.sql").write_text("select 1\n", encoding="utf-8")

    assert missing_packages(dbt_project_dir) == []
    assert not needs_deps(dbt_project_dir)


def test_a_readme_or_empty_resource_directory_is_not_an_install(dbt_project_dir: Path):
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text("name: b\n", encoding="utf-8")
    (package / "README.md").write_text("Package docs\n", encoding="utf-8")

    assert [p.name for p in missing_packages(dbt_project_dir)] == ["a/b"]


def test_a_local_package_uses_its_project_name(dbt_project_dir: Path):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - local: ../pkg\n", encoding="utf-8"
    )
    _installed_package(dbt_project_dir.parent / "pkg")
    (dbt_project_dir.parent / "pkg/dbt_project.yml").write_text(
        "name: tiny_pkg\n", encoding="utf-8"
    )
    _installed_package(dbt_project_dir / "dbt_packages" / "tiny_pkg")

    assert missing_packages(dbt_project_dir) == []
    assert not needs_deps(dbt_project_dir)


def test_a_private_package_requires_the_first_install(dbt_project_dir: Path):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - private: org/repo\n", encoding="utf-8"
    )
    assert needs_deps(dbt_project_dir)
    _installed_package(dbt_project_dir / "dbt_packages" / "repo")
    assert not needs_deps(dbt_project_dir)


@pytest.mark.parametrize(
    ("key", "folder"),
    [
        ("function-paths", "functions"),
        ("docs-paths", "documentation"),
        ("data-paths", "data"),
        ("source-paths", "legacy_models"),
        ("model-paths", "custom_models"),
    ],
)
def test_other_dbt_resource_paths_are_installed(
    dbt_project_dir: Path, key: str, folder: str
):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    (package / folder).mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        f"name: b\n{key}: [{folder}]\n", encoding="utf-8"
    )
    (package / folder / "example.sql").write_text("select 1\n", encoding="utf-8")

    assert missing_packages(dbt_project_dir) == []
    assert not needs_deps(dbt_project_dir)


@pytest.mark.parametrize("filename", ["packages.yml", "dependencies.yml"])
def test_dependency_only_package_is_installed(dbt_project_dir: Path, filename: str):
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    package.mkdir(parents=True)
    (package / "dbt_project.yml").write_text("name: b\n", encoding="utf-8")
    (package / filename).write_text("packages: []\n", encoding="utf-8")
    assert missing_packages(dbt_project_dir) == []


def test_unreadable_package_manifest_is_missing(dbt_project_dir: Path):
    from exmergo_dex_core.transform.build import needs_deps

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    (package / "models").mkdir(parents=True)
    (package / "models" / "example.sql").write_text("select 1\n")
    (package / "dbt_project.yml").write_bytes(b"\xff\xfe")
    assert [p.name for p in missing_packages(dbt_project_dir)] == ["a/b"]
    assert needs_deps(dbt_project_dir)


def test_templated_macro_path_uses_env_var_default(dbt_project_dir: Path, monkeypatch):
    from exmergo_dex_core.transform.build import needs_deps

    monkeypatch.delenv("MACRO_DIR", raising=False)
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/b\n    version: 1.0.0\n", encoding="utf-8"
    )
    package = dbt_project_dir / "dbt_packages" / "b"
    (package / "custom_macros").mkdir(parents=True)
    (package / "custom_macros" / "example.sql").write_text(
        "{% macro example() %}1{% endmacro %}\n", encoding="utf-8"
    )
    (package / "dbt_project.yml").write_text(
        "name: b\nmacro-paths: [\"{{ env_var('MACRO_DIR', 'custom_macros') }}\"]\n",
        encoding="utf-8",
    )
    assert not needs_deps(dbt_project_dir)
