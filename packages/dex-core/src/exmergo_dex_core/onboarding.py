"""Complete project setup shared by terminal, agents and library callers.

Discovery and rendering precede every write. Setup checks connectivity, never
explores tables, builds a model, or decides how much a person may spend.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml
from pydantic import Field

from . import envelope as env
from .config import DexConfig, load_config
from .config_document import ConfigDocument, refuse_linked_config
from .dbt_project import (
    discover_projects,
    resolve_target,
    target_identifiers,
    target_names,
    write_project_file,
)
from .diffs import file_diff
from .errors import RequestError
from .onboarding_docs import (
    ENTERPRISE_DESCRIPTION,
    ENTERPRISE_URL,
    README_BEGIN,
    README_END,
    agent_document,
    managed,
    readme_body,
    skills_status,
)
from .results import ConfirmationRequest, Result, to_envelope
from .values_free import require_allowed

if TYPE_CHECKING:
    from .engine import DexEngine

MODES = ("new", "demo", "adopt", "explore")
STATE = ".dex/setup.json"


class SetupResult(Result):
    mode: str | None = None
    project_dir: str | None = None
    connector: str | None = None
    created: list[str] = Field(default_factory=list)
    updated: list[str] = Field(default_factory=list)
    # Each entry names what setup still needs and how to give it. One marked
    # ``blocking: False`` (#1473) leaves setup complete: it names a step a later
    # command needs, such as the source allowlist entry ``maintain incidents``
    # reads Elementary's tables through, and never turns the result into an
    # error.
    missing_inputs: list[dict[str, Any]] = Field(default_factory=list)
    candidates: list[str] = Field(default_factory=list)
    readiness: dict[str, Any] = Field(default_factory=dict)
    next_steps: list[dict[str, str]] = Field(default_factory=list)
    skills: dict[str, Any] = Field(default_factory=dict)
    problems: list[str] = Field(default_factory=list)
    connection: dict[str, Any] = Field(default_factory=dict)
    failure_reason: env.Reason | None = None
    # The Elementary package on the selected project (#1464): what it declares
    # and installs, and what init did about it. None with no dbt project.
    elementary: dict[str, Any] | None = None
    # dbt_prod_target read off the profile's output names (#1658): `proposed`
    # with the command that sets it, or `unresolved` listing the candidates.
    # None where it is already set or no output looks like production.
    prod_target: dict[str, Any] | None = None
    # The orchestration project (#1722): offered as the command that writes it,
    # never written by init. None with no dbt project.
    orchestration: dict[str, Any] | None = None

    def data(self) -> dict[str, Any]:
        return self.model_dump(
            exclude={
                "cost",
                "notes",
                "warnings",
                "diffs",
                "pending_confirmation",
                "pending_offer",
                "spend",
                "result_mode",
                "session_ceiling_cap",
                "connection",
            }
        ) | {
            "enterprise": {"description": ENTERPRISE_DESCRIPTION, "url": ENTERPRISE_URL}
        }


def setup_envelope(result: SetupResult) -> env.Envelope:
    envelope = to_envelope(result)
    blocking = [row for row in result.missing_inputs if row.get("blocking", True)]
    if result.pending_confirmation is None and (blocking or result.problems):
        envelope.status = env.Status.ERROR
        envelope.reason = result.failure_reason or env.Reason.REQUEST
        envelope.errors = result.problems or [
            f"provide {row['name']}: {row['detail']}" for row in blocking
        ]
    if result.connection:
        envelope.connection = env.Connection.model_validate(result.connection)
    return envelope


def _read(path: Path) -> str | None:
    return path.read_bytes().decode("utf-8") if path.is_file() else None


def _text(document: str) -> str:
    """The document with its line endings normalized, for comparing only.

    A CRLF document has to compare equal to the LF text dex builds, or every run
    rewrites it. Splicing happens on the original text, so lines outside a
    managed section keep the endings they were written with.
    """
    return document.replace("\r\n", "\n")


def _ending(document: str) -> str:
    """The ending a managed section takes: CRLF if the file uses it anywhere."""
    return "\r\n" if "\r\n" in document else "\n"


def _relative(root: Path, path: Path) -> str:
    resolved = path.resolve()
    if not resolved.is_relative_to(root):
        raise RequestError("project selection must stay inside the repository")
    return resolved.relative_to(root).as_posix()


def discover(root: Path) -> dict[str, Any]:
    root = root.resolve()
    config = load_config(root)
    projects = [_relative(root, p) for p in discover_projects(root)]
    if config and config.dbt_project_dir:
        pinned = _relative(root, root / config.dbt_project_dir)
        if (root / pinned / "dbt_project.yml").is_file() and pinned not in projects:
            projects.append(pinned)
    semantic = (
        config.semantic.vendor
        if config and "semantic" in config.model_fields_set
        else None
    )
    # Recognizable authored formats only; detection never selects a vendor or
    # rewrites definitions. A standalone layer is not an invitation to add dbt.
    semantic_files = []
    for directory in (root, root / "semantic", root / "models", root / "cubes"):
        if directory.is_dir():
            semantic_files.extend(
                _relative(root, path)
                for path in directory.iterdir()
                if path.is_file()
                and (
                    path.name.endswith(".ossie.json")
                    or path.name
                    in {"slayer.yml", "slayer.yaml", "cube.yml", "cube.yaml"}
                )
            )
    return {
        "projects": sorted(projects),
        "semantic": semantic,
        "semantic_files": semantic_files,
        "agent_files": [p for p in ("AGENTS.md", "CLAUDE.md") if (root / p).is_file()],
    }


def _config_text(root: Path, config: DexConfig, before: str | None) -> str:
    """Splice only chosen fields; never materialize defaults or budget choices."""
    if before is None:
        return yaml.safe_dump(
            config.model_dump(mode="json", exclude_unset=True, exclude_none=True),
            sort_keys=False,
        )
    document = ConfigDocument(before, repo_root=root)
    values = config.model_dump(mode="json", exclude_unset=True, exclude_none=True)

    def amend(prefix: str, items: dict) -> None:
        nonlocal document
        for key, value in items.items():
            full = f"{prefix}.{key}" if prefix else key
            if key == "budget" and not prefix:
                continue
            if isinstance(value, dict):
                amend(full, value)
            elif document.written(full) != value:
                document = document.with_value(full, value)

    amend("", values)
    return document.text


def _motherduck_mirror_profile(
    connector: str | None,
    profile_type: str,
    config: DexConfig,
    root: Path,
    project_dir: str,
    fields: dict[str, str],
) -> bool:
    """Whether a ``duckdb`` profile Dex rendered for a MotherDuck project points
    at the configured mirror, so adopting it keeps the ``motherduck`` connector
    (#1855). A ``duckdb`` profile on any other file is a real mismatch."""

    if connector != "motherduck" or profile_type != "duckdb":
        return False
    target = config.motherduck
    if target is None:
        return False
    from .connect import _profile_scalar

    raw = _profile_scalar(fields.get("path"), os.environ)
    if not raw:
        return False
    profile_path = Path(raw)
    if not profile_path.is_absolute():
        profile_path = root / project_dir / profile_path
    mirror = root / target.mirror_relative
    try:
        return profile_path.resolve() == mirror.resolve()
    except OSError:
        # ``resolve`` failed (a symlink loop, say): compare the lexical paths.
        def lexical(path: Path) -> str:
            return os.path.normcase(os.path.normpath(path.absolute()))

        return lexical(profile_path) == lexical(mirror)


def _connector_conflict(
    connector: str,
    profile_type: str,
    fields: dict[str, str],
) -> RequestError:
    from .connect import _profile_scalar

    path = _profile_scalar(fields.get("path"), os.environ)
    detail = f"; profile path {path}" if path else ""
    return RequestError(
        f"connector {connector} conflicts with existing profile type "
        f"{profile_type}{detail}; select the matching connector"
    )


def _adopt(
    config: DexConfig,
    root: Path,
    project_dir: str,
    target: str | None,
    connector: str | None,
) -> tuple[str | None, list[str]]:
    from .connect import _profile_scalar
    from .transform.build import assert_dev_target

    config.dbt_project_dir = project_dir
    chosen = target or config.dbt_target or "dev"
    if target is None and config.dbt_target is None:
        with contextlib.suppress(Exception):
            default = resolve_target(root / project_dir)
            assert_dev_target(default.name, default.name)
            chosen = default.name
    problems = []
    try:
        resolved = resolve_target(root / project_dir, chosen)
        assert_dev_target(
            resolved.name, chosen, prod=getattr(config, "dbt_prod_target", None)
        )
        fields = target_identifiers(root / project_dir, resolved.name)
        mirror = False
        if connector and connector != resolved.type:
            mirror = _motherduck_mirror_profile(
                connector, resolved.type, config, root, project_dir, fields
            )
            if not mirror:
                raise _connector_conflict(connector, resolved.type, fields)
        elif connector is None:
            connector = resolved.type
        config.dbt_target = resolved.name
        if mirror:
            # The profile is the local mirror Dex rendered, and the MotherDuck
            # target is already configured; nothing to map from its fields.
            # A ``motherduck``-typed profile is not this case: it falls through
            # to the mapping below, which refuses it as unsupported.
            return connector, problems
        mapping = {
            "bigquery": {"project": "project", "dataset": "dev_dataset"},
            "snowflake": {
                "database": "dev_database",
                "schema": "dev_schema",
                "warehouse": "warehouse",
            },
            "databricks": {"catalog": "dev_catalog", "schema": "dev_schema"},
            "postgres": {"schema": "dev_schema"},
            "redshift": {"schema": "dev_schema"},
            "clickhouse": {"schema": "dev_database"},
            "trino": {"database": "dev_catalog", "schema": "dev_schema"},
            "duckdb": {"path": "path"},
        }
        if connector not in mapping:
            raise RequestError(f"profile connector {connector} is not supported by Dex")
        existing = getattr(config, connector)
        block = (
            existing.model_dump(exclude_none=True, exclude_unset=True)
            if existing
            else {}
        )
        from .config import DEV_ALIASES

        aliases = DEV_ALIASES.get(connector, ())
        has_alias = any(a in block for a in aliases)
        if not has_alias and "dev" not in block and connector in DEV_ALIASES:
            # New connector block: populate canonical dev key (#1541)
            if connector == "bigquery":
                ds = _profile_scalar(fields.get("dataset"), os.environ)
                proj = _profile_scalar(fields.get("project"), os.environ)
                if proj and "project" not in block:
                    block["project"] = proj
                if ds:
                    block["dev"] = ds
            elif connector == "snowflake":
                db = _profile_scalar(fields.get("database"), os.environ)
                sc = _profile_scalar(fields.get("schema"), os.environ)
                wh = _profile_scalar(fields.get("warehouse"), os.environ)
                if wh and "warehouse" not in block:
                    block["warehouse"] = wh
                if db and sc:
                    block["dev"] = f"{db}.{sc}"
            elif connector in ("databricks", "trino"):
                cat_key = "catalog" if connector == "databricks" else "database"
                cat = _profile_scalar(fields.get(cat_key), os.environ)
                sc = _profile_scalar(fields.get("schema"), os.environ)
                if cat and sc:
                    block["dev"] = f"{cat}.{sc}"
            elif connector in ("postgres", "redshift", "clickhouse"):
                sc = _profile_scalar(fields.get("schema"), os.environ)
                if sc:
                    block["dev"] = sc
        else:
            for profile_key, config_key in mapping[connector].items():
                if "dev" in block and config_key in aliases:
                    continue
                value = _profile_scalar(fields.get(profile_key), os.environ)
                if value and config_key not in block:
                    if connector == "duckdb":
                        value = os.path.relpath(
                            (root / project_dir / value).resolve(), root
                        )
                    block[config_key] = value
        raw = config.model_dump(mode="json", exclude_unset=True, exclude_none=True)
        raw[connector] = block
        raw["connector"] = connector
        replacement = DexConfig.model_validate(raw)
        setattr(config, connector, getattr(replacement, connector))
    except RequestError:
        raise
    except Exception as exc:
        # Profile/domain errors are safe only after the central redactor.
        problems.append(env.redact(str(exc)))
    return connector, problems


def initialize(
    engine: DexEngine,
    name: str | None = None,
    *,
    mode: str | None = None,
    project_dir: str | None = None,
    target: str | None = None,
    dev_destination: str | None = None,
    agent_files: list[str] | None = None,
    no_agent_instructions: bool = False,
    layered_schemas: bool = False,
    in_place: bool = False,
    elementary: bool | None = None,
) -> SetupResult:
    """Set up Dex in the repository (see the module docstring).

    ``elementary`` decides the Elementary install (#1464): ``None`` offers it,
    declared in a project init creates and as a stored ``transform`` plan in one
    it adopts; ``False`` (``--no-elementary``) leaves both out.
    """

    require_allowed(engine.result_mode, "init")
    from .transform.init import (
        VALID_CONNECTORS,
        normalize_project_name,
        prepare_project,
    )

    root = Path(engine.require_repo_root("initializing a project")).resolve()
    if not root.is_dir():
        raise RequestError(
            "the repository directory must exist; create it and run dex init there"
        )
    before = _read(root / ".dex/config.yml")
    configured = load_config(root)
    if configured is None and engine.has_declared_config:
        configured = engine.config
    config = (configured or DexConfig()).model_copy(deep=True)
    facts = discover(root)
    state_text = _read(root / STATE)
    try:
        state = json.loads(state_text) if state_text else {}
        if not isinstance(state, dict):
            raise ValueError("not an object")
        if state and (
            state.get("mode") not in MODES
            or not isinstance(state.get("project_name"), str)
            or (
                state.get("project_dir") is not None
                and not isinstance(state["project_dir"], str)
            )
        ):
            raise ValueError("invalid setup choices")
    except ValueError as exc:
        raise RequestError(
            "invalid .dex/setup.json; move the damaged setup record aside "
            "and run dex init again; config and authored project files are preserved"
        ) from exc
    result = SetupResult(candidates=facts["projects"])
    if mode is not None and mode not in MODES:
        raise RequestError(f"mode must be one of {', '.join(MODES)}")
    selected = project_dir or config.dbt_project_dir
    if selected:
        selected = _relative(root, root / selected)
    if project_dir and not (root / selected / "dbt_project.yml").is_file():
        raise RequestError("--project-dir must name an existing dbt project")
    if name and name not in {".", "./"}:
        requested = normalize_project_name(name)
        if requested in facts["projects"]:
            selected = requested
    mode = (
        mode
        or (state.get("mode") if not name else None)
        or (
            "adopt"
            if facts["projects"]
            else "explore"
            if facts["semantic"] or facts["semantic_files"]
            else "new"
            if name
            else None
        )
    )
    result.mode = mode
    if mode is None:
        result.missing_inputs.append(
            {
                "name": "mode",
                "choices": list(MODES),
                "detail": "choose new (recommended), demo, adopt, or explore",
            }
        )
        return result
    if mode in {"adopt", "new", "demo"} and facts["projects"]:
        if layered_schemas and not state.get("layered_schemas"):
            raise RequestError(
                "--layered-schemas scaffolds new projects only; "
                "use transform macro generate_schema_name to plan existing changes"
            )
        if not selected and len(facts["projects"]) == 1:
            selected = facts["projects"][0]
        if not selected:
            result.missing_inputs.append(
                {
                    "name": "project_dir",
                    "choices": facts["projects"],
                    "detail": "select the existing dbt project with --project-dir",
                }
            )
            return result
        if (
            name
            and name not in {".", "./"}
            and normalize_project_name(name) != selected
        ):
            raise RequestError(
                f"existing project {selected} differs from requested {name}; "
                "adopt it with --project-dir or use a separate repository"
            )
    if mode == "adopt" and not selected:
        result.missing_inputs.append(
            {
                "name": "project_dir",
                "choices": facts["projects"],
                "detail": (
                    "no dbt project found; choose new or explore, or "
                    "select --project-dir"
                ),
            }
        )
        return result
    if mode == "adopt" and not (root / selected / "dbt_project.yml").is_file():
        raise RequestError("--project-dir must name an existing dbt project")
    if target and not facts["projects"]:
        raise RequestError(
            "--target selects an existing dev profile; new projects use dev"
        )
    semantic_only = (
        mode == "explore"
        and facts["semantic"] in {"ossie", "slayer", "cube", "databricks", "snowflake"}
        and "connector" not in config.model_fields_set
        and not any(
            (
                engine.connector,
                engine.path,
                engine.scopes,
                engine.datasets,
                engine.project,
            )
        )
    )
    connector = engine.connector or (
        config.connector
        if "connector" in config.model_fields_set and not semantic_only
        else None
    )
    if mode == "demo":
        if connector and connector != "duckdb":
            raise RequestError(
                "the demo uses DuckDB; use a fresh repository or "
                "select the configured connector"
            )
        connector = "duckdb"
    recovered: dict[str, str] = {}
    if (
        state.get("mode") in {"new", "demo"}
        and mode != "explore"
        and selected == state.get("project_dir")
        and selected
        and (root / selected / "dbt_project.yml").is_file()
        and connector
    ):
        from .dbt_project import profiles_dir

        repair = prepare_project(
            state["project_name"],
            connector,
            repo_root=root,
            config=config,
            resume=True,
            in_place=selected == ".",
            layered_schemas=state.get("layered_schemas", False),
            elementary=elementary is not False
            and state.get("elementary", False) is True,
        )
        recovered = {
            key: value
            for key, value in repair.files.items()
            if key != ".dex/config.yml"
        }
        with contextlib.suppress(Exception):
            profiles_dir(root / selected)
            prefix = "" if selected == "." else selected + "/"
            recovered.pop(prefix + "profiles.yml", None)
    repairing_profile = any(path.endswith("profiles.yml") for path in recovered)
    if (
        selected
        and (root / selected / "dbt_project.yml").is_file()
        and mode != "explore"
        and not repairing_profile
    ):
        connector, result.problems = _adopt(config, root, selected, target, connector)
    if connector is None and not semantic_only:
        result.missing_inputs.append(
            {
                "name": "connector",
                "choices": list(VALID_CONNECTORS),
                "detail": "select the data connector with --connector",
            }
        )
        return result
    if connector not in VALID_CONNECTORS and not semantic_only:
        raise RequestError(f"unsupported connector {connector}")
    result.connector = connector
    if connector:
        config.connector = connector
    raw = config.model_dump(mode="json", exclude_unset=True, exclude_none=True)
    block = raw.setdefault(connector, {}) if connector else {}
    if engine.project:
        if connector != "bigquery":
            raise RequestError("--project applies only to BigQuery")
        block["project"] = engine.project
    from .connect import _SCOPE_FIELDS, assert_scope_vocabulary

    assert_scope_vocabulary(
        connector,
        project=engine.project,
        datasets=engine.datasets,
        scopes=engine.scopes,
    )
    scopes = engine.scopes or engine.datasets
    if scopes:
        block[_SCOPE_FIELDS[connector]] = scopes
    if connector == "duckdb":
        path = (
            engine.path
            or block.get("path")
            or ("dex_demo.duckdb" if mode == "demo" else None)
        )
        if not path:
            result.missing_inputs.append(
                {
                    "name": "path",
                    "detail": (
                        "select an existing DuckDB warehouse with --path, or "
                        "choose --mode demo"
                    ),
                }
            )
            return result
        block["path"] = path
    if dev_destination:
        _set_destination(connector, block, dev_destination)
    config = DexConfig.model_validate(raw)
    files: dict[str, str] = dict(recovered)
    fresh = mode in {"new", "demo"} and not facts["projects"]
    # A project init creates declares the package unless declined. A setup
    # resumed from a record written before the choice existed keeps without it.
    fresh_elementary = (
        elementary
        if elementary is not None
        else state.get("elementary", not state) is True
    )
    if fresh:
        project_name = name or state.get("project_name") or root.name
        scaffold = prepare_project(
            project_name,
            connector,
            path=engine.path,
            repo_root=root,
            layered_schemas=layered_schemas or state.get("layered_schemas", False),
            in_place=in_place or name in {".", "./"} or state.get("project_dir") == ".",
            project=engine.project,
            config=config,
            resume=bool(state),
            elementary=fresh_elementary,
        )
        files.update(scaffold.files)
        config = scaffold.config
        selected = scaffold.result.project_dir
        project_name = scaffold.result.project_name
    else:
        project_name = (
            _project_name(root / selected)
            if selected
            and mode != "explore"
            and (root / selected / "dbt_project.yml").is_file()
            else root.name
        )
    result.project_dir = selected if mode != "explore" else None
    files[".dex/config.yml"] = _config_text(root, config, before)
    result.skills = skills_status(root)
    chosen_agents = (
        []
        if no_agent_instructions
        else agent_files
        if agent_files is not None
        else state.get("agent_files", facts["agent_files"] or ["AGENTS.md"])
    )
    for filename in chosen_agents:
        if filename not in {"AGENTS.md", "CLAUDE.md"}:
            raise RequestError("agent files must be AGENTS.md or CLAUDE.md")
        document = _read(root / filename) or ""
        files[filename] = agent_document(document, _ending(document))
    # Validate the README's markers before writing anything or opening a client.
    old_readme = _read(root / "README.md")
    managed(old_readme or "", "", README_BEGIN, README_END)
    state_data = {
        "version": 1,
        "mode": mode,
        "project_name": project_name,
        "project_dir": result.project_dir,
        "layered_schemas": layered_schemas or state.get("layered_schemas", False),
        "agent_files": chosen_agents,
    }
    if fresh:
        state_data["elementary"] = fresh_elementary
    elif "elementary" in state:
        state_data["elementary"] = state["elementary"]
    files[STATE] = json.dumps(state_data, indent=2) + "\n"
    if before is None or _text(before) != _text(files[".dex/config.yml"]):
        # Before the diff is proposed and before any other file is written. A
        # linked config this run leaves as it is stays usable.
        refuse_linked_config(root / ".dex/config.yml")
    if (
        before is not None
        and _text(before) != _text(files[".dex/config.yml"])
        and not engine.confirmed
    ):
        result.diffs = [
            file_diff(".dex/config.yml", _text(before), _text(files[".dex/config.yml"]))
        ]
        result.pending_confirmation = ConfirmationRequest(
            data={
                "hint": (
                    "review the configuration diff, then run the same dex "
                    "init command with --confirm; nothing has been written"
                )
            }
        )
        return result
    # Check every affected path before the first write, including symlink escapes.
    for filename in [*files, "README.md"]:
        _relative(root, root / filename)
        if (root / filename).exists() and not (root / filename).is_file():
            raise RequestError(
                f"{filename} is not a file; move it before running dex init"
            )
    demo_path = root / (config.duckdb.path if config.duckdb else "dex_demo.duckdb")
    if mode == "demo":
        _relative(root, demo_path)
    if mode == "demo" and not demo_path.exists():
        from .demo.warehouse import generate_demo_warehouse

        generate_demo_warehouse(demo_path)
        result.created.append(_relative(root, demo_path))
    elif mode == "demo" and not state:
        raise RequestError(
            "the demo warehouse already exists; adopt it with "
            "--mode new --connector duckdb --path, or use a fresh "
            "directory"
        )
    for filename, content in files.items():
        _write(root, filename, content, result)
    result.readiness["configuration"] = {"status": "passed"}
    _verify(engine, config, root, result)
    connection_status = result.readiness["connection"]["status"]
    next_command = (
        "dex explore semantic list"
        if semantic_only
        else "dex connect test"
        if connection_status != "passed"
        else "dex explore map"
    )
    result.next_steps = [
        {
            "command": next_command,
            "purpose": "inspect the existing standalone semantic layer"
            if semantic_only
            else "verify the connection"
            if connection_status != "passed"
            else "explicit follow-up: explore the configured source scope",
        }
    ]
    if result.project_dir is not None:
        _prod_target(config, root, result)
        _elementary(
            engine,
            config,
            root,
            result,
            created=fresh,
            wanted=fresh_elementary if fresh else elementary is not False,
        )
        _orchestration_offer(config, root, result)
    if result.problems:
        result.next_steps.insert(
            0,
            {
                "command": "dex init",
                "purpose": (
                    "resolve the reported prerequisites and rerun setup; "
                    "existing files are preserved"
                ),
            },
        )
    target_block = getattr(config, connector) if connector else None
    source = (
        list(getattr(target_block, _SCOPE_FIELDS.get(connector, ""), []))
        if target_block
        else []
    )
    from .connect import dev_target_scope

    body = readme_body(
        name=str(project_name),
        connector=connector,
        project_dir=result.project_dir,
        scope=source,
        destination=(
            "local DuckDB file selected in .dex/config.yml"
            if connector == "duckdb"
            else dev_target_scope(connector, target_block)
            if target_block
            else None
        ),
        connection=connection_status,
        next_command=next_command,
        skills=result.skills,
        semantic=facts["semantic"]
        or ("standalone" if facts["semantic_files"] else None),
        structure=_structure(
            root, result.project_dir, config.duckdb.path if config.duckdb else None
        ),
        unfinished=[*result.problems, *result.warnings],
        agent_files=chosen_agents,
        target=config.dbt_target or "dev",
    )
    readme = managed(
        old_readme or f"# Dex {project_name}\n",
        body,
        README_BEGIN,
        README_END,
        _ending(old_readme or ""),
    )
    if _read(root / "README.md") != old_readme:
        result.problems.append(
            "README.md changed during setup; run dex init again to"
            " refresh its managed section"
        )
    else:
        _write(root, "README.md", readme, result)
    return result


PROD_TARGET_COMMENT = (
    "The dbt target production runs use. dex never builds on it: every guarded "
    "dbt call refuses it by name, and dex reads it to name the schemas "
    "production builds in."
)


def _prod_target(config: DexConfig, root: Path, result: SetupResult) -> None:
    """Propose ``dbt_prod_target`` from the profile's output names (#1658).

    Only the names are read, never an output's fields, so no credential in the
    profile reaches the envelope. A name looks like production when
    ``transform build`` refuses it as one. With exactly one such output beside
    the dev target, the proposal is the ``dex config set ... --comment`` that
    sets it, which writes only on ``--confirm``; with several, each is listed
    and none chosen. Both are non-blocking, and nothing is said where
    ``dbt_prod_target`` is already set.
    """

    from shlex import quote

    from .transform.build import _PROD_TARGET_NAMES

    if config.dbt_prod_target or result.project_dir is None:
        return
    dev = (config.dbt_target or "dev").lower()
    candidates = sorted(
        name
        for name in target_names(root / result.project_dir)
        if name.lower() in _PROD_TARGET_NAMES and name.lower() != dev
    )
    if not candidates:
        return
    if len(candidates) > 1:
        command = "dex config set dbt_prod_target '<the production target name>'"
        result.prod_target = {
            "status": "unresolved",
            "reason_code": "several_candidates",
            "candidates": candidates,
            "command": command,
        }
        result.missing_inputs.append(
            {
                "name": "dbt_prod_target",
                "blocking": False,
                "choices": candidates,
                "detail": (
                    "the profile has several outputs that look like production "
                    f"({', '.join(candidates)}); name the one production runs use"
                ),
                "command": command,
            }
        )
        return
    (name,) = candidates
    command = (
        f"dex config set dbt_prod_target {quote(name)} "
        f"--comment {quote(PROD_TARGET_COMMENT)}"
    )
    result.prod_target = {"status": "proposed", "target": name, "command": command}
    result.missing_inputs.append(
        {
            "name": "dbt_prod_target",
            "blocking": False,
            "detail": (
                f"the profile output {name} looks like production; naming it "
                "dbt_prod_target lets dex refuse it by name and read production's "
                "schemas from it"
            ),
            "command": command,
        }
    )
    result.next_steps.append(
        {
            "command": command,
            "purpose": (
                "propose dbt_prod_target as a diff to .dex/config.yml, with a "
                "comment saying why it is there; nothing is written until the same "
                "command runs again with --confirm"
            ),
        }
    )


ORCHESTRATION_COMMAND = "dex transform init --orchestrator dagster"


def _orchestration_offer(config: DexConfig, root: Path, result: SetupResult) -> None:
    """Offer the orchestration project (#1722) beside the Elementary install.

    Listed as the command that writes it, which is the only way it is written:
    init never scaffolds it on the project's behalf. Nothing is offered where
    ``orchestration.path`` already holds a Dagster project (``present``), or
    another Python project, which the command neither scaffolds over nor adopts
    (``occupied``).
    """

    from .transform.orchestration_init import is_dg_project, project_file

    path = config.orchestration.path
    present = project_file(root, path)
    if present is not None:
        dagster = is_dg_project(root, path, present)
        result.orchestration = {
            "offer": "not_offered",
            "reason_code": "present" if dagster else "occupied",
            "path": path,
            "detail": (
                f"{path}/{present} is already a Dagster project"
                if dagster
                else (
                    f"{path}/{present} is not a dg project, and transform init "
                    "writes no orchestration project over it; name another "
                    "folder as orchestration.path"
                )
            ),
        }
        return
    result.orchestration = {
        "offer": "listed",
        "vendor": "dagster",
        "path": path,
        "command": ORCHESTRATION_COMMAND,
    }
    result.next_steps.append(
        {
            "command": ORCHESTRATION_COMMAND,
            "purpose": (
                f"optional: scaffold a Dagster code location in {path}/ around the "
                "dbt project, as create diffs, and propose orchestration.vendor and "
                "orchestration.path; init wrote none of it"
            ),
        }
    )


def _elementary(
    engine: DexEngine,
    config: DexConfig,
    root: Path,
    result: SetupResult,
    *,
    created: bool,
    wanted: bool,
) -> None:
    """Report the Elementary package on the selected project, and offer it.

    A project init created already holds the install in its own diff when it
    was wanted. A project it adopted gets the two edits as a stored
    ``transform`` plan, through the path every ``transform`` command stores
    plans by, and is never changed by init itself. One that already declares
    the package gets its release reported and nothing offered.
    """

    from .transform import elementary_install as install

    project = root / str(result.project_dir)
    dev_target = config.dbt_target or "dev"
    report: dict[str, Any] = install.detect(project) | {
        "dev_target": dev_target,
        "install": "not_offered",
        "plan_id": None,
    }
    result.elementary = report
    steps: list[dict[str, str]] = []
    production = install.production_steps(getattr(config, "dbt_prod_target", None))
    if created:
        report["install"] = "written" if wanted else "declined"
        if wanted:
            report["release_pinned"] = install.INSTALL_RELEASE
            steps = [
                {
                    "command": "dex transform deps",
                    "purpose": (
                        "install the declared dbt packages, the Elementary package "
                        "included (reaches the dbt package hub); dbt cannot parse "
                        "the project until it runs"
                    ),
                },
                *production,
            ]
    elif report["declared"] or report["installed"]:
        # Installed but declared in a form detection cannot name (a local path
        # under another directory name, a tarball): never offer a second one.
        report["install"] = "present"
        if not report["installed"]:
            steps = [
                {
                    "command": "dex transform deps",
                    "purpose": (
                        "install the declared dbt packages: the project declares "
                        "the Elementary package and it is not installed"
                    ),
                }
            ]
    elif not wanted:
        report["install"] = "declined"
        steps = [
            {
                "command": "dex init",
                "purpose": (
                    "run again without --no-elementary to store a plan that "
                    "installs the Elementary package"
                ),
            }
        ]
    else:
        try:
            plan_id, diffs = _store_install_plan(
                engine, config, root, project, dev_target
            )
        except Exception as exc:
            report["reason"] = env.redact(str(exc))
        else:
            report.update(
                install="planned",
                plan_id=plan_id,
                release_pinned=install.INSTALL_RELEASE,
                plan_diffs=diffs,
            )
            steps = [
                {
                    "command": f"dex transform apply {plan_id}",
                    "purpose": (
                        "review the stored plan (packages and dbt_project.yml), "
                        "then apply it to install the Elementary package; init "
                        "changed neither file"
                    ),
                },
                {
                    "command": "dex transform deps",
                    "purpose": (
                        "after applying: install the package (reaches the dbt "
                        "package hub); dbt cannot parse the project until it runs"
                    ),
                },
                *production,
            ]
    result.next_steps.extend(steps)
    if report["install"] in ("written", "planned", "present"):
        _elementary_allowlist(
            config,
            project,
            result,
            report,
            planned=report["install"] in ("written", "planned"),
            probe=lambda entry: _probe_entry(engine, config, root, result, entry),
        )


def _elementary_allowlist(
    config: DexConfig,
    project: Path,
    result: SetupResult,
    report: dict[str, Any],
    *,
    planned: bool,
    probe: Any = None,
) -> None:
    """Propose the schema the Elementary package writes in production for the
    committed source allowlist (#1473), so ``dex maintain incidents`` can read
    the package's tables.

    Never written by init: the proposal is the ``dex config set`` that adds the
    entry, with the comment saying why it is there, and ``config set`` writes
    only on ``--confirm``. Where the schema cannot be worked out for production,
    the missing input names what to commit. Both are non-blocking: the project
    is set up either way, and only the incidents read is affected.
    """

    from .adapters.base import scope_within
    from .connect import _SCOPE_FIELDS, source_scope
    from .transform import elementary_install as install
    from .transform import elementary_schema as schema

    connector = result.connector or config.connector
    if connector is None or connector not in _SCOPE_FIELDS:
        report["allowlist"] = {
            "status": "not_applicable",
            "reason_code": "no_allowlist",
            "detail": "this connector has no source allowlist to add a schema to",
        }
        return
    field = _SCOPE_FIELDS[connector]
    committed = source_scope(connector, getattr(config, connector, None))
    if not committed:
        report["allowlist"] = {
            "status": "reached",
            "reason_code": "unrestricted",
            "field": f"{connector}.{field}",
            "detail": (
                "the source allowlist is empty, so every schema the connection "
                "reaches is read, the package's included"
            ),
        }
        return
    found = schema.production_namespace(
        project,
        config,
        connector,
        planned_schema=install.SCHEMA if planned else None,
    )
    if isinstance(found, schema.Unresolved):
        ask = found.ask
        prod_target = result.prod_target or {}
        proposed = prod_target.get("status") == "proposed"
        naming = found.reason_code in (schema.PROD_UNSET, schema.PROD_TARGET_UNSET)
        if proposed and naming:
            # The dbt_prod_target init proposes (#1658) names production's
            # profile output, which settles this too: one ask, not two.
            ask = prod_target["command"]
        report["allowlist"] = {
            "status": "unresolved",
            "reason_code": found.reason_code,
            "field": f"{connector}.{field}",
            "detail": found.detail,
            "command": ask,
        }
        purpose = (
            "the schema the Elementary package writes in production is not known: "
            f"{found.detail}; dex maintain incidents reads the package's tables "
            f"only where {connector}.{field} reaches that schema"
        )
        if proposed and naming:
            purpose += "; confirm the proposed dbt_prod_target, then run dex init again"
        result.missing_inputs.append(
            {
                "name": "elementary_schema",
                "blocking": False,
                "detail": purpose,
                "command": ask,
            }
        )
        if ask and ask not in [step["command"] for step in result.next_steps]:
            result.next_steps.append(
                {
                    "command": ask,
                    "purpose": (
                        "commit what production is named, then run dex init again "
                        "to get the allowlist entry"
                        if found.reason_code
                        in (schema.PROD_UNSET, schema.PROD_TARGET_UNSET)
                        else "fill in the schema the Elementary package writes in "
                        "production, review the diff, then re-run with --confirm"
                    ),
                }
            )
        return
    located = found.located
    spelled = schema.entries(
        connector,
        located,
        project=getattr(getattr(config, connector, None), "project", None),
    )
    base = {
        "namespace": located.spelled(),
        "source": found.source,
        "field": f"{connector}.{field}",
    }
    if any(scope_within(entry, committed) for entry in spelled):
        report["allowlist"] = {"status": "reached", **base}
        return
    command = schema.allowlist_command(connector, committed, spelled[0])
    # An allowlist entry naming a namespace the warehouse does not have makes
    # every command refuse the allowlist, so a schema the package has not built
    # yet (a new install, before its first production run) is not proposed.
    exists, why = probe(spelled[0]) if probe is not None else (None, None)
    if exists is False:
        unreadable = why == _UNREADABLE
        report["allowlist"] = {
            "status": "unreadable" if unreadable else "not_created",
            **base,
        }
        then = (
            "grant this principal read on it, then run dex init again for the "
            "allowlist entry"
            if unreadable
            else "once the package's first production run creates it, run dex init "
            "again for the allowlist entry"
        )
        result.missing_inputs.append(
            {
                "name": "source_allowlist",
                "blocking": False,
                "detail": (
                    f"{located.spelled()}, the schema the Elementary package writes "
                    f"in production, {why}; {then}. An entry naming a schema the "
                    "connection cannot open makes every command refuse the "
                    "allowlist, so it is not proposed before then"
                ),
            }
        )
        return
    report["allowlist"] = {"status": "proposed", **base, "command": command}
    if exists is None:
        report["allowlist"]["exists"] = None
    detail = (
        f"add {located.spelled()}, the schema the Elementary package writes in "
        f"production, to {connector}.{field}, so dex maintain incidents can read "
        "its run history; the allowlist is a cost boundary, so nothing past it "
        "is read"
    )
    if exists is None:
        detail += (
            "; whether the schema exists was not checked (the connection did not "
            "open), and an entry naming one that does not exist yet makes every "
            "command refuse the allowlist, so add it once the package has built "
            "there"
        )
    result.missing_inputs.append(
        {
            "name": "source_allowlist",
            "blocking": False,
            "detail": detail,
            "command": command,
        }
    )
    result.next_steps.append(
        {
            "command": command,
            "purpose": (
                "propose the allowlist entry as a diff to .dex/config.yml, with a "
                "comment saying why it is there; nothing is written until the same "
                "command runs again with --confirm"
            ),
        }
    )


_NOT_CREATED = "does not exist in the warehouse yet"
_UNREADABLE = "is not readable by this principal"


def _probe_entry(
    engine: DexEngine,
    config: DexConfig,
    root: Path,
    result: SetupResult,
    entry: str,
) -> tuple[bool | None, str | None]:
    """Whether the warehouse has the namespace ``entry`` names, read the way
    every command reads its allowlist: a connection opened with ``entry`` as
    the whole allowlist, which the connector proves exists and is readable
    from metadata alone. ``(None, None)`` where that could not be asked."""

    from .connect import _SCOPE_FIELDS
    from .engine import DexEngine

    connector = result.connector or config.connector
    if (
        result.readiness.get("connection", {}).get("status") != "passed"
        or connector not in _SCOPE_FIELDS
    ):
        return None, None
    target = getattr(config, connector, None)
    if target is None:
        return None, None
    narrowed = config.model_copy(
        update={
            connector: target.model_copy(update={_SCOPE_FIELDS[connector]: [entry]})
        }
    )
    try:
        with DexEngine(
            config=narrowed,
            store=engine.store,
            repo_root=root,
            connection=engine.connection,
            session_ceiling_cap=engine.session_ceiling_cap,
        ) as check:
            check.connect_test()
    except Exception as exc:
        text = str(exc)
        if "does not exist" in text:
            return False, _NOT_CREATED
        if "not readable" in text:
            return False, _UNREADABLE
        return None, None
    return True, None


def _store_install_plan(
    engine: DexEngine,
    config: DexConfig,
    root: Path,
    project: Path,
    dev_target: str,
) -> tuple[str, list[dict[str, Any]]]:
    """Store the install as a ``transform`` plan, or find the one stored before.

    Stored without dbt's parse: dbt refuses to parse a project declaring a
    package that is not installed, and installing is ``transform deps``'s to do
    after the plan is applied. Every structural gate still runs.
    """

    from .edits import content_hash
    from .engine import DexEngine
    from .transform import elementary_install as install
    from .transform.commands import plan

    def _pin(path: Path) -> str | None:
        """The hash apply holds a stored edit's file to, or ``None`` if absent."""

        # Read as apply reads it, so the two hashes agree byte for byte.
        if not path.is_file():
            return None
        return content_hash(path.read_text(encoding="utf-8"))

    edits = [
        e
        for e in install.install_edits(project, dev_target)
        if _read(project / e.path) != e.new_content
    ]
    if not edits:
        raise RequestError("the project already holds the install")
    wanted = {(e.path, e.new_content) for e in edits}
    project_dir = _relative(root, project)
    with DexEngine(
        config=config,
        store=engine.store,
        repo_root=root,
        connection=engine.connection,
        session_ceiling_cap=engine.session_ceiling_cap,
    ) as check:
        for stored in check.store.list_plans():
            if (
                stored.applied_at is None
                and stored.intent == install.intent(project_dir)
                and stored.project_dir == project_dir
                and {(e.path, e.new_content) for e in stored.edits} == wanted
                and all(
                    _pin(project / e.path) == e.old_content_hash for e in stored.edits
                )
            ):
                return stored.plan_id, [
                    file_diff(e.path, _read(project / e.path), e.new_content)
                    for e in stored.edits
                ]
        planned = plan(
            check,
            install.intent(project_dir),
            edits=edits,
            attribute_rows=False,
            no_parse=True,
        )
    return str(planned.plan_id), list(planned.diffs)


def _project_name(project: Path) -> str:
    try:
        metadata = yaml.safe_load(
            (project / "dbt_project.yml").read_text(encoding="utf-8")
        )
    except yaml.YAMLError as exc:
        raise RequestError(
            "existing dbt_project.yml is not valid YAML; repair it and run dex init"
        ) from exc
    if (
        not isinstance(metadata, dict)
        or not isinstance(metadata.get("name"), str)
        or not metadata["name"].strip()
    ):
        raise RequestError(
            "existing dbt_project.yml needs a nonempty name; "
            "repair the authored project configuration and run dex init again"
        )
    return metadata["name"]


def _structure(root: Path, project_dir: str | None, warehouse: str | None) -> str:
    lines = [".dex/                  # repository-level configuration and state"]
    if warehouse and not Path(warehouse).is_absolute() and (root / warehouse).is_file():
        lines.append(f"{warehouse}    # local warehouse")
    if project_dir is None:
        return "\n".join([*lines, "# Exploration setup; no dbt project was created."])
    project = root / project_dir
    prefix = "" if project_dir == "." else f"{project_dir}/"
    lines.append(f"{prefix}dbt_project.yml    # existing dbt project")
    if (project / "profiles.yml").is_file():
        lines.append(f"{prefix}profiles.yml       # local dev profile")
    else:
        lines.append("# Profile resolved through DBT_PROFILES_DIR or ~/.dbt")
    authored = (
        yaml.safe_load((project / "dbt_project.yml").read_text(encoding="utf-8")) or {}
    )
    for model_path in authored.get("model-paths", ["models"]):
        lines.append(f"{prefix}{model_path}/    # dbt models")
        lines.extend(
            f"{prefix}{model_path}/{layer}/"
            for layer in ("staging", "intermediate", "marts")
            if (project / model_path / layer).is_dir()
        )
    return "\n".join(lines)


def _set_destination(connector: str, block: dict, value: str) -> None:
    fields = {
        "bigquery": ("dev_dataset",),
        "snowflake": ("dev_database", "dev_schema"),
        "databricks": ("dev_catalog", "dev_schema"),
        "postgres": ("dev_schema",),
        "redshift": ("dev_schema",),
        "clickhouse": ("dev_database",),
        "trino": ("dev_catalog", "dev_schema"),
    }
    if connector not in fields:
        raise RequestError(
            "DuckDB uses the selected local warehouse file; "
            "--dev-destination applies to warehouse namespaces"
        )
    keys = fields[connector]
    parts = value.split(".")
    has_alias = any(a in block for a in keys)
    if has_alias and "dev" not in block:
        if len(keys) == 1:
            block[keys[0]] = value
        elif len(parts) == len(keys) and all(parts):
            block.update(zip(keys, parts, strict=True))
        else:
            raise RequestError(
                f"--dev-destination for {connector} needs {'.'.join(keys)}"
            )
    else:
        if len(keys) == 1 or (len(parts) == len(keys) and all(parts)):
            block["dev"] = value
        else:
            raise RequestError(
                f"--dev-destination for {connector} needs {'.'.join(keys)}"
            )


def _write(root: Path, filename: str, content: str, result: SetupResult) -> None:
    path = root / filename
    existing = _read(path)
    old = _text(existing) if existing is not None else None
    # Compare and diff normalized: a CRLF config's new text keeps its CRLF
    # (ConfigDocument splices the original), so comparing it against the
    # normalized old text would report an update on every run.
    new = _text(content)
    if old == new:
        return
    result.diffs.append(file_diff(filename, old, new))
    if old is None:
        result.created.append(filename)
    else:
        result.updated.append(filename)
    if filename == ".dex/config.yml":
        path.parent.mkdir(parents=True, exist_ok=True)
        ConfigDocument(content, repo_root=root).write(path)
    elif (
        existing is not None
        and "\r\n" in existing
        and filename not in {"AGENTS.md", "CLAUDE.md", "README.md"}
    ):
        # A generated file keeps the CRLF it already used. The documents above
        # are spliced in their original text instead, so their content already
        # carries each line's own ending and is written as it stands.
        write_project_file(path, new.replace("\n", "\r\n"), newline="")
    else:
        # Written as read: `_read` keeps the file's bytes, so a text-mode write
        # would turn each kept CRLF into CR CR LF on Windows, a blank line
        # more on every run.
        write_project_file(path, content, newline="")


def _verify(
    engine: DexEngine, config: DexConfig, root: Path, result: SetupResult
) -> None:
    from .engine import DexEngine
    from .transform import dev_target
    from .transform.build import assert_dev_target

    if result.connector is None:
        result.readiness.update(
            {
                "connection": {
                    "status": "not_applicable",
                    "reason_code": "standalone_semantic_layer",
                },
                "build": {"status": "not_applicable"},
                "build_prerequisites": {"status": "not_applicable"},
            }
        )
        return

    # A MotherDuck project builds with dbt-duckdb, into the local mirror (#822).
    adapter_module = "duckdb" if config.connector == "motherduck" else config.connector
    try:
        dbt_installed = (
            importlib.util.find_spec(f"dbt.adapters.{adapter_module}") is not None
        )
    except ModuleNotFoundError:
        dbt_installed = False
    result.readiness["build"] = (
        {"status": "unchecked", "reason_code": "not_run_during_setup"}
        if result.project_dir
        else {"status": "not_applicable"}
    )
    result.readiness["build_prerequisites"] = (
        {"status": "unchecked", "dbt_adapter_installed": dbt_installed}
        if result.project_dir
        else {"status": "not_applicable"}
    )
    with DexEngine(
        config=config,
        store=engine.store,
        repo_root=root,
        connection=engine.connection,
        session_ceiling_cap=engine.session_ceiling_cap,
    ) as check:
        try:
            connected = check.connect_test()
            result.cost = connected.cost
            result.connection = check.connection_provenance().model_dump()
            result.readiness["connection"] = {"status": "passed"}
        except Exception as exc:
            result.failure_reason = env.reason_for(exc)
            result.readiness["connection"] = {
                "status": "failed",
                "recovery": env.redact(str(exc)),
            }
            result.problems.append(env.redact(str(exc)))
            return
        if result.project_dir:
            try:
                if not dbt_installed:
                    raise RequestError(
                        f"install exmergo-dex-core[{config.connector}] "
                        "to provide the dbt adapter"
                    )
                selected = config.dbt_target or "dev"
                assert_dev_target(
                    selected,
                    config.dbt_target,
                    prod=getattr(config, "dbt_prod_target", None),
                )
                resolve_target(root / result.project_dir, selected)
                warnings = dev_target.check(
                    root / result.project_dir,
                    selected,
                    config,
                    root,
                    store=engine.store,
                    connection=engine.connection,
                )
                result.warnings.extend(warnings)
                result.readiness["build_prerequisites"]["status"] = (
                    "unchecked" if warnings else "passed"
                )
                if warnings:
                    result.readiness["build_prerequisites"]["details"] = warnings
                result.warnings.extend(
                    dev_target.content_check(
                        config, root, store=engine.store, connection=engine.connection
                    )
                )
            except Exception as exc:
                result.failure_reason = env.reason_for(exc)
                result.readiness["build_prerequisites"].update(
                    status="failed", recovery=env.redact(str(exc))
                )
                result.problems.append(env.redact(str(exc)))
