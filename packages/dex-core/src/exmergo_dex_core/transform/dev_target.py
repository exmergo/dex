"""Whether the dev target a build is about to use is coherent and reachable.

Two failures put a build on the wrong footing before dbt ever runs, and dbt
reports neither of them well.

The first is drift. ``transform init`` renders ``.dex/config.yml`` into
``profiles.yml``, and from then on the profile is what dbt reads. Editing the
config afterwards changes nothing, so a user who retargets their dev database
gets a green build against the old one. dex asks you to author that config file,
so it has to be live or say plainly that it is not.

The second is that the dev target cannot be built into. dbt creates schemas, and
nothing above them, so the namespace the schema lives in has to be there already:
a missing Snowflake database dies inside dbt's ``list_schemas`` macro with
``002043: Object does not exist``, and a missing Databricks catalog dies inside
the ``create schema`` it issues. Neither message names the object or the fix. The
rule is therefore: what dbt cannot create for itself is refused here, and what it
can create is not. That lands differently per connector, so each has its own free
probe. BigQuery does create its dev dataset, so an absent one is a warning and
only an unreachable project is fatal. Postgres creates its dev schema too, but
only if the role may, so what gets checked there is the privilege, asked of the
role in the rendered profile rather than the one dex reads with.

The refusals are free: the drift check reads two files, and every existence check
rides the connector's free metadata path. They run before the cost gate, so a
build that cannot possibly succeed is refused before anyone is asked to weigh a
budget. Neither ever rewrites ``profiles.yml``: a hand-edited profile is a
legitimate thing to have, and dex proposes rather than imposes.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from ..config import CONFIG_FILE, DexConfig
from ..connect import _profile_scalar
from ..dbt_project import (
    PROFILES_FILE,
    duckdb_target_path,
    is_motherduck_path,
    motherduck_path_database,
    target_auth_method,
    target_identifiers,
    target_role,
)
from ..dbt_project import load as load_project
from ..dbt_project import (
    manifest_file as compiled_manifest_file,
)
from ..errors import DexError
from ..storage import DEX_DIR, ExploreStore

if TYPE_CHECKING:
    from ..connect import ConnectionSource


class DevTargetError(DexError):
    """Raised when the dev target cannot be built against. The message always
    names both of the values that disagree, or the statement that fixes it."""


# Per connector, the config fields that must agree with the profile keys they were
# rendered into, and whether the connector folds identifier case. Only fields the
# user actually set are compared, so an unset config field never reads as drift.
_DRIFT_FIELDS: dict[str, tuple[tuple[str, str, str], ...]] = {
    # (config attribute, config key path for the message, profiles.yml key)
    "snowflake": (
        ("dev_database", "snowflake.dev_database", "database"),
        ("dev_schema", "snowflake.dev_schema", "schema"),
        ("warehouse", "snowflake.warehouse", "warehouse"),
    ),
    "bigquery": (
        ("dev_dataset", "bigquery.dev_dataset", "dataset"),
        ("project", "bigquery.project", "project"),
    ),
    "databricks": (
        ("dev_catalog", "databricks.dev_catalog", "catalog"),
        ("dev_schema", "databricks.dev_schema", "schema"),
    ),
    "postgres": (("dev_schema", "postgres.dev_schema", "schema"),),
    "redshift": (("dev_schema", "redshift.dev_schema", "schema"),),
    # dbt-clickhouse has no `database` key: its `schema` is the ClickHouse
    # database, which is the same two-part-namespace fact the adapter encodes.
    "clickhouse": (("dev_database", "clickhouse.dev_database", "schema"),),
    # dbt-trino's `database` is the Trino catalog.
    "trino": (
        ("dev_catalog", "trino.dev_catalog", "database"),
        ("dev_schema", "trino.dev_schema", "schema"),
    ),
    "duckdb": (("path", "duckdb.path", "path"),),
    # dbt-duckdb builds on MotherDuck through an `md:<database>` path (#1816);
    # the path is compared as that spelling, never as a file.
    "motherduck": (
        ("database", "motherduck.database", "path"),
        ("dev", "motherduck.dev", "schema"),
    ),
}

# The profile ``type`` a connector's dbt adapter reads, where it is not the
# connector's own name: MotherDuck builds through dbt-duckdb (#1816).
_PROFILE_TYPES = {"motherduck": "duckdb"}

# Connectors whose identifiers are case-insensitive, so DBT_DEV and dbt_dev are
# the same namespace and must not be reported as drift.
_CASE_FOLDING = {"snowflake", "trino", "motherduck"}


def _resolve_declared_path(declared: str, base_dir: Path) -> Path:
    """Expand user, make absolute against ``base_dir``, and resolve symlinks."""
    path = Path(declared).expanduser()
    if not path.is_absolute():
        path = base_dir / path
    try:
        return path.resolve()
    except OSError:
        # Unresolvable symlink / missing parent: still normalize as absolute.
        return path if path.is_absolute() else (base_dir / path).absolute()


def check(
    project_dir: Path | str,
    target: str,
    config: DexConfig,
    repo_root: Path | str = ".",
    *,
    store: ExploreStore | None = None,
    connection: ConnectionSource | None = None,
    env: dict | os._Environ | None = None,
    writes: bool = True,
    config_root: Path | str | None = None,
) -> list[str]:
    """Refuse a dev target that has drifted or does not exist. Returns warnings.

    Raises :class:`DevTargetError` on a refusal. Anything it cannot check (an
    unreadable profile, a connector with no preflight yet) is not a refusal:
    absence of evidence stays absence of evidence, and dbt's own error remains
    the backstop.

    ``store`` and ``connection`` reach the probe connection, which is a second one
    alongside any the caller already holds. See :func:`preflight_opener` for why
    each matters; omitting either degrades the whole preflight to a note rather
    than running it. ``writes`` is false for a dbt run that only reads (a
    plan's compile), where a token that cannot write still serves.
    ``config_root`` is what a relative path in ``config`` resolves against, as
    on the engine; ``repo_root`` when it is not given (#2143).
    """

    from ..connect import assert_deployment_supported
    from ..errors import ConfigurationError

    try:
        # First, and here as well as at connect: a build whose pricing
        # connection fails degrades to a note and runs dbt anyway, so this is
        # the last point a refused deployment can be stopped before dbt spends.
        assert_deployment_supported(config.connector, config)
    except ConfigurationError as exc:
        raise DevTargetError(str(exc)) from exc
    project = Path(project_dir)
    profile = target_identifiers(project, target)
    drift_warnings = _assert_no_drift(
        project,
        target,
        config,
        profile,
        repo_root if config_root is None else config_root,
        env=env,
    )
    if config.connector == "motherduck":
        _assert_build_token(project, target, env, writes=writes)
    return [
        *drift_warnings,
        *_assert_build_cap_reachable(project, target, config),
        *_assert_namespace_exists(
            project,
            target,
            config,
            preflight_opener(repo_root, store, config, connection),
            repo_root,
        ),
    ]


def missing_cap_references(project: Path, target: str, connector: str) -> list[str]:
    """The build-cap variables ``target``'s profile block fails to reference.

    On a connector whose cap rides the profile (ClickHouse ``custom_settings``,
    Trino ``session_properties``), ``transform build`` fills ``env_var``
    references from the confirmed budget. A hand-written profile without them is
    valid and builds fine; what it cannot do is be capped. Empty when every
    reference is there, and for a connector whose cap does not ride the profile
    at all (see ``init.BUILD_CAP_REFERENCES``).
    """

    from .init import BUILD_CAP_REFERENCES

    entry = BUILD_CAP_REFERENCES.get(connector)
    if entry is None:
        return []
    key, names = entry
    block = _raw_target_key(project, target, key)
    rendered = " ".join(str(v) for v in block.values()) if block else ""
    return [name for name in names if name not in rendered]


def _assert_build_cap_reachable(
    project: Path, target: str, config: DexConfig
) -> list[str]:
    """Warn when dex cannot tighten the build's server-side cap.

    A warning, never a refusal, matching this module's posture: dex does not
    own the profile. But it has to be said out loud, because the alternative is
    a build that reports it was capped when it was not.
    """

    missing = missing_cap_references(project, target, config.connector)
    if not missing:
        return []
    from .init import BUILD_CAP_REFERENCES

    key = BUILD_CAP_REFERENCES[config.connector][0]
    return [
        f"this profile's {key} do not reference "
        f"{' or '.join(missing)}, so `transform build` cannot wind the "
        "confirmed budget down into a server-side cap for this connector. The "
        "budget still bounds the estimate; nothing bounds a statement that "
        "outruns it. Re-run `transform init` or add the references by hand"
    ]


def target_output(project: Path, target: str) -> dict:
    """The profile's whole output block for ``target``, unfiltered.

    ``target_identifiers`` deliberately filters through
    ``_TARGET_IDENTIFIER_KEYS`` so the drift comparison sees only what names the
    warehouse. A reader asking what actually *binds* a build (a cap, a timeout, a
    thread count) needs the keys that filter drops, which is what this returns.
    Never raises: an unreadable or absent profile is an empty block, and the
    caller says so rather than guessing.
    """

    path = project / PROFILES_FILE
    if not path.is_file():
        return {}
    try:
        profiles = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except Exception:
        return {}
    if not isinstance(profiles, dict):
        return {}
    from ..motherduck_token import project_profile_name

    # The project's own profile, as dbt reads it; another profile's output of
    # the same name answers only where the project names none Dex can read.
    name = project_profile_name(project)
    own = profiles.get(name) if name is not None else None
    candidates = [own] if isinstance(own, dict) else list(profiles.values())
    for profile in candidates:
        if not isinstance(profile, dict):
            continue
        outputs = profile.get("outputs")
        if not isinstance(outputs, dict):
            continue
        output = outputs.get(target)
        if isinstance(output, dict):
            return output
    return {}


def _raw_target_key(project: Path, target: str, key: str) -> dict:
    """One raw nested key from the profile's target block."""

    value = target_output(project, target).get(key)
    return value if isinstance(value, dict) else {}


def _check_dev_drift(
    connector: str,
    target_config: Any,
    profile: dict[str, str],
    target: str,
    env: dict | os._Environ,
    warnings: list[str],
) -> list[str]:
    """Check dev namespace drift when ``<connector>.dev`` was configured (#1541)."""
    if "dev" not in target_config.model_fields_set or not target_config.dev:
        return []
    fold = connector in _CASE_FOLDING

    def resolve(key: str) -> str | None:
        raw = profile.get(key)
        if raw is None:
            return None
        if "{{" in str(raw):
            resolved = _profile_scalar(raw, env)
            if resolved is None:
                warnings.append(
                    f"could not resolve {PROFILES_FILE} target '{target}' "
                    f"{key} template: {raw}; skipping dev-target drift check "
                    "for this field"
                )
                return None
            return resolved
        return str(raw)

    divergent: list[str] = []

    def check_match(profile_key: str, want: str) -> None:
        got = resolve(profile_key)
        if got is None:
            return
        if (want.upper() == got.upper()) if fold else (want == got):
            return
        divergent.append(
            f"  {connector}.dev: {target_config.dev}\n"
            f"  {PROFILES_FILE} {target}.{profile_key}: {got}"
        )

    if connector == "bigquery":
        if "." in target_config.dev:
            proj, ds = target_config.dev.split(".", 1)
            check_match("project", proj)
            check_match("dataset", ds)
        else:
            check_match("dataset", target_config.dev)
    elif connector in ("snowflake", "databricks"):
        first, second = target_config.dev.split(".", 1)
        check_match("database" if connector == "snowflake" else "catalog", first)
        check_match("schema", second)
    elif connector == "trino":
        first, second = target_config.dev.split(".", 1)
        check_match("database", first)
        check_match("schema", second)
    elif connector in ("postgres", "redshift", "clickhouse"):
        check_match("schema", target_config.dev)

    return divergent


def _assert_no_drift(
    project: Path,
    target: str,
    config: DexConfig,
    profile: dict[str, str],
    repo_root: Path | str,
    env: dict | os._Environ | None = None,
) -> list[str]:
    if not profile:
        return []
    if env is None:
        env = os.environ
    config_rel = f"{DEX_DIR}/{CONFIG_FILE}"
    profile_rel = _relative(project / PROFILES_FILE, repo_root)

    if config.connector != "motherduck":
        _refuse_motherduck_output(profile, target, profile_rel, env, config_rel)
    profile_type = profile.get("type")
    if profile_type:
        profile_type_resolved = _profile_scalar(profile_type, env) or profile_type
        if profile_type_resolved != _PROFILE_TYPES.get(
            config.connector, config.connector
        ):
            raise DevTargetError(
                f"{config_rel} and {profile_rel} disagree about the connector: "
                f"config.yml says connector: {config.connector}, {PROFILES_FILE} "
                f"target '{target}' says type: {profile_type}; edit one to match the "
                "other (dex never rewrites a profile you may have hand-edited)"
            )

    target_config = getattr(config, config.connector, None)
    if target_config is None:
        return []
    fold = config.connector in _CASE_FOLDING
    divergent = []
    warnings: list[str] = []
    from ..config import DEV_ALIASES

    # Config paths resolve against the configuration's root (the repo root unless
    # the caller pinned another, #2143); profile paths resolve against the dbt
    # project dir (dbt's cwd).
    config_base = Path(repo_root)
    profile_base = project
    alias_fields = set(DEV_ALIASES.get(config.connector, ()))
    has_alias = any(a in target_config.model_fields_set for a in alias_fields)
    has_explicit_dev = "dev" in target_config.model_fields_set and not has_alias
    if has_explicit_dev:
        divergent.extend(
            _check_dev_drift(
                config.connector, target_config, profile, target, env, warnings
            )
        )
    for attribute, config_key, profile_key in _DRIFT_FIELDS.get(config.connector, ()):
        if has_explicit_dev and attribute in alias_fields:
            continue
        # An unset config field was never a claim about the dev target, so it
        # cannot have drifted away from one.
        if attribute not in target_config.model_fields_set:
            continue
        want = getattr(target_config, attribute, None)
        raw_got = profile.get(profile_key)
        if config.connector == "motherduck" and profile_key == "schema":
            # dbt-duckdb builds into `main` when the output names no schema.
            raw_got = "main" if raw_got is None else raw_got
        if want is None or raw_got is None:
            continue
        if "{{" in str(raw_got):
            resolved = _profile_scalar(raw_got, env)
            if resolved is None:
                warnings.append(
                    f"could not resolve {PROFILES_FILE} target '{target}' "
                    f"{profile_key} template: {raw_got}; "
                    "skipping dev-target drift check for this field"
                )
                continue
            got = resolved
        else:
            got = str(raw_got)

        if config.connector == "motherduck" and attribute == "database":
            database = motherduck_path_database(got)
            if database is not None and database.lower() == str(want).lower():
                continue
            what = (
                "a MotherDuck database"
                if is_motherduck_path(got)
                else "a local file, not MotherDuck"
            )
            divergent.append(
                f"  {config_key}: {want} (the profile's path should be md:{want})\n"
                f"  {PROFILES_FILE} {target}.{profile_key}: {got} ({what})"
            )
            continue
        if config.connector == "duckdb" and attribute == "path":
            want_resolved = _resolve_declared_path(str(want), config_base)
            got_resolved = _resolve_declared_path(str(got), profile_base)
            if want_resolved == got_resolved:
                continue
            divergent.append(
                f"  {config_key}: {want} (resolves to {want_resolved})\n"
                f"  {PROFILES_FILE} {target}.{profile_key}: {got} "
                f"(resolves to {got_resolved})"
            )
            continue
        if (str(want).upper() == got.upper()) if fold else (str(want) == got):
            continue
        divergent.append(
            f"  {config_key}: {want}\n  {PROFILES_FILE} {target}.{profile_key}: {got}"
        )
    if divergent:
        raise DevTargetError(
            f"{config_rel} and {profile_rel} disagree about the dev target:\n"
            + "\n".join(divergent)
            + "\nedit one to match the other, then re-run (dex never rewrites a "
            "profile you may have hand-edited)"
            + _motherduck_output_hint(config, target)
        )
    return warnings


def _refuse_motherduck_output(
    profile: dict[str, str],
    target: str,
    profile_rel: str,
    env: dict | os._Environ,
    config_rel: str,
) -> None:
    """dbt builds on MotherDuck only under ``connector: motherduck`` (#1816),
    where the build is priced against it. Any other connector's profile output
    whose path is an ``md:`` or ``motherduck:`` target is refused by name: dbt
    would open it writable, and nothing would price what it runs there."""

    raw = profile.get("path")
    if raw is None:
        return
    path = (_profile_scalar(raw, env) or str(raw)) if "{{" in str(raw) else str(raw)
    if is_motherduck_path(path):
        raise DevTargetError(
            f"{profile_rel} target '{target}' names MotherDuck as its path, but "
            f"{config_rel} does not say connector: motherduck, so nothing would "
            "price a build there. Set connector: motherduck and "
            "motherduck.database, then run `transform init` again, or point the "
            "output at a local file"
        )


def _assert_build_token(
    project: Path,
    target: str,
    env: dict | os._Environ | None,
    *,
    writes: bool,
) -> None:
    """The token dbt will build with exists and can write (#1818), checked
    before dbt starts. With none, dbt-duckdb would start the extension's
    interactive browser login; with a read-scaling one, every write fails
    inside dbt on a replica that rejects it."""

    from ..connect import MotherDuckTokenMissingError
    from ..motherduck_pricing import TOKEN_VARIABLES
    from ..motherduck_token import build_token, declared_token_variable

    output = target_output(project, target)
    token = build_token(output, env, target=target)
    if token is None:
        variable = declared_token_variable(output)
        wanted = (
            f"{variable}, which the output reads with env_var"
            if variable is not None
            else f"{' or '.join(TOKEN_VARIABLES)}"
        )
        raise MotherDuckTokenMissingError(
            f"no MotherDuck token for dbt's '{target}' output: set {wanted} "
            "(a read/write token). Dex never starts dbt without one, because "
            "the extension would start an interactive browser login instead"
        )
    if writes and token.kind == "read_scaling":
        raise DevTargetError(
            f"the MotherDuck token dbt would build with ({token.origin}) is a "
            "read-scaling token, which reads a replica and cannot write: a "
            "build with it fails inside dbt. Use a read/write token for builds; "
            "a read-scaling one still serves Dex's reads"
        )


def _motherduck_output_hint(config: DexConfig, target: str) -> str:
    """The dev output ``transform init`` renders for MotherDuck (#1816), for a
    profile that drifted from it. A profile written before then points at the
    local mirror, and init never touches an existing project, so the output is
    spelled out: by hand, or as a ``profiles_yml`` edit through ``transform
    plan``. It names the token's variable, never a token, and states the token
    line in words: written as ``key: value`` the envelope masks it."""

    md = config.motherduck
    if config.connector != "motherduck" or md is None:
        return ""
    return (
        f". Under connector: motherduck dbt builds on MotherDuck itself; the "
        f"{target} output transform init renders is:\n"
        f"    type: duckdb\n"
        f'    path: "md:{md.database}"\n'
        f"    schema: {md.dev or 'dbt_dev'}\n"
        "with motherduck_token under its settings set to "
        "`{{ env_var('MOTHERDUCK_TOKEN') }}`, quoted. Write it by hand, or as a "
        "profiles_yml edit through `transform plan`"
    )


def _assert_namespace_exists(
    project: Path,
    target: str,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
    repo_root: Path | str = ".",
) -> list[str]:
    """What dbt cannot create for itself is fatal; what it can create is not.

    That rule is the whole shape of this dispatch, and it lands differently per
    connector because their ``create_schema`` implementations differ. dbt creates
    schemas everywhere, so no connector's dev *schema* is checked. Above the
    schema it stops: it never creates a Snowflake database or a Databricks
    catalog, so a missing one is refused. BigQuery is the exception, because
    dbt-bigquery does create its dev dataset; only the project it cannot create,
    so an absent dataset is a warning and an unreachable project a refusal.
    Postgres inverts it again: dbt creates the schema, but only if the role may,
    so the privilege is what gets checked.
    """

    if config.connector == "duckdb":
        return _duckdb_namespace(project, target, config, repo_root)
    if config.connector == "snowflake":
        return _snowflake_namespace(project, config, open_probe)
    if config.connector == "databricks":
        return _databricks_namespace(project, config, open_probe)
    if config.connector == "bigquery":
        return _bigquery_namespace(project, config, open_probe)
    if config.connector == "postgres":
        return _postgres_namespace(project, target, config, open_probe)
    if config.connector == "redshift":
        return _redshift_namespace(project, target, config, open_probe)
    if config.connector == "clickhouse":
        return _clickhouse_namespace(project, target, config, open_probe)
    if config.connector == "trino":
        return _trino_namespace(project, config, open_probe)
    if config.connector == "motherduck":
        return _motherduck_namespace(project, config, open_probe)
    return []


#: How an unopenable probe reads when the caller is checking whether the dev
#: target can be built into at all. ``content_check`` degrades over a different
#: question and passes its own.
_UNREACHABLE = (
    "could not preflight the dev database ({kind}: {detail}); dbt will report "
    "any problem with it"
)


def preflight_opener(
    repo_root: Path | str,
    store: ExploreStore | None,
    config: DexConfig | None = None,
    connection: ConnectionSource | None = None,
    *,
    note: str = _UNREACHABLE,
) -> Callable[[str], tuple[object | None, str]]:
    """Build the probe opener: connector name in, ``(adapter, note)`` out.

    One callable rather than four arguments drilled through every namespace check
    (functional DI: opening a probe is behavior with no lifecycle of its own).
    Everything the open needs is captured once, here, where a caller holds it all,
    so a check below asks only for the connector it is checking. ``note`` is the
    ``{kind}``/``{detail}`` template the caller degrades to, because what an
    unreachable connection means depends on the question being asked.

    A connection dex cannot open is reported rather than raised. dex resolves its
    own connection while dbt reads ``profiles.yml``, and the two can legitimately
    differ, so the preflight must never be the thing that breaks a build dbt could
    have run. The exception class rides along, because silently degrading is how a
    real defect in the preflight would go unnoticed for a long time, and once did.

    Four things reach the open, and omitting any of them degrades the whole
    preflight to a note rather than failing loudly. ``store`` because a billed
    connector will not open without somewhere for its cost gate to settle the
    session budget, even though every probe here is free. ``config`` because the
    caller's configuration is authoritative, and re-reading it from disk would let
    a stray file above the working directory decide what a host's build preflights
    against. ``connection`` because a host that supplies its own principal should
    have the dev target checked as that principal, not as the container.
    """

    def open_probe(connector: str) -> tuple[object | None, str]:
        from ..connect import open_adapter

        try:
            adapter = open_adapter(
                connector=connector,
                repo_root=repo_root,
                store=store,
                config=config,
                connection=connection,
            )
        except Exception as exc:
            return None, note.format(kind=type(exc).__name__, detail=exc)
        return adapter, ""

    return open_probe


def seed_relation_columns(
    project: Path,
    target: str,
    repo_root: Path | str,
    config: DexConfig,
    connection: ConnectionSource | None = None,
) -> Callable[[list[str]], dict[str, list[tuple[str, str]]]] | None:
    """A reader of relations' columns, as ``(name, type)``, in the DuckDB file
    the dev target writes, or ``None`` when that file does not exist yet.

    It backs the build's seed check, which compares each seed's CSV header and
    declared ``column_types`` with the table dbt would reload it into. A missing
    file holds no seed table, so there is nothing to compare and no reason to ask
    dbt anything. The file is
    the one the profile names, which a project may keep beside ``profiles.yml``
    rather than in the run directory. Each read opens it read-only and closes it
    before returning, because DuckDB lets one process write a file and dbt is
    about to be that process. A failure raises, and the build reports it as a
    warning rather than letting the check go quiet. DuckDB only: on a billed
    connector the refresh the check leads to would spend outside what the build
    settles.
    """

    from ..cache import match_identifier
    from ..connect import open_adapter
    from ..dbt_project import strip_relation_quoting

    database = duckdb_target_path(project, target)
    if database is None or not database.is_file():
        return None

    def read(relations: list[str]) -> dict[str, list[tuple[str, str]]]:
        """Read dev relation names and types through the guarded DuckDB adapter."""

        columns: dict[str, list[tuple[str, str]]] = {}
        adapter = open_adapter(
            connector="duckdb",
            path=str(database),
            repo_root=repo_root,
            config=config,
            connection=connection,
        )
        try:
            live = [meta.identifier for meta in adapter.list_objects()]
            for relation in relations:
                matched = match_identifier(strip_relation_quoting(relation), live)
                if len(matched) == 1:
                    _meta, found = adapter.table_metadata(matched[0])
                    columns[relation] = [
                        (column.name, column.data_type) for column in found
                    ]
        finally:
            adapter.close()
        return columns

    return read


def _duckdb_namespace(
    project: Path,
    target: str,
    config: DexConfig | None = None,
    repo_root: Path | str = ".",
) -> list[str]:
    """A duckdb target whose file does not exist yet is legitimate when the
    project builds everything from models, but a project reading from ``sources:``
    would get a fresh empty database and then fail every source relation with a
    confusing catalog error. That case is refused with the seeding step spelled
    out; the source-less case only warns."""

    db_path = duckdb_target_path(project, target)
    if db_path is None:
        return []
    mirror = config.motherduck if config is not None else None
    if mirror is not None and _resolve_declared_path(
        str(db_path), project
    ) == _resolve_declared_path(mirror.mirror_relative, Path(repo_root)):
        # The mirror is a copy `dex mirror` replaces whole on every refresh,
        # and dbt builds on MotherDuck (#1816): a build in it would be lost to
        # the next refresh, or leave a file `dex mirror` refuses as not its own.
        raise DevTargetError(
            f"the dev target database {db_path} is the local mirror of "
            f"MotherDuck database '{mirror.database}', which `dex mirror` "
            "replaces on every refresh. dbt builds on MotherDuck: set "
            "connector: motherduck and point the profile's path at "
            f"md:{mirror.database}"
        )
    if db_path.exists():
        return []
    if _declares_sources(project):
        raise DevTargetError(
            f"the dev target database {db_path} does not exist and the project "
            "reads from sources; seed it before building (for example copy the "
            f"source warehouse: cp <source>.duckdb {db_path}), or point the dev "
            "target at an existing database file"
        )
    return [
        f"dev target database {db_path} does not exist; dbt will create an empty one"
    ]


def _snowflake_namespace(
    project: Path,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: SHOW only, no warehouse, so this costs nothing on a billed connector.

    A project with per-layer ``+database:`` config never has any node resolve
    into ``dev_database`` at all, in which case refusing over its absence
    would block a build that was never going to touch it. A compiled manifest
    already answers "does anything target it" for free (issue #110); with no
    manifest to consult yet, there is nothing to rule the database out with,
    so the refusal stays unconditional, same as before.
    """

    target = config.snowflake
    if target is None or not target.dev_database:
        return []

    adapter, note = open_probe("snowflake")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(target.dev_database)
    finally:
        adapter.close()

    if not missing:
        return []
    if _confirmed_out_of_scope(project, "snowflake", "database", target.dev_database):
        return []
    raise DevTargetError(
        f"snowflake {missing[0]} does not exist; create it with:\n"
        f"  CREATE DATABASE IF NOT EXISTS {target.dev_database};\n"
        "(dbt creates schemas but never databases, so the first build cannot "
        "create it), or point snowflake.dev_database at a database the role "
        "can write"
    )


def _databricks_namespace(
    project: Path,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: Unity Catalog REST only, so the billed SQL warehouse is never woken.

    The closest analogue of the Snowflake case: dbt-databricks creates the dev
    schema (``create schema if not exists <catalog>.<schema>``) but never the
    catalog it lives in, so a missing catalog fails the first build from inside
    that statement, naming neither the catalog nor the fix.

    Both checks below defer to a compiled manifest when one exists: a project
    with per-layer ``+catalog:``/``+schema:`` config never resolves any node
    into ``dev_catalog``/``dev_schema`` at all, in which case neither problem
    is one this build will ever hit (issue #110). No manifest yet means
    nothing to rule either out with, so both stay unconditional, same as
    before.
    """

    target = config.databricks
    if target is None or not target.dev_catalog:
        return []

    from .init import _DEFAULT_DBX_DEV_SCHEMA

    schema = target.dev_schema or _DEFAULT_DBX_DEV_SCHEMA
    adapter, note = open_probe("databricks")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(target.dev_catalog)
        ungranted = (
            adapter.dev_write_grants(target.dev_catalog, schema) if not missing else []
        )
    finally:
        adapter.close()

    if missing:
        if _confirmed_out_of_scope(
            project, "databricks", "database", target.dev_catalog
        ):
            return []
        raise DevTargetError(
            f"databricks {missing[0]} does not exist; create it with:\n"
            f"  CREATE CATALOG IF NOT EXISTS {target.dev_catalog};\n"
            "(dbt creates schemas but never catalogs, so the first build cannot "
            "create it), or point databricks.dev_catalog at a catalog the principal "
            "can write"
        )
    if not ungranted:
        return []
    if _confirmed_out_of_scope(project, "databricks", "schema", schema):
        return []
    grants = "\n".join(f"  GRANT {grant} TO `<principal>`;" for grant in ungranted)
    return [
        f"the dev target {target.dev_catalog}.{schema} exists but Unity Catalog "
        "reports no privilege on it for this principal, so the build may fail with "
        "PERMISSION_DENIED after the warehouse has already woken. Grant it:\n"
        f"{grants}\n"
        "(ownership and metastore-admin rights are invisible to the grants API, so "
        "this is a warning, not a refusal: the build may still succeed)"
    ]


def _bigquery_namespace(
    project: Path,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: a metadata GET, no query, so nothing is billed on a bytes-billed
    connector.

    BigQuery is the connector where the missing dev namespace is *not* fatal:
    dbt-bigquery's ``create_schema`` issues ``CREATE SCHEMA IF NOT EXISTS``, which
    creates the dataset, so an absent one is the normal state before a first build
    and gets a warning rather than a refusal. Refusing it would block a build that
    would have succeeded. What dbt cannot create is the project, and an unreachable
    one is raised by the adapter.

    A project with per-layer ``+schema:`` config (or an equivalent
    ``generate_schema_name`` convention) never has any node resolve into
    ``dev_dataset`` at all, in which case the dataset's absence is irrelevant:
    dbt will never try to create it. A prior build leaves a compiled manifest
    on disk that already answers this for free (issue #110); with no manifest
    to consult yet (a project's first build), there is nothing to rule the
    dataset out with, so the warning stays unconditional, same as before.
    """

    target = config.bigquery
    if target is None or not target.dev_dataset:
        return []

    dataset = target.dev_dataset
    adapter, note = open_probe("bigquery")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(dataset)
        qualified = dataset if "." in dataset else f"{adapter.project}.{dataset}"
    except Exception as exc:  # an unreachable dev project: dbt cannot create one
        raise DevTargetError(str(exc)) from exc
    finally:
        adapter.close()

    if not missing:
        return []
    bare_dataset = dataset.rpartition(".")[2] if "." in dataset else dataset
    if _confirmed_out_of_scope(project, "bigquery", "schema", bare_dataset):
        return []
    location = target.location or "<location>"
    return [
        f"dev_dataset {qualified} does not exist; dbt will create it on the first "
        "build, which needs bigquery.datasets.create on the project. Without that "
        "permission the build fails there instead, so create it first: "
        f"bq mk --dataset --location={location} {qualified}"
    ]


def _clickhouse_namespace(
    project: Path,
    target: str,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: system-table lookups, no scan.

    ClickHouse asks Postgres's question, not Snowflake's: dbt-clickhouse issues
    ``CREATE DATABASE IF NOT EXISTS`` in its own ``create_schema`` macro, so a
    missing dev database is not the failure; the privilege to create it is. And
    the user that needs the privilege is the one in the rendered profile, not
    the one dex connects as.

    Where this differs from Postgres is what happens when the answer is
    unknown. Postgres will answer a privilege question about any role; ClickHouse
    shows another user's grants only to a caller holding SHOW ACCESS. So this
    can legitimately come back with no verdict, and it returns a warning rather
    than inventing one: a preflight that guesses would either refuse a build
    that works or pass one that cannot.
    """

    ch = config.clickhouse
    if ch is None or not ch.dev_database:
        return []
    role = target_role(project, target)
    if not role:
        # No rendered profile to read a user from (or it names none): there is
        # no user to ask a privilege question about, so nothing to check.
        return []

    adapter, note = open_probe("clickhouse")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(ch.dev_database, role=role)
        # The adapter records its own abstention as a note rather than a
        # verdict, so an unreadable grant table surfaces here as a warning.
        unreadable = adapter.table_notes(f"{ch.dev_database}.*")
    except Exception as exc:
        raise DevTargetError(str(exc)) from exc
    finally:
        adapter.close()

    if unreadable:
        return list(unreadable)
    if not missing:
        return []
    if _confirmed_out_of_scope(project, "clickhouse", "schema", ch.dev_database):
        return []
    problem = missing[0]
    raise DevTargetError(
        f"clickhouse user {role} is missing {problem}; grant it with:\n"
        f"  GRANT CREATE DATABASE, CREATE TABLE, INSERT, SELECT ON "
        f"{ch.dev_database}.* TO {role};\n"
        "(dbt creates its dev database and builds every model in it, but only "
        "if the user may, so the first build otherwise dies on a bare "
        "permission error), or point clickhouse.dev_database at a database the "
        "user can write"
    )


def _trino_namespace(
    project: Path,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: one coordinator metadata read, no scan.

    Trino lands with Snowflake and Databricks: dbt-trino creates the dev schema
    but never the catalog, and a catalog can only take writes if its connector
    can, so a catalog that is missing, or one of the read-only kinds (tpch,
    tpcds, jmx, system, faker), is refused before dbt runs. A memory or
    blackhole catalog is writable and passes with a warning that the build will
    not last. Whether the dbt identity may write is not asked: Trino
    authorization is pluggable and exposes no grant table, so that answer comes
    from dbt.
    """

    tr = config.trino
    if tr is None or not tr.dev_catalog:
        return []

    from .init import DEFAULT_TRINO_DEV_SCHEMA

    namespace = f"{tr.dev_catalog}.{tr.dev_schema or DEFAULT_TRINO_DEV_SCHEMA}"
    adapter, note = open_probe("trino")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(namespace, role="")
        warnings = adapter.table_notes(f"{namespace}.*")
    except Exception as exc:
        raise DevTargetError(str(exc)) from exc
    finally:
        adapter.close()

    if missing:
        if _confirmed_out_of_scope(project, "trino", "database", tr.dev_catalog):
            return []
        raise DevTargetError(
            f"trino {missing[0]} cannot hold the dev build; point trino.dev_catalog "
            "in .dex/config.yml (and the profile's database) at a writable catalog"
        )
    return list(warnings)


def _motherduck_namespace(
    project: Path,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: catalog metadata MotherDuck serves without an instance query.

    dbt-duckdb creates the dev schema but never the database (#1819), so a
    database the token cannot open is refused with its name, and a missing dev
    schema is a note: dbt creates it on the first build.
    """

    md = config.motherduck
    if md is None:
        return []
    dev = md.dev or "dbt_dev"
    opened, note = open_probe("motherduck")
    if opened is None:
        if note and "MotherDuckConnectionError" in note:
            # MotherDuck refused the database itself, with the token dbt builds
            # with too: dbt would fail the same way, after it started.
            raise DevTargetError(
                f"could not open MotherDuck database '{md.database}' with the "
                "token Dex found. dbt creates the dev schema but never the "
                f"database, so create MotherDuck database {md.database} "
                f"(CREATE DATABASE {md.database}) or point motherduck.database, "
                "and the "
                "profile's path, at one the token can read"
            )
        return [note] if note else []
    adapter: Any = opened
    try:
        exists = adapter.dev_schema_exists(dev)
    except Exception as exc:
        raise DevTargetError(
            f"{exc}. dbt creates the dev schema but never the database, so "
            f"create MotherDuck database {md.database} (CREATE DATABASE "
            f"{md.database}) or point motherduck.database, and the profile's "
            "path, at one the token can read"
        ) from exc
    finally:
        adapter.close()
    if not exists:
        return [
            f"dev schema {dev} does not exist in MotherDuck database "
            f"{md.database}; dbt will create it on the first build"
        ]
    return []


def _identity_refusal(
    connector: str,
    noun: str,
    committed: str | None,
    role: str,
    problem: str,
    dev_schema: str,
) -> str | None:
    """The refusal that leads with the committed build identity, or None when
    the config records no identity other than the profile's: granting CREATE
    to the role dex reads with would widen dex's own access (#904)."""

    if not committed or committed == role:
        return None
    return (
        f"{connector} {noun} {role} is missing {problem}; but {connector}.user in "
        f".dex/config.yml commits {committed} as the build identity, and this "
        f"profile does not name it. Point the profile's user at {committed} "
        f"(re-run `transform init`, or edit profiles.yml), or grant the {noun} "
        "it does name with:\n"
        f"  GRANT USAGE, CREATE ON SCHEMA {dev_schema} TO {role};\n"
        "(dbt builds every model in that schema)"
    )


def _postgres_namespace(
    project: Path,
    target: str,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Free: catalog lookups and privilege predicates, no scan.

    Postgres inverts the question. dbt creates the dev schema, so its absence is
    not the failure; the privilege to create it is. And the role that needs the
    privilege is the one in the rendered profile, not the one dex connects as:
    reading the warehouse read-only and building as a role that can write is a
    perfectly ordinary split, and this preflight exists precisely to catch the
    case where the writing role cannot, in fact, write.

    Both problems this can raise are about ``dev_schema`` specifically, so a
    compiled manifest proving no node resolves into it at all (a per-layer
    ``+schema:`` convention) rules out either one at once: neither existence
    nor privilege on a namespace nothing targets is this build's problem
    (issue #110). No manifest yet means nothing to rule it out with, so the
    refusal stays unconditional, same as before.
    """

    pg = config.postgres
    if pg is None or not pg.dev_schema:
        return []
    role = target_role(project, target)
    if not role:
        # No rendered profile to read a role from (or it names none): there is no
        # role to ask a privilege question about, so there is nothing to check.
        return []

    adapter, note = open_probe("postgres")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(pg.dev_schema, role=role)
    except Exception as exc:  # the profile's role does not exist in the database
        raise DevTargetError(str(exc)) from exc
    finally:
        adapter.close()

    if not missing:
        return []
    if _confirmed_out_of_scope(project, "postgres", "schema", pg.dev_schema):
        return []
    problem = missing[0]
    if problem.startswith("dev_schema"):
        raise DevTargetError(
            f"postgres {problem} does not exist and role {role} may not create "
            "it; create it with:\n"
            f"  CREATE SCHEMA IF NOT EXISTS {pg.dev_schema} AUTHORIZATION "
            f"{role};\n"
            "(dbt creates its dev schema, but only if the role may, so the first "
            "build otherwise dies on a bare permission error), or point "
            "postgres.dev_schema at a schema the role can write"
        )
    refusal = _identity_refusal(
        "postgres", "role", pg.user, role, problem, pg.dev_schema
    )
    if refusal is not None:
        raise DevTargetError(refusal)
    raise DevTargetError(
        f"postgres role {role} is missing {problem}; grant it with:\n"
        f"  GRANT USAGE, CREATE ON SCHEMA {pg.dev_schema} TO {role};\n"
        "(dbt builds every model in that schema), or point postgres.dev_schema "
        "at a schema the role can write"
    )


def _redshift_namespace(
    project: Path,
    target: str,
    config: DexConfig,
    open_probe: Callable[[str], tuple[object | None, str | None]],
) -> list[str]:
    """Cheap: catalog lookups and privilege predicates, no scan.

    Redshift asks the Postgres question: dbt creates the dev schema, so its
    absence is not the failure; the privilege to create it is. The user that
    needs the privilege is the one in the rendered profile, not the one dex
    connects as. A ``method: iam`` profile is the exception: its database user
    is minted from the caller's identity at dbt runtime regardless of what the
    profile's ``user`` field says, so there is no durable user to ask a
    privilege question about and the check degrades to dbt's own error.

    Both problems this can raise are about ``dev_schema`` specifically, so a
    compiled manifest proving no node resolves into it at all rules out either
    one at once, the same as Postgres (issue #110).
    """

    rs = config.redshift
    if rs is None or not rs.dev_schema:
        return []
    role = target_role(project, target)
    if not role or target_auth_method(project, target) == "iam":
        # No rendered profile to read a user from, or IAM auth: an IAM target
        # mints its database user from the caller's identity at dbt runtime,
        # so whatever the user field says, there is no durable user to ask a
        # privilege question about.
        return []

    adapter, note = open_probe("redshift")
    if adapter is None:
        return [note]
    try:
        missing = adapter.missing_dev_namespaces(rs.dev_schema, role=role)
    except Exception as exc:  # the profile's user does not exist in the database
        raise DevTargetError(str(exc)) from exc
    finally:
        adapter.close()

    if not missing:
        return []
    if _confirmed_out_of_scope(project, "redshift", "schema", rs.dev_schema):
        return []
    problem = missing[0]
    if problem.startswith("dev_schema"):
        raise DevTargetError(
            f"redshift {problem} does not exist and user {role} may not create "
            "it; create it with:\n"
            f"  CREATE SCHEMA IF NOT EXISTS {rs.dev_schema} AUTHORIZATION "
            f"{role};\n"
            "(dbt creates its dev schema, but only if the user may, so the first "
            "build otherwise dies on a bare permission error), or point "
            "redshift.dev_schema at a schema the user can write"
        )
    refusal = _identity_refusal(
        "redshift", "user", rs.user, role, problem, rs.dev_schema
    )
    if refusal is not None:
        raise DevTargetError(refusal)
    raise DevTargetError(
        f"redshift user {role} is missing {problem}; grant it with:\n"
        f"  GRANT USAGE, CREATE ON SCHEMA {rs.dev_schema} TO {role};\n"
        "(dbt builds every model in that schema), or point redshift.dev_schema "
        "at a schema the user can write"
    )


# The folder layers a layered init routes to their own schemas, and how many
# pre-existing object names a content warning spells out before summarizing.
_LAYER_SCHEMAS = ("staging", "intermediate", "marts")
_CONTENT_SAMPLE_CAP = 5


def content_check(
    config: DexConfig,
    repo_root: Path | str = ".",
    *,
    layered: bool = False,
    store: ExploreStore | None = None,
    connection: ConnectionSource | None = None,
) -> list[str]:
    """Warn when a namespace the new project will build into already holds
    tables or views.

    Run at ``transform init`` time, where a colliding dev namespace is still
    trivial to rename; discovered any later and it surfaces as a confusing
    model-name clash in the middle of a build. Free on every connector (each
    ``list_namespace_objects`` rides the same metadata path as the build
    preflight) and advisory by design: existing content is a warning, never a
    refusal, and a connection dex cannot open degrades to a note, because init
    is credential-optional and must stay that way. That degradation is why
    ``store`` and ``connection`` matter: see :func:`preflight_opener`, and note
    that a caller who omits one silently gets the note instead of the check.

    DuckDB's base namespace is deliberately not checked: the dev target is the
    same file as the source warehouse, so "the namespace holds objects" is true
    of every working setup and warning on it would only train users to skim.
    Only the layered schemas, which are genuinely dbt-owned, are probed there.
    """

    target_name = config.dbt_target or "dev"
    connector = config.connector
    block = getattr(config, connector, None)
    if block is None:
        return []

    # Each probe is (display name for the warning, args for the connector's
    # list_namespace_objects). The layered names mirror what the scaffolded
    # generate_schema_name macro will compose: <layer>_<target name>.
    layer_names = [f"{layer}_{target_name}" for layer in _LAYER_SCHEMAS]
    probes: list[tuple[str, tuple[str, ...]]] = []
    if connector == "bigquery" and block.dev_dataset:
        gcp_project, _, dataset = block.dev_dataset.rpartition(".")
        gcp_project = gcp_project or (block.project or "")
        prefix = f"{gcp_project}." if gcp_project else ""
        probes.append((f"{prefix}{dataset}", (dataset,)))
        if layered:
            probes.extend((f"{prefix}{name}", (name,)) for name in layer_names)
    elif connector == "snowflake" and block.dev_database:
        from .init import _DEFAULT_SF_DEV_SCHEMA

        database = block.dev_database.upper()
        schemas = [(block.dev_schema or _DEFAULT_SF_DEV_SCHEMA).upper()]
        if layered:
            schemas.extend(name.upper() for name in layer_names)
        probes.extend(
            (f"{database}.{schema}", (database, schema)) for schema in schemas
        )
    elif connector == "databricks" and block.dev_catalog:
        from .init import _DEFAULT_DBX_DEV_SCHEMA

        schemas = [block.dev_schema or _DEFAULT_DBX_DEV_SCHEMA]
        if layered:
            schemas.extend(layer_names)
        probes.extend(
            (f"{block.dev_catalog}.{schema}", (block.dev_catalog, schema))
            for schema in schemas
        )
    elif connector == "trino" and block.dev_catalog:
        from .init import DEFAULT_TRINO_DEV_SCHEMA

        schemas = [block.dev_schema or DEFAULT_TRINO_DEV_SCHEMA]
        if layered:
            schemas.extend(layer_names)
        probes.extend(
            (f"{block.dev_catalog}.{schema}", (f"{block.dev_catalog}.{schema}",))
            for schema in schemas
        )
    elif connector == "clickhouse" and block.dev_database:
        databases = [block.dev_database]
        if layered:
            databases.extend(layer_names)
        probes.extend((database, (database,)) for database in databases)
    elif connector in ("postgres", "redshift") and block.dev_schema:
        schemas = [block.dev_schema]
        if layered:
            schemas.extend(layer_names)
        probes.extend((schema, (schema,)) for schema in schemas)
    elif connector == "duckdb" and layered:
        probes.extend((name, (name,)) for name in layer_names)
    if not probes:
        return []

    degraded = (
        "could not check the dev namespaces for existing content ({kind}: "
        "{detail}); a name collision would surface on the first build instead"
    )
    adapter, note = preflight_opener(
        repo_root, store, config, connection, note=degraded
    )(connector)
    if adapter is None:
        return [note]

    warnings: list[str] = []
    try:
        for display, args in probes:
            objects = adapter.list_namespace_objects(*args)
            if not objects:
                continue
            shown = ", ".join(objects[:_CONTENT_SAMPLE_CAP])
            beyond = len(objects) - _CONTENT_SAMPLE_CAP
            listing = shown if beyond <= 0 else f"{shown}, and {beyond} more"
            noun = "object" if len(objects) == 1 else "objects"
            warnings.append(
                f"dev namespace {display} already contains {len(objects)} "
                f"{noun} ({listing}); a dbt build writes alongside them and "
                "replaces same-named relations, so pick a different dev "
                "namespace if this content is unrelated"
            )
    except Exception as exc:
        return [degraded.format(kind=type(exc).__name__, detail=exc)]
    finally:
        adapter.close()
    return warnings


# Resource types that physically write into a schema; a test asserts against
# one but creates nothing, and an ephemeral model compiles a schema it will
# never actually issue a CREATE against (it inlines into whatever depends on
# it), so neither counts as "targeting" a namespace for this check.
_MATERIALIZING_RESOURCE_TYPES = {"model", "seed", "snapshot"}


def _manifest_namespaces(project: Path, field: str) -> set[str] | None:
    """Every distinct value a compiled manifest's model/seed/snapshot nodes
    resolve to at the given namespace level, or ``None`` when there is no
    manifest to read yet (a project's first build, before dbt has ever
    compiled it here) or it cannot be parsed.

    ``field`` is one of dbt's own generic three-part naming keys on a node:
    ``"schema"`` for a schema/dataset check (BigQuery's dataset, Postgres's
    and Redshift's schema), ``"database"`` for a database/catalog check
    (Snowflake's database, and Databricks's catalog -- dbt-databricks maps
    the catalog onto this same generic key).

    Reads the file directly rather than going through :func:`dbt_project.load`
    (which raises on a corrupt manifest and scans every project file just to
    reach it): this is a best-effort preflight signal, so any problem reading
    it degrades to ``None`` -- the caller falls back to its unconditional
    check, the same as before this existed (issue #110).
    """

    manifest_file = compiled_manifest_file(project)
    if not manifest_file.is_file():
        return None
    try:
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    nodes = manifest.get("nodes") if isinstance(manifest, dict) else None
    if not isinstance(nodes, dict):
        return None

    values: set[str] = set()
    for node in nodes.values():
        if not isinstance(node, dict):
            continue
        if node.get("resource_type") not in _MATERIALIZING_RESOURCE_TYPES:
            continue
        node_config = node.get("config")
        materialized = (
            node_config.get("materialized") if isinstance(node_config, dict) else None
        )
        if materialized == "ephemeral":
            continue
        value = node.get(field)
        if isinstance(value, str) and value:
            values.add(value)
    return values


def _confirmed_out_of_scope(
    project: Path, connector: str, field: str, candidate: str
) -> bool:
    """True only when a compiled manifest exists and proves nothing resolves
    into ``candidate`` at this namespace level (see :func:`_manifest_namespaces`
    for what ``field`` means). False when there is no manifest yet (nothing to
    prove absence with) or something does target it -- the caller's existing
    refusal or warning stands either way, unchanged from before this existed.

    Folds case for connectors whose identifiers are case-insensitive
    (``_CASE_FOLDING``), the same rule the drift check already uses, so
    ``DBT_DEV`` and ``dbt_dev`` are recognized as the same namespace here too.
    """

    namespaces = _manifest_namespaces(project, field)
    if namespaces is None:
        return False
    fold = connector in _CASE_FOLDING
    pool = {(n.upper() if fold else n) for n in namespaces}
    return (candidate.upper() if fold else candidate) not in pool


def _declares_sources(project: Path) -> bool:
    view = load_project(project)
    for source in view.files.values():
        if not source.path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(source.content)
        except yaml.YAMLError:
            continue
        if isinstance(parsed, dict) and parsed.get("sources"):
            return True
    return False


def _relative(path: Path, repo_root: Path | str) -> str:
    """A repo-relative path for display, with forward slashes on every platform.

    The messages this feeds name it beside `.dex/config.yml`, which is built from
    a literal and so always uses forward slashes. Returning the native separator
    made the two halves of one sentence disagree on Windows:
    ``.dex/config.yml and analytics\\profiles.yml``. These are labels a reader
    matches against paths written in configuration, not paths anything opens.
    """

    try:
        return path.resolve().relative_to(Path(repo_root).resolve()).as_posix()
    except ValueError:
        return path.as_posix()
