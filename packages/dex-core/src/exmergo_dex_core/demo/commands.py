"""The `dex demo` shim: generate the warehouse, wire it up, name what to run next.

Three jobs beyond the generation itself. It writes a `.dex/config.yml` beside the
new file, so the commands it prints need no flags at all and the run reads like a
working project rather than a loose file. It writes the demo's dbt project
(:mod:`.project`) beside them, so the tour ends at an incident and its cause. And
it refuses to write the config or the project where a config already exists at
or above the target, because a second config in a subdirectory would silently
shadow the user's real one for every command run there; in that case the
warehouse is still created and the printed commands switch to the explicit
``--path`` form.
"""

from __future__ import annotations

import argparse
import shlex
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import Field

from .. import envelope as env
from ..command_args import resolve_dex_root
from ..config import CONFIG_FILE, DexConfig, DuckDBTarget, config_yaml
from ..dagster_dependency import INSTALL_COMMAND, PIP_INSTALL_COMMAND
from ..diffs import file_diff
from ..engine import DexEngine
from ..results import Result, to_envelope
from ..storage import DEX_DIR
from ..transform.orchestration_init import released_version
from .elementary import seeded_runs
from .orchestration import (
    DAGSTER_HOME_DIR,
    INSTANCE_URL,
    ORCHESTRATION_DIR,
    build_orchestration,
    demo_orchestration_config,
    dg_dev_command,
    extra_missing,
    write_orchestration,
)
from .project import (
    FAILING_TEST,
    LATE_TEST,
    MART_DEADLINE,
    MART_MODEL,
    MART_TIMEZONE,
    PROJECT_DIR,
    build_project,
    history_tables,
    late_shipments,
    name_left,
    refuse_collision,
    refuse_target_name,
    rollback_paths,
    shipments_table,
    write_project,
)
from .warehouse import (
    DEMO_FILENAME,
    DemoPathError,
    DemoTargetExistsError,
    build_tables,
    generate_demo_warehouse,
)

#: The failing test as a person reads it: its name, not its hashed id.
_FAILING_TEST_NAME = FAILING_TEST.split(".")[2]
_LATE_TEST_NAME = LATE_TEST.split(".")[2]


class DemoResult(Result):
    """What `dex demo` built, and what to run against it."""

    path: str
    seed: int
    row_count: int
    tables: list[dict[str, Any]] = Field(default_factory=list)
    created: list[str] = Field(default_factory=list)
    next_steps: list[dict[str, str]] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "seed": self.seed,
            "object_count": len(self.tables),
            "row_count": self.row_count,
            "tables": self.tables,
            "created": self.created,
            "next_steps": self.next_steps,
        }


# Spelled out here rather than inline below so the SELECT reads as the printed
# text it is: nothing in this module ever executes a statement.
_PII_PROBE = 'dex explore query "select email from customers"'


def _orchestration_steps(
    rooted: str, dg_dev: str, missing: list[str], mart: tuple[str, str]
) -> list[dict[str, str]]:
    """Running the dbt project under Dagster (#1741): the install, where the
    ``[dagster]`` extra is missing, then ``dg dev``, then the setting that keeps
    the schedule derived. ``mart`` is the cron and zone the schedule gives the
    mart."""

    cron, zone = mart

    install = (
        [
            {
                "command": INSTALL_COMMAND,
                "shows": (
                    "installs Dagster for dg dev. "
                    f"This environment lacks {', '.join(missing)}. "
                    "Where Dex is not a uv tool, run "
                    f"{PIP_INSTALL_COMMAND} in its environment instead. The "
                    "orchestration project is written either way"
                ),
            }
        ]
        if missing
        else []
    )
    return [
        *install,
        {
            "command": dg_dev,
            "shows": (
                "the dbt project under Dagster, at http://localhost:3000, offline: "
                "each model an asset, each test a check, and dex_schedule.yml "
                f"applied, so {MART_MODEL} runs on {cron} in {zone}, ahead of "
                f"its {MART_DEADLINE} {MART_TIMEZONE} deadline, and the "
                "shipments source is observed for new rows. A run builds into "
                "the prod schema of the same file, never where Dex's dev builds "
                "go; more than twelve hours after the demo, the shipments' "
                "freshness test fails and holds the mart back, the incident "
                "the tour diagnoses. Dagster creates the sensor that runs the "
                "schedule, default_automation_condition_sensor, stopped: turn it "
                "on on Dagster's Automation page, or nothing runs on its cron. "
                "Its run history stays in the demo's "
                "dagster_home, which dex maintain incidents reads once the next "
                "step names the instance. Typed as printed into a POSIX "
                "shell (bash, zsh); in PowerShell, set $env:DAGSTER_HOME to "
                "that folder and put the folder dg is in first in $env:PATH, "
                "where Dagster finds dbt, then run the rest"
            ),
        },
        {
            "command": (
                f"dex config set orchestration.instance.url {INSTANCE_URL}{rooted}"
            ),
            "shows": (
                "names the instance dg dev serves, so dex maintain incidents and "
                "dex maintain diagnose read its run history as the dagster "
                "source beside Elementary and dbt's run results. The demo does "
                "not write it: once set, every incident read asks that address, "
                "and finds it unreachable while dg dev is not running. Where "
                "port 3000 was taken, dg dev serves on another port and says so "
                "as it starts: put that port in the URL. Shown as "
                "a diff; the same command with --confirm writes it"
            ),
        },
        {
            "command": f"dex config set orchestration.vendor dagster{rooted}",
            "shows": (
                "the other setting the demo leaves to you: with it, every transform "
                "plan derives dex_schedule.yml again from the declarations and "
                "loads the code location before it is stored. Without it the "
                "schedule stays as the demo derived it. Shown as a diff; the same "
                "command with --confirm writes it"
            ),
        },
        {
            "command": f"dex transform build --target dev{rooted}",
            "shows": (
                "builds every model into the dev target, which the demo leaves "
                "unbuilt. A plan's build through Dagster (transform build "
                "--for-plan) builds only the plan's models and reads their "
                "parents from dev, so build dev once before the first one. The "
                "duplicate order_item_id test fails here too: that is the "
                "incident above, not a failed build of the models"
            ),
        },
    ]


def _next_steps(
    flags: str,
    rooted: str | None = None,
    late: int = 0,
    orchestration: list[dict[str, str]] | None = None,
) -> list[dict[str, str]]:
    """The tour. Three commands that each end in a finding, plus the refusal,
    then the incident the dbt project's last build recorded, then the project
    under Dagster.

    Ordered so the run builds on itself: map first because everything downstream
    reads the cache it writes, then the two findings that need no argument, then
    the refusal, which only means anything once profiling has flagged the column.
    The incident and its diagnosis come next, and only where the dbt project was
    written: ``rooted`` is the flag that roots a command at the config's root,
    ``None`` where it was not. ``orchestration`` comes last, where it was
    written too.
    """

    incident = (
        [
            {
                "command": f"dex maintain incidents{rooted}",
                "shows": (
                    "two open incidents, read from Elementary's tables. The test "
                    f"{_FAILING_TEST_NAME} passed in four weekly builds and has "
                    "failed in the last two, because of the batch loaded twice, "
                    "with first_observed naming the first failing build. The "
                    "week between, Elementary's hooks were off, so the coverage "
                    "timeline reads it as a missed run rather than a pass. And "
                    f"{_LATE_TEST_NAME} failed in the newest build alone: the "
                    "shipments it checks had not landed yet. dbt's run results "
                    "hold the newest build too, the same run as Elementary's "
                    "newest"
                ),
            },
            {
                "command": f"dex maintain diagnose{rooted}",
                "shows": (
                    "a cause for each. For the first, the loader delivered "
                    "order_item_id more than once, measured on the source "
                    "stg_order_items reads, with the break from the last passing "
                    "build to the first failing one, the window no snapshot "
                    "covers, what was not checked, a transform plan to hand the "
                    "repair to, and the semantic-layer objects that read the "
                    "column (the order_items entity order_item). For the second, "
                    f"the loader delivered {late} shipments after the newest "
                    "build started: their loaded_at, the source's "
                    "loaded_at_field, is later than that build's start, while "
                    "every shipment of the twelve hours before the last passing "
                    "build had landed in time. Its "
                    "repair is a rebuild once they have landed, and a "
                    "freshness.deadline if the delay recurs. Diagnosis proposes "
                    "each repair; it writes nothing"
                ),
            },
        ]
        if rooted is not None
        else []
    )
    if rooted is not None and orchestration:
        incident = [*incident, *orchestration]
    return [
        {
            "command": f"dex explore map{flags}",
            "shows": (
                "ranks the shop's seven tables and the shipments its loader "
                "lands, profiles them, flags the personal data, and infers the "
                "joins. Beside the dbt project it also names "
                "the four tables Elementary keeps its history in, left out of the "
                "ranking as the package's own. Free and local: DuckDB bills "
                "nothing, so "
                "nothing here asks you to confirm a spend. On BigQuery or "
                "Snowflake this same command returns an estimate first and runs "
                "only once you agree to it"
            ),
        },
        {
            "command": f"dex explore profile order_items products{flags}",
            "shows": (
                "order_item_id is not unique, so any join on it fans out; sku is a "
                "key that mixes two id schemes, so casting it to a number would "
                "silently drop rows"
            ),
        },
        {
            "command": f"dex explore relationships --verify{flags}",
            "shows": (
                "orders joins cleanly to customers, and web_events.customer_id "
                "matches the name but none of the values, so the inference "
                "collapses instead of shipping a join that returns nothing"
            ),
        },
        {
            "command": _PII_PROBE + flags,
            "shows": (
                "refused: the query firewall does not let personal data cross into "
                "context. Count it or aggregate it instead, and that runs"
            ),
        },
        *incident,
    ]


def _orchestration_notes(missing: list[str]) -> list[str]:
    """What the orchestration project is, and what it needs to run."""

    notes = [
        f"{ORCHESTRATION_DIR}/ is a Dagster project whose one component is "
        f"Dex's dbt component over {PROJECT_DIR}/, with a dex_schedule.yml "
        "derived from the declarations: "
        f"{MART_MODEL}'s {MART_DEADLINE} {MART_TIMEZONE} deadline, and "
        "observation of the shipments source, which has a loaded_at_field. "
        "dg dev runs it with no network: it names the prod target of its own "
        "profiles.yml (a schema of the same file, which names it by the absolute "
        "path it has now: moved, edit that path), installs no package, "
        "and keeps the build the demo seeded in target/. "
        f"{DAGSTER_HOME_DIR}/ is its DAGSTER_HOME, where its run history "
        "stays. .dex/config.yml names orchestration.path alone: "
        "orchestration.instance.url, which points dex maintain incidents at "
        "that history, and orchestration.vendor, which has later plans derive "
        "the schedule and load the code location, are next steps for you to "
        "set. DuckDB lets one "
        "process write the file at a time: a run that meets the observation "
        "probe's read fails on the file's lock and is not retried: run it "
        "again once the probe has read"
    ]
    if missing:
        notes.append(
            "this environment lacks the [dagster] extra "
            f"({', '.join(missing)}), so dg dev is not installed here; the "
            "orchestration project was written anyway, and the next steps "
            f"install it with {INSTALL_COMMAND}"
        )
    return notes


def _create_config(config: DexConfig, path: Path, made: list[Path]) -> str:
    """Write the demo's config to ``path`` exclusively and return its text.

    Not ``save_config``, which replaces a file already there: the demo creates
    and never replaces, so a config that appeared since the demo looked (a
    second ``dex demo`` in the same directory) is refused, untouched. The file
    is recorded in ``made`` as soon as it is opened, for the caller's rollback.
    A write that fails part way removes the file it opened and its record, so
    the caller's rollback has nothing of this function's to find.
    """

    text = config_yaml(config)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        # "x", and no newline argument: the same text and line endings
        # `save_config` would write, only never over an existing file.
        handle = path.open("x", encoding="utf-8")
    except FileExistsError:
        raise DemoTargetExistsError(
            f"'{path.as_posix()}' appeared while dex demo ran, so another run "
            "is likely writing to this directory. It was left as it is, and "
            "nothing this run made was kept"
        ) from None
    made.append(path)
    try:
        with handle:
            handle.write(text)
    except BaseException:
        path.unlink(missing_ok=True)
        made.remove(path)
        raise
    return text


def _foreign_left(owned: Path, made: set[Path]) -> list[Path]:
    """The topmost paths under ``owned`` this run did not make and so left:
    a folder another process wrote inside the demo's own, named whole rather
    than file by file (#1898)."""

    left: list[Path] = []
    if not _is_folder(owned):
        return left
    try:
        children = sorted(owned.iterdir())
    except OSError:
        return left
    for child in children:
        if child not in made:
            left.append(child)
        elif _is_folder(child):
            left.extend(_foreign_left(child, made))
    return left


def _is_folder(path: Path) -> bool:
    """Whether ``path`` is a folder of its own, not a link to one. A folder
    that cannot be read answers no rather than raising: this scan only
    reports what a rollback left, so its failure must neither replace the
    original error nor stop the rest of the rollback."""

    try:
        return path.is_dir() and not path.is_symlink()
    except OSError:
        return False


def cmd_demo(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    """Build the demo warehouse and return the one envelope the contract expects.

    Takes the engine for signature consistency with every other command shim and
    deliberately does not use it: demo reaches no warehouse, no store, and no
    project, so anything it read off the engine would be a connection it has no
    business resolving. The directory it writes into is ``--repo-root`` (the
    shell cwd by default), read straight off ``args`` for the same reason.
    """

    read_path = getattr(args, "path", None)
    if read_path:
        raise DemoPathError(
            "dex demo takes the file to create as a positional argument, not "
            "--path: everywhere else --path names the warehouse dex reads, and "
            f"this is the one command that writes one. Use `dex demo {read_path}`"
        )

    # The raw run directory, not `repo_root(args)` and not `engine.repo_root`:
    # both walk up to whichever config owns the tree, and `dex --repo-root R demo`
    # has to land exactly where `cd R && dex demo` does, so that the shadowing
    # check below still sees a config above R as one to leave alone. An absolute
    # target ignores the run directory, because pathlib's join drops the left
    # side when the right one is absolute.
    run_dir = Path(getattr(args, "repo_root", None) or ".")
    named = Path(getattr(args, "target", None) or DEMO_FILENAME)
    target = run_dir / named

    # The config goes beside the warehouse, and only where nothing above already
    # owns one: `resolve_dex_root` is the same walk every command uses to find
    # its project, so agreeing with it here is what stops the demo shadowing a
    # real config with one of its own. What gets reported is relative to the run
    # directory, the way every writer reports the files it wrote under its root.
    # Spelled with forward slashes on every platform, the rule `_relative` in
    # `transform/dev_target.py` follows: these are labels a caller compares
    # against paths in configuration, and `.dex/config.yml` is one everywhere.
    root = target.parent
    config_path = root / DEX_DIR / CONFIG_FILE
    config_rel = (named.parent / DEX_DIR / CONFIG_FILE).as_posix()
    existing_root = resolve_dex_root(root)
    # The dbt project is wiring too, so it lands only where the config does: a
    # project under someone else's config would be found by no command. Its
    # directory is refused before the warehouse is created, so a refused call
    # has written nothing at all.
    if existing_root is None and root.is_dir():
        refuse_target_name(target)
        refuse_collision(root)
    # The one clock the demo reads (#1477): the seeded runs, and the build the
    # project's artifacts record, are dated back from it, so the incident they
    # hold is still open when the tour reaches it, and the project's source
    # files are dated from the oldest of them. Every other date is anchored.
    generated_at = datetime.now(UTC)
    runs = seeded_runs(generated_at) if existing_root is None else ()
    extra = (
        shipments_table(runs) + history_tables(build_tables(), target.name, runs)
        if runs
        else ()
    )
    warehouse = generate_demo_warehouse(target, extra=extra)
    created = [named.as_posix()]
    diffs: list[dict[str, Any]] = []
    warnings: list[str] = []

    # The printed commands are typed into the caller's shell, wherever this one
    # ran from. So they carry the same --repo-root, or the cache `explore map`
    # writes would land in the cwd, and a --path is spelled from the cwd too,
    # because a live --path resolves against the shell rather than the root.
    # Forward slashes again: a backslash path comes out in single quotes, which
    # cmd passes through as part of the path, while the POSIX form of an
    # ordinary path needs no quoting and types the same into any shell.
    rerun = (
        "" if run_dir == Path() else f" --repo-root {shlex.quote(run_dir.as_posix())}"
    )
    explicit = f"{rerun} --path {shlex.quote(target.as_posix())}"
    # The incident commands read the dbt project, which is found from the
    # config's root, so they name that root rather than the file.
    rooted: str | None = None
    orchestration_steps: list[dict[str, str]] = []
    missing: list[str] = []
    if existing_root is None:
        made_dex_dir = not config_path.parent.exists()
        # Filled by `_create_config` the moment it opens the file, not after it
        # returns, so an interrupt as it returns still finds the config to undo.
        config_made: list[Path] = []
        # Filled by `write_project` as it creates the demo's directory and
        # every file and folder under it, and by `write_orchestration` with
        # its own: a later step that fails takes back exactly those, newest
        # first, and nothing another process wrote (#1898).
        project_made: list[Path] = []
        made_files: list[Path] = []
        made_dirs: list[Path] = []
        # BaseException, not Exception: an interrupt part way is cleaned up
        # like a failure, or the next run would refuse the warehouse it left.
        # What this leaves open: the steps between the warehouse's creation
        # and this `try` (no I/O, only text), the one step between the config's
        # open and its record, and `generate_demo_warehouse`'s own rollback,
        # which predates the project and undoes an `Exception` but not an
        # interrupt inside it.
        try:
            project = build_project(warehouse.tables, target.name, runs)
            # The profile Dagster runs dbt with names the file by its absolute
            # path (`.orchestration` says why), spelled as it is now.
            orchestration = build_orchestration(
                target.resolve(), generated_at, released_version()
            )
            config_text = _create_config(
                DexConfig(
                    connector="duckdb",
                    duckdb=DuckDBTarget(path=target.name),
                    dbt_project_dir=PROJECT_DIR,
                    orchestration=demo_orchestration_config(),
                ),
                config_path,
                config_made,
            )
            written = write_project(root, project, project_made, made_files, made_dirs)
            # Under the demo's directory, which this run created: what it
            # writes joins the same tracked rollback below.
            orchestration_files, orchestration_dirs = write_orchestration(
                root, orchestration
            )
            made_files.extend(orchestration_files)
            made_dirs.extend(orchestration_dirs)
            created.append(config_rel)
            diffs.append(file_diff(config_rel, None, config_text))
            prefix = named.parent
            created.extend((prefix / path).as_posix() for path in written)
            diffs.extend(
                file_diff((prefix / PROJECT_DIR / path).as_posix(), None, text)
                for path, text in project.sources
            )
            # Every orchestration file is hand-authored, so each is a diff too, as
            # `transform init --orchestrator dagster` reports its own.
            created.extend(
                (prefix / path).as_posix() for path, _ in orchestration.files
            )
            diffs.extend(
                file_diff((prefix / path).as_posix(), None, text)
                for path, text in orchestration.files
            )
            # The config only resolves for commands rooted where it landed, so the
            # tour names the file unless that is the run directory itself.
            flags = rerun if named.parent == Path() else explicit
            rooted = (
                rerun
                if named.parent == Path()
                else f" --repo-root {shlex.quote((run_dir / named.parent).as_posix())}"
            )
            # `dg dev` is run from the same shell: the project as the shell names
            # it, and DAGSTER_HOME by its absolute path, which Dagster requires.
            base = run_dir / named.parent
            missing = extra_missing()
            orchestration_steps = _orchestration_steps(
                rooted,
                dg_dev_command(
                    base / ORCHESTRATION_DIR,
                    (base / DAGSTER_HOME_DIR).resolve(),
                    install_pending=bool(missing),
                ),
                missing,
                next(
                    (entry.cron or "", entry.tz or "")
                    for entry in orchestration.derivation.entries
                    if entry.identity == ("model", MART_MODEL)
                ),
            )
        except BaseException as error:
            # Nothing half-made is left for a later command to read as real,
            # and nothing this run did not make is removed: only the tracked
            # files and folders go, newest first, so a folder another process
            # wrote inside the demo's own stays, and so do a config another
            # run wrote since the check above and a .dex/ that was there
            # before (a cache). Every path left, stuck or foreign, is named
            # in the error the caller gets, which stays the original (#1898).
            left = rollback_paths(made_files, made_dirs)
            if project_made:
                left.extend(
                    _foreign_left(project_made[0], set(made_files) | set(made_dirs))
                )
            if config_made:
                left.extend(rollback_paths([config_path], []))
            if made_dex_dir:
                left.extend(rollback_paths([], [config_path.parent]))
            left.extend(rollback_paths([target], []))
            name_left(error, left)
            raise
    else:
        warnings.append(
            f"'{existing_root}' already has a .dex/config.yml and it was left "
            "untouched; the commands below name the demo warehouse explicitly "
            "rather than repointing your project at it. The demo's dbt project, "
            "and the incident it holds, need a directory of their own: run dex "
            "demo outside that project to see them"
        )
        flags = explicit

    return to_envelope(
        DemoResult(
            path=named.as_posix(),
            seed=warehouse.seed,
            row_count=warehouse.row_count,
            tables=[
                {
                    "name": t.name,
                    "schema": t.schema or "main",
                    "row_count": len(t.rows),
                    "note": t.note,
                }
                for t in warehouse.tables
            ],
            created=created,
            next_steps=_next_steps(
                flags, rooted, late_shipments(extra), orchestration_steps
            ),
            diffs=diffs,
            warnings=warnings,
            notes=[
                "the shop's data is generated from a pinned seed, so every run of "
                "this command produces the same rows and the counts quoted in the "
                "docs are the counts you have. Elementary's history beside it is "
                "dated back from when this command ran, and so are the "
                "shipments the dbt project reads beside it, so only their times "
                "differ from one run to the next",
                "the flaws are deliberate: a broken grain, a key that mixes id "
                "schemes, a join with no overlap, an empty table, two columns "
                "whose declared type contradicts their content, and personal data "
                "alongside two false positives",
                *(
                    [
                        f"{PROJECT_DIR}/ is a dbt project over three of the tables, "
                        "with the artifacts its last dbt build left in "
                        f"{PROJECT_DIR}/target/ and the Elementary history of "
                        "seven weekly builds in main_elementary. They are "
                        "seeded, not built: the demo runs no dbt and installs no "
                        "package. Those builds are dated back from the moment "
                        "the demo ran, unlike the shop's data, so the incident "
                        "is still open when you read it, for about three weeks. "
                        f"In the last two the test {_FAILING_TEST_NAME} failed, "
                        "because of the batch loaded twice, and in the last one "
                        f"{_LATE_TEST_NAME} failed, because the last twelve hours' "
                        "shipments landed after it started; the shipments are "
                        "dated from that build too. Its three staging "
                        "views and its semantic layer's time spine were not "
                        "built, so `dex maintain verify` reports them as "
                        "no_relation until a build makes them. Run `dex "
                        "transform deps` before `dex transform build --target "
                        "dev`: the demo's dbt_packages/elementary/ holds only "
                        "the recorded release, which the build reads as "
                        "installed, so it would not install the package itself"
                    ]
                    if rooted is not None
                    else []
                ),
                *(_orchestration_notes(missing) if rooted is not None else []),
            ],
        )
    )
