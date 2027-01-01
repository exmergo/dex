"""The end-to-end chain on ``dex demo`` (#1744), shared by the modules that run it.

One function per step, in the order the chain runs them, and the pieces each
step reads:

- :func:`network_guard`: a ``sitecustomize`` every Python process the chain
  starts imports, which records and refuses any Python socket that is not
  loopback and any Python name lookup (``getaddrinfo``, ``gethostbyname``,
  ``gethostbyname_ex``, ``gethostbyaddr``, ``getnameinfo``) that would leave
  the machine. It sees Python's sockets, not a native library's (gRPC's C core,
  DuckDB's extension loader). The same guard is
  installed in the test's own process. With it the environment sets the closed
  loopback proxy the plan's load check uses, so dagster-dbt's ``dbt --version``
  reaches no package index, and turns Dagster's and dbt's telemetry off.
- :func:`demo`: ``dex demo`` with its seeded failing builds left out, the
  vendor set, the mart's deadline and the derived ``dex_schedule.yml`` removed,
  and the batch the loader delivered twice set aside.
- :func:`declare`, :func:`apply` and :func:`build`: steps 1 to 3, through the
  engine.
- :class:`Schedule`: step 4's pieces on one Dagster instance kept on disk: the
  automation conditions evaluated at fixed times and the runs they request, the
  observation sensor, the scheduled-checks job and the diagnosis sensor.
- :func:`load_twice`: step 5, the batch delivered again.
- :func:`read_incidents`: step 7, the instance served and read by ``maintain``.
- :func:`partitioned_plan` and :func:`partitioned`: step 8's model and its range.

Every "ran" a test asserts is read from what Dagster, dbt or the warehouse did:
the warehouse's relations, dbt's ``run_results.json``, Dagster's
materializations, observations and check evaluations. Nothing here imports
Dagster at module level, so the folder collects without the ``[dagster]``
extra.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.config import load_config
from exmergo_dex_core.demo import commands as demo_commands
from exmergo_dex_core.demo import elementary as seeded
from exmergo_dex_core.demo.orchestration import DAGSTER_HOME_DIR, PACKAGE
from exmergo_dex_core.demo.project import (
    MART_DEADLINE,
    MART_DEADLINE_COLUMN,
    MART_MODEL,
    MART_TIMEZONE,
    PROJECT_DIR,
)
from exmergo_dex_core.transform.commands import BuildFailedError
from exmergo_dex_core.transform.orchestration_load_check import (
    CLOSED_PROXY,
    LOOPBACK,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .fixture import OrchestrationFixture
from .harness import Materialization, _result, load_definitions

#: The demo's loader table that holds the batch delivered twice, and its model.
ORDER_ITEMS = "main.order_items"
STAGED = "stg_order_items"
#: The dbt test the double load fails.
UNIQUE = "unique_stg_order_items_order_item_id"
#: The source the schedule observes.
SHIPMENTS = "main.shipments"
#: The models the demo builds.
MODELS = (
    "metricflow_time_spine",
    STAGED,
    "stg_orders",
    "stg_shipments",
    MART_MODEL,
)
#: The relation the demo's Dagster runs build into.
DEPLOY_SCHEMA = "prod"
#: The schema Dex's dev target builds into on the demo.
DEV_SCHEMA = "main"

#: Step 1's declarations: the mart's deadline, and a grain on the staged order
#: items so a Dex check catches a double load.
DEADLINE = {
    "model": MART_MODEL,
    "columns": {
        MART_DEADLINE_COLUMN: {
            "role": "time",
            "freshness": {
                "deadline": MART_DEADLINE,
                "timezone": MART_TIMEZONE,
                "basis": "capture",
            },
        }
    },
}
GRAIN = {"model": STAGED, "grain": ["order_item_id"]}

#: Step 8's model: incremental over ``stg_shipments``, with a ``unique_key``
#: and one flat watermark comparison, as a ``partitions`` declaration needs.
PARTITIONED_MODEL = "fct_shipments_daily"
PARTITIONED_SQL = (
    "{{ config(materialized='incremental', unique_key='shipment_id', "
    "incremental_strategy='delete+insert') }}\n"
    "select shipment_id, carrier, parcels, shipped_at, loaded_at\n"
    "from {{ ref('stg_shipments') }}\n"
    "{% if is_incremental() %}\n"
    "where loaded_at > (select max(loaded_at) from {{ this }})\n"
    "{% endif %}\n"
)

#: The macro a partitioned run reads its models' relations through (#1740).
RELATIONS_MACRO = "dex_relations_exist"

#: The process pins a deployment load sets (#1720).
PINNED = ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")


# --- the network guard ----------------------------------------------------------------

#: Where the guard writes, named to every process through the environment.
GUARD_LOG_ENV = "DEX_TEST_NETWORK_LOG"
GUARD_STARTED_ENV = "DEX_TEST_NETWORK_STARTED"

#: The guard, as every Python process imports it. It reads where to write at
#: each attempt, so a child given another log writes there.
GUARD_SOURCE = """\
import ipaddress as _ipaddress
import json as _json
import os as _os
import socket as _socket
import sys as _sys


def _dex_note(kind, host, port):
    path = _os.environ.get("DEX_TEST_NETWORK_LOG")
    if path:
        argv = [str(a) for a in (getattr(_sys, "argv", None) or [])][:3]
        with open(path, "a", encoding="utf-8") as out:
            out.write(_json.dumps({"kind": kind, "host": str(host), "port": port,
                                   "pid": _os.getpid(), "argv": argv}) + "\\n")


def _dex_loopback(host):
    if host is None:
        return True
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    text = str(host).split("%")[0].strip("[]")
    if text.lower() in ("", "localhost"):
        return True
    try:
        return _ipaddress.ip_address(text).is_loopback
    except ValueError:
        return False


def _dex_address(host):
    try:
        _ipaddress.ip_address(str(host).split("%")[0].strip("[]"))
        return True
    except ValueError:
        return False


def _dex_split(address):
    if isinstance(address, tuple) and address:
        return address[0], (address[1] if len(address) > 1 else None)
    return None, None


_dex_connect = _socket.socket.connect
_dex_connect_ex = _socket.socket.connect_ex
_dex_sendto = _socket.socket.sendto
_dex_getaddrinfo = _socket.getaddrinfo
_dex_gethostbyname = _socket.gethostbyname
_dex_gethostbyname_ex = _socket.gethostbyname_ex
_dex_gethostbyaddr = _socket.gethostbyaddr
_dex_getnameinfo = _socket.getnameinfo
_dex_own = _socket.gethostname().lower()


def _dex_local(host):
    # Loopback, an address, or this machine's own name: no lookup leaves it.
    if host is None or _dex_loopback(host) or _dex_address(host):
        return True
    return str(host).lower() == _dex_own


def _dex_guarded_connect(self, address):
    host, port = _dex_split(address)
    if not _dex_loopback(host):
        _dex_note("connect", host, port)
        raise OSError("network refused by the test guard")
    return _dex_connect(self, address)


def _dex_guarded_connect_ex(self, address):
    host, port = _dex_split(address)
    if not _dex_loopback(host):
        _dex_note("connect", host, port)
        return 13
    return _dex_connect_ex(self, address)


def _dex_guarded_sendto(self, data, *rest):
    host, port = _dex_split(rest[-1]) if rest else (None, None)
    if not _dex_loopback(host):
        _dex_note("sendto", host, port)
        raise OSError("network refused by the test guard")
    return _dex_sendto(self, data, *rest)


def _dex_refuse_lookup(host, port):
    _dex_note("lookup", host, port)
    raise _socket.gaierror(_socket.EAI_NONAME, "name lookup refused by the test guard")


def _dex_guarded_getaddrinfo(host, *rest, **kwargs):
    if not _dex_local(host):
        _dex_refuse_lookup(host, rest[0] if rest else kwargs.get("port"))
    return _dex_getaddrinfo(host, *rest, **kwargs)


def _dex_guarded_gethostbyname(host):
    if not _dex_local(host):
        _dex_refuse_lookup(host, None)
    return _dex_gethostbyname(host)


def _dex_guarded_gethostbyname_ex(host):
    if not _dex_local(host):
        _dex_refuse_lookup(host, None)
    return _dex_gethostbyname_ex(host)


def _dex_guarded_gethostbyaddr(host):
    # A reverse lookup of an address other than loopback asks a resolver.
    if not (_dex_loopback(host) or str(host).lower() == _dex_own):
        _dex_refuse_lookup(host, None)
    return _dex_gethostbyaddr(host)


def _dex_guarded_getnameinfo(address, flags):
    host, port = _dex_split(address)
    if not _dex_loopback(host):
        _dex_refuse_lookup(host, port)
    return _dex_getnameinfo(address, flags)


def _dex_role():
    # The program this process runs: a script's name, or the module after -m.
    argv = [str(a) for a in (getattr(_sys, "argv", None) or [])]
    if argv[:1] == ["-m"]:
        orig = [str(a) for a in (getattr(_sys, "orig_argv", None) or [])]
        return orig[orig.index("-m") + 1] if "-m" in orig[:-1] else "-m"
    return _os.path.splitext(_os.path.basename(argv[0]))[0] if argv else ""


_dex_started = _os.environ.get("DEX_TEST_NETWORK_STARTED")
if _dex_started:
    with open(_dex_started, "a", encoding="utf-8") as _out:
        _out.write(_json.dumps({"pid": _os.getpid(), "role": _dex_role()}) + "\\n")
_socket.socket.connect = _dex_guarded_connect
_socket.socket.connect_ex = _dex_guarded_connect_ex
_socket.socket.sendto = _dex_guarded_sendto
_socket.getaddrinfo = _dex_guarded_getaddrinfo
_socket.gethostbyname = _dex_guarded_gethostbyname
_socket.gethostbyname_ex = _dex_guarded_gethostbyname_ex
_socket.gethostbyaddr = _dex_guarded_gethostbyaddr
_socket.getnameinfo = _dex_guarded_getnameinfo
"""


@dataclass
class Guard:
    """Where the guard records attempts and the processes it started in."""

    folder: Path
    log: Path
    started: Path

    def attempts(self) -> list[dict[str, Any]]:
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text("utf-8").splitlines()]

    def processes(self) -> list[tuple[str, str]]:
        """Each record of a process the guard started in, as its pid and role.
        A list, not a map by pid: a process that execs another Python, or a
        reused pid, records again, and each record keeps its role."""

        if not self.started.exists():
            return []
        lines = self.started.read_text("utf-8").splitlines()
        return [(str(r["pid"]), r["role"]) for r in map(json.loads, lines)]

    def children(self, control: list[dict[str, Any]]) -> list[tuple[str, str]]:
        """The records of the processes the guard started in other than this
        one and the planted control child, as pid and role: the ones the chain
        itself started."""

        planted = {str(attempt["pid"]) for attempt in control}
        own = str(os.getpid())
        return [
            (pid, role)
            for pid, role in self.processes()
            if pid not in planted and pid != own
        ]


#: The processes the chain starts that could reach the network, by the role
#: each records when the guard installs: dbt (which asks PyPI through
#: ``dbt --version``), ``dg check defs`` and the webserver step 7 reads.
ROLES = frozenset({"dbt", "dg", "dagster_webserver"})


#: The name lookups the guard wraps, beside the socket methods.
_LOOKUPS = (
    "getaddrinfo",
    "gethostbyname",
    "gethostbyname_ex",
    "gethostbyaddr",
    "getnameinfo",
)


@contextlib.contextmanager
def network_guard(folder: Path) -> Iterator[Guard]:
    """The guard on this process and every Python process it starts, the closed
    proxy, and telemetry off, for the ``with`` block; all put back after it."""

    folder.mkdir(parents=True, exist_ok=True)
    guard = Guard(folder, folder / "attempts.jsonl", folder / "started.txt")
    (folder / "sitecustomize.py").write_text(GUARD_SOURCE, encoding="utf-8")
    existing = os.environ.get("PYTHONPATH")
    saved_methods = (
        socket.socket.connect,
        socket.socket.connect_ex,
        socket.socket.sendto,
    )
    saved_functions = {name: getattr(socket, name) for name in _LOOKUPS}
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(GUARD_LOG_ENV, str(guard.log))
        patch.setenv(GUARD_STARTED_ENV, str(guard.started))
        patch.setenv(
            "PYTHONPATH",
            os.pathsep.join([str(folder), *([existing] if existing else [])]),
        )
        # The load check's own closed proxy (#1724): a proxy-aware client is
        # sent to a loopback port nothing listens on, and loopback is not.
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            patch.setenv(name, CLOSED_PROXY)
            patch.setenv(name.lower(), CLOSED_PROXY)
        patch.setenv("grpc_proxy", CLOSED_PROXY)
        for name in ("NO_PROXY", "no_proxy", "no_grpc_proxy"):
            patch.setenv(name, LOOPBACK)
        patch.setenv("DO_NOT_TRACK", "1")
        patch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "False")
        exec(compile(GUARD_SOURCE, str(folder / "sitecustomize.py"), "exec"), {})  # noqa: S102
        try:
            yield guard
        finally:
            (
                socket.socket.connect,
                socket.socket.connect_ex,
                socket.socket.sendto,
            ) = saved_methods
            for name, function in saved_functions.items():
                setattr(socket, name, function)


#: A child that tries the network twice: a connection to a documentation
#: address (TEST-NET-1, never routed) and a lookup of the index ``dbt
#: --version`` asks.
CONTROL_SOURCE = """\
import json, os, socket
names = ("HTTPS_PROXY", "NO_PROXY", "DO_NOT_TRACK", "DBT_SEND_ANONYMOUS_USAGE_STATS")
print("env: " + json.dumps({name: os.environ.get(name) for name in names}))
for attempt in (
    lambda: socket.create_connection(("192.0.2.1", 53), timeout=2),
    lambda: socket.getaddrinfo("pypi.org", 443),
):
    try:
        attempt()
        print("reached")
    except OSError as error:
        print("refused: " + str(error))
"""


def control(guard: Guard, folder: Path) -> tuple[subprocess.CompletedProcess, list]:
    """The guard's positive control: a planted child that tries the network,
    run with its own log so the chain's stays the chain's."""

    folder.mkdir(parents=True, exist_ok=True)
    script = folder / "planted_child.py"
    script.write_text(CONTROL_SOURCE, encoding="utf-8")
    log = folder / "control.jsonl"
    done = subprocess.run(  # noqa: S603 - this interpreter, a script it wrote
        [sys.executable, str(script)],
        env={**os.environ, GUARD_LOG_ENV: str(log)},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    attempts = (
        [json.loads(line) for line in log.read_text("utf-8").splitlines()]
        if log.exists()
        else []
    )
    return done, attempts


# --- the base: dex demo, with what the chain sets up ---------------------------------


@dataclass(frozen=True)
class Demo:
    """A demo set up for the chain, named as the harness reads a fixture."""

    fixture: OrchestrationFixture

    @property
    def root(self) -> Path:
        return self.fixture.root

    @property
    def dbt_dir(self) -> Path:
        return self.fixture.dbt_dir

    @property
    def orchestration_dir(self) -> Path:
        return self.fixture.orchestration_dir

    @property
    def schedule(self) -> Path:
        return self.fixture.schedule

    @property
    def home(self) -> Path:
        return self.root / DAGSTER_HOME_DIR

    @property
    def defs_yaml(self) -> Path:
        return (
            self.orchestration_dir
            / "src"
            / PACKAGE
            / "defs"
            / "analytics"
            / "defs.yaml"
        )

    def fresh(self) -> Demo:
        """The same demo with its config read again."""

        config = load_config(self.root)
        assert config is not None
        return Demo(replace_config(self.fixture, config))


def replace_config(fixture: OrchestrationFixture, config: Any) -> OrchestrationFixture:
    return OrchestrationFixture(
        root=fixture.root, variant=fixture.variant, config=config
    )


def demo(root: Path) -> Demo:
    """``dex demo`` in ``root``, set up for the chain.

    - Its seeded builds keep only the passing ones, as
      ``tests/demo/test_project.py`` does for its clean case, so no incident is
      open before the chain runs one.
    - ``orchestration.vendor: dagster``, which the demo leaves unset.
    - The mart's deadline and the derived ``dex_schedule.yml`` removed, so step
      1's declaration is a change and the plan writes the schedule afresh.
    - The batch the loader delivered twice set aside.
    - Shipments landed now. The demo dates its shipments back from the newest
      seeded build, so with the failing builds left out they end two weeks
      ago, and the freshness test step 3's build runs on ``stg_shipments``
      (twelve hours on ``shipped_at``) would fail and skip the mart.
    """

    root.mkdir(parents=True, exist_ok=True)
    kept = tuple(run for run in seeded._SCHEDULE if run[2] != "fail")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            demo_commands, "seeded_runs", lambda at: seeded.seeded_runs(at, kept)
        )
        with contextlib.redirect_stdout(io.StringIO()) as out:
            code = main(["--repo-root", str(root), "demo"])
    assert code == 0, out.getvalue()
    edit_config(root, {"vendor": "dagster"})
    _strip_deadline(root / PROJECT_DIR)
    # The demo records the release alone; a file beside it stands in for an
    # installed package so this offline test does not fetch dependencies.
    (root / PROJECT_DIR / "dbt_packages/elementary/macros").mkdir()
    (root / PROJECT_DIR / "dbt_packages/elementary/macros/example.sql").write_text(
        "{% macro example() %}{{ return(1) }}{% endmacro %}\n", encoding="utf-8"
    )
    config = load_config(root)
    assert config is not None
    made = Demo(OrchestrationFixture(root=root, variant="demo", config=config))
    made.schedule.unlink()
    set_aside(made)
    land(made)
    return made


def edit_config(root: Path, orchestration: Mapping[str, Any]) -> None:
    """Merge ``orchestration`` into ``.dex/config.yml``'s ``orchestration``."""

    path = root / ".dex" / "config.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document.setdefault("orchestration", {}).update(orchestration)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _strip_deadline(dbt_dir: Path) -> None:
    path = dbt_dir / "models" / "marts" / f"{MART_MODEL}.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (model,) = document["models"]
    stripped = 0
    for column in model["columns"]:
        dex = ((column.get("config") or {}).get("meta") or {}).get("dex") or {}
        if dex.pop("freshness", None) is not None:
            stripped += 1
    assert stripped == 1, "the demo's mart declares no deadline to strip"
    path.write_text(
        "version: 2\n\n"
        + yaml.safe_dump({"models": document["models"]}, sort_keys=False),
        encoding="utf-8",
    )


def mart_declares_a_deadline(made: Demo) -> bool:
    path = made.dbt_dir / "models" / "marts" / f"{MART_MODEL}.yml"
    return "deadline" in path.read_text(encoding="utf-8")


def break_location(made: Demo) -> None:
    """A code location that does not load: ``project`` misspelled in the
    demo's ``defs.yaml``, the plant upstream's demo test uses."""

    document = yaml.safe_load(made.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"]["projet"] = document["attributes"].pop("project")
    made.defs_yaml.write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )


# --- the loader ---------------------------------------------------------------------


def execute(made: Demo, *sql: str) -> None:
    import duckdb

    with duckdb.connect(str(made.fixture.warehouse)) as connection:
        for statement in sql:
            connection.execute(statement)


def query(made: Demo, sql: str) -> list[tuple[Any, ...]]:
    import duckdb

    with duckdb.connect(str(made.fixture.warehouse), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def set_aside(made: Demo) -> None:
    """Set the batch delivered twice aside, so ``order_item_id`` is unique."""

    execute(
        made,
        f"create table main._twice as select * from {ORDER_ITEMS} "  # noqa: S608
        "qualify row_number() over "
        "(partition by order_item_id order by order_item_id) > 1",
        f"create or replace table {ORDER_ITEMS} as select * from {ORDER_ITEMS} "  # noqa: S608
        "qualify row_number() over "
        "(partition by order_item_id order by order_item_id) = 1",
    )


def load_twice(made: Demo) -> int:
    """Step 5: the loader delivers the batch again. Returns the rows it added."""

    execute(made, f"insert into {ORDER_ITEMS} by name select * from main._twice")  # noqa: S608
    ((rows,),) = query(made, "select count(*) from main._twice")
    return int(rows)


def duplicated_keys(made: Demo) -> int:
    ((count,),) = query(
        made,
        f"select count(*) - count(distinct order_item_id) from {ORDER_ITEMS}",  # noqa: S608
    )
    return int(count)


def land(made: Demo, rows: int = 2) -> None:
    """New shipments from the loader, captured now: what the observation
    sensor reads as the source's data arriving."""

    stamp = datetime.now(UTC).replace(tzinfo=None, microsecond=0).isoformat(sep=" ")
    for n in range(rows):
        execute(
            made,
            f"insert into {SHIPMENTS} (shipment_id, carrier, parcels, shipped_at, "  # noqa: S608
            f"loaded_at) values ('landed-{time.time_ns()}-{n}', 'north', 1, "
            f"timestamp '{stamp}', timestamp '{stamp}')",
        )


def relations(made: Demo) -> dict[tuple[str, str], str]:
    """Every relation in the warehouse, by schema and name, with its type."""

    rows = query(
        made,
        "select table_schema, table_name, table_type from information_schema.tables",
    )
    return {(str(s), str(n)): str(t) for s, n, t in rows}


# --- steps 1 to 3: plan, apply, build through Dagster ---------------------------------


def declare(made: Demo, declarations: Sequence[Mapping[str, Any]]) -> Any:
    """Steps 1 and 2: the declarations planned with the load check on
    (``no_parse=False``, which every build-through helper turns off)."""

    with DexEngine.from_repo(str(made.root)) as engine:
        return engine.plan(
            "declare the mart's deadline and the order items' grain",
            declarations=list(declarations),
            no_parse=False,
        )


def stored_plans(made: Demo) -> list[str]:
    with DexEngine.from_repo(str(made.root)) as engine:
        return [plan.plan_id for plan in engine.plans().plans]


def apply(made: Demo, plan_id: str) -> Any:
    with DexEngine.from_repo(str(made.root)) as engine:
        return engine.apply(plan_id)


def build(made: Demo, plan_id: str) -> tuple[Any, float]:
    """Step 3: the dev build of the plan, through Dagster, and when it began.
    A failed build's result is returned, not raised."""

    began = time.time()
    with DexEngine.from_repo(str(made.root)) as engine:
        try:
            result = engine.build(target="dev", verify=True, for_plan=plan_id)
        except BuildFailedError as failed:
            result = failed.result
    return result, began


def run_results_since(made: Demo, began: float) -> list[dict[str, Any]]:
    """Each ``run_results.json`` dbt wrote under the dbt project since
    ``began``: what dbt says it was asked to do, and each node's status."""

    found = []
    for path in made.dbt_dir.rglob("run_results.json"):
        if path.stat().st_mtime < began:
            continue
        document = json.loads(path.read_text(encoding="utf-8"))
        found.append(
            {
                "path": path,
                "args": document.get("args") or {},
                "results": {
                    str(r.get("unique_id")): str(r.get("status"))
                    for r in document.get("results") or []
                },
            }
        )
    return found


def definitions(made: Demo, *, refresh: bool = True) -> Any:
    """The demo's definitions, loaded as ``dg dev`` loads them, with what a
    deployment load pins for its process put back."""

    from dagster_dbt.dbt_manifest import read_manifest_path

    # dagster-dbt caches a manifest by its path for the life of the process,
    # and the defs state is kept at one path: without this a second load in
    # one process reads the manifest the first load parsed. `dg dev` loads a
    # code location in a process of its own.
    read_manifest_path.cache_clear()
    before = {name: os.environ.get(name) for name in PINNED}
    try:
        return load_definitions(made.fixture, refresh=refresh)
    finally:
        for name, value in before.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


# --- step 4: the schedule on one instance ---------------------------------------------

#: Dagster's telemetry off in the instance's own file.
DAGSTER_YAML = "telemetry:\n  enabled: false\n"


def instance_home(folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "dagster.yaml").write_text(DAGSTER_YAML, encoding="utf-8")
    return folder


@dataclass(frozen=True)
class Evaluation:
    """One evaluation of the automation conditions, at a fixed time, and the
    run it requested, if any."""

    at: datetime
    requested: tuple[str, ...]
    run: Materialization | None = None


@dataclass
class Schedule:
    """Step 4's pieces, each driven as upstream's tests drive it, on one
    instance: Dagster's daemon is not run, and the ``ScheduleDefinition`` is
    not ticked."""

    definitions: Any
    instance: Any
    automation_cursor: Any = None
    observe_cursor: str | None = None
    diagnose_cursor: str | None = None

    def _tick(self, prefix: str, cursor: str | None) -> Any:
        import dagster as dg

        (sensor,) = (
            s for s in self.definitions.sensors or () if s.name.startswith(prefix)
        )
        result = sensor(
            dg.build_sensor_context(
                instance=self.instance, definitions=self.definitions, cursor=cursor
            )
        )
        for event in result.asset_events or ():
            self.instance.report_runless_asset_event(event)
        return result

    def observe(self) -> Any:
        """A tick of the observation sensor, its events stored as the daemon
        stores them."""

        result = self._tick("dex_observe", self.observe_cursor)
        self.observe_cursor = result.cursor
        return result

    def diagnose(self) -> Any:
        """A tick of the diagnosis sensor, its events stored."""

        result = self._tick("dex_diagnose", self.diagnose_cursor)
        self.diagnose_cursor = result.cursor
        return result

    def evaluate(self, at: datetime) -> Evaluation:
        """The automation conditions evaluated at ``at``, and the run they
        requested executed on the instance, as the daemon launches it."""

        import dagster as dg

        result = dg.evaluate_automation_conditions(
            defs=self.definitions,
            instance=self.instance,
            evaluation_time=at,
            cursor=self.automation_cursor,
        )
        self.automation_cursor = result.cursor
        requested = tuple(
            sorted(
                key.to_user_string()
                for key in self.definitions.resolve_all_asset_keys()
                if result.get_num_requested(key)
            )
        )
        return Evaluation(at=at, requested=requested, run=self.run(requested))

    def run(self, select: Sequence[str]) -> Materialization | None:
        import dagster as dg

        if not select:
            return None
        job = self.definitions.resolve_implicit_global_asset_job_def()
        return _result(
            job.execute_in_process(
                instance=self.instance,
                asset_selection=[dg.AssetKey.from_user_string(name) for name in select],
                raise_on_error=False,
            )
        )

    def scheduled_checks(self) -> Materialization:
        """The job the schedule file's ``jobs:`` entry names, by ``run_job``."""

        (name,) = (
            j.name
            for j in self.definitions.jobs or ()
            if j.name.startswith("dex_scheduled_checks")
        )
        job = self.definitions.resolve_job_def(name)
        return _result(
            job.execute_in_process(instance=self.instance, raise_on_error=False)
        )

    def stored(self, key: str, metadata: str) -> list[dict[str, Any]]:
        """The ``metadata`` entries the instance holds on ``key``'s observations."""

        import dagster as dg

        records = self.instance.fetch_observations(
            dg.AssetKey.from_user_string(key), limit=50
        ).records
        return [
            _value(r.asset_observation.metadata[metadata])
            for r in records
            if metadata in r.asset_observation.metadata
        ]


def _value(entry: Any) -> Any:
    return entry.data if hasattr(entry, "data") else getattr(entry, "value", entry)


def entries(result: Any, key: str) -> list[dict[str, Any]]:
    """The entries one sensor tick wrote under ``key``."""

    return [
        _value(event.metadata[key])
        for event in result.asset_events or ()
        if key in event.metadata
    ]


def day(n: int, hour: int, minute: int = 0) -> datetime:
    """A fixed evaluation time: day ``n`` of the chain's January, in UTC. The
    mart's cron is 05:00 in Rome (04:00 UTC in January) and the other models'
    05:00 UTC, so 03:00 is before every tick and 05:30 after them."""

    return datetime(2026, 1, 5 + n, hour, minute, tzinfo=UTC)


# --- step 7: the instance served, read by maintain ------------------------------------


@contextlib.contextmanager
def full_mode() -> Iterator[None]:
    """The engine in full mode for the ``with`` block, whatever a deployment
    load pinned, and the pins put back after it."""

    before = {name: os.environ.get(name) for name in PINNED}
    for name in PINNED:
        os.environ.pop(name, None)
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def read_incidents(made: Demo, url: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """``maintain incidents`` and ``maintain diagnose`` through the engine,
    with ``orchestration.instance.url`` naming the served instance."""

    from exmergo_dex_core.results import to_envelope

    edit_config(made.root, {"instance": {"url": url}})
    with full_mode(), DexEngine.from_repo(str(made.root)) as engine:
        incidents = to_envelope(engine.incidents()).data
        diagnosed = to_envelope(engine.diagnose()).data
    return incidents, diagnosed


# --- the chain, steps 1 to 7 ----------------------------------------------------------


@dataclass
class Story:
    """What each step did, read once by the tests of a module."""

    made: Demo
    guard: Guard
    control: tuple[subprocess.CompletedProcess, list[dict[str, Any]]]
    double_load: bool
    plan: Any = None
    build: Any = None
    build_began: float = 0.0
    #: dbt's own ``run_results.json`` files the dev build wrote, read at once.
    build_runs: list[dict[str, Any]] = field(default_factory=list)
    dev_before: dict[tuple[str, str], str] = field(default_factory=dict)
    dev_after: dict[tuple[str, str], str] = field(default_factory=dict)
    definitions: Any = None
    telemetry_enabled: bool | None = None
    baseline: Any = None
    landed: Any = None
    evaluations: dict[str, Evaluation] = field(default_factory=dict)
    jobs: dict[str, Materialization] = field(default_factory=dict)
    ticks: dict[str, Any] = field(default_factory=dict)
    stored_diagnoses: list[dict[str, Any]] = field(default_factory=list)
    added_rows: int = 0
    duplicated: dict[str, int] = field(default_factory=dict)
    url: str | None = None
    incidents: dict[str, Any] = field(default_factory=dict)
    diagnosed: dict[str, Any] = field(default_factory=dict)
    #: Where the one instance the chain runs on is kept.
    home: Path | None = None

    @property
    def clean(self) -> Materialization:
        """The run that built the order items before the batch came again."""

        run = self.evaluations["day 0, after the ticks"].run
        assert run is not None
        return run

    @property
    def second(self) -> Materialization:
        """The next day's run of the order items: with the batch loaded twice,
        or, in the clean-batch case, still clean."""

        run = self.evaluations["day 1, after the ticks"].run
        assert run is not None
        return run


def chain(folder: Path, guard: Guard, *, double_load: bool) -> Story:
    """Steps 1 to 7 on a fresh demo, under ``guard``. With ``double_load``
    false the batch is never delivered again: the clean-batch case."""

    from .harness import persistent_instance, serve_instance

    control_run = control(guard, folder / "control")
    made = demo(folder / "demo")
    story = Story(made=made, guard=guard, control=control_run, double_load=double_load)
    story.plan = declare(made, [DEADLINE, GRAIN])
    apply(made, story.plan.plan_id)
    story.dev_before = relations(made)
    story.build, story.build_began = build(made, story.plan.plan_id)
    story.build_runs = run_results_since(made, story.build_began)
    story.dev_after = relations(made)
    story.definitions = definitions(made)
    home = story.home = instance_home(folder / "dagster_home")
    with persistent_instance(home) as instance:
        story.telemetry_enabled = instance.telemetry_enabled
        schedule = Schedule(story.definitions, instance)
        story.baseline = schedule.observe()
        before, after = day(0, 3), day(0, 5, 30)
        story.evaluations["day 0, before the ticks"] = schedule.evaluate(before)
        story.evaluations["day 0, after the ticks"] = schedule.evaluate(after)
        land(made)
        story.landed = schedule.observe()
        story.evaluations["day 0, the rows landed"] = schedule.evaluate(day(0, 5, 45))
        story.evaluations["day 0, the parent built"] = schedule.evaluate(day(0, 6))
        story.jobs["clean"] = schedule.scheduled_checks()
        story.ticks["clean"] = schedule.diagnose()
        story.duplicated["clean"] = duplicated_keys(made)
        if double_load:
            story.added_rows = load_twice(made)
        story.duplicated["second"] = duplicated_keys(made)
        story.evaluations["day 1, before the ticks"] = schedule.evaluate(day(1, 3))
        story.evaluations["day 1, after the ticks"] = schedule.evaluate(day(1, 5, 30))
        story.jobs["second"] = schedule.scheduled_checks()
        story.ticks["second"] = schedule.diagnose()
        story.stored_diagnoses = schedule.stored(STAGED, "dex_diagnosis")
    with serve_instance(home) as served:
        story.url = served.url
        story.incidents, story.diagnosed = read_incidents(made, served.url)
    return story


# --- step 8: a partitioned model of its own -------------------------------------------


def _range_run(
    definitions: Any, instance: Any, first: str, last: str, *, full_refresh: bool | None
) -> Any:
    """``partition_runs.run``'s one run of the range, on ``instance``."""

    import dagster as dg
    from dagster._core.storage.tags import (
        ASSET_PARTITION_RANGE_END_TAG,
        ASSET_PARTITION_RANGE_START_TAG,
    )

    from .partition_runs import assets_def

    job = definitions.resolve_implicit_global_asset_job_def().get_subset(
        asset_selection={dg.AssetKey.from_user_string(PARTITIONED_MODEL)}
    )
    config: dict[str, Any] = {}
    if full_refresh is not None:
        op = assets_def(definitions, PARTITIONED_MODEL).op.name
        config = {"ops": {op: {"config": {"full_refresh": full_refresh}}}}
    return job.execute_in_process(
        instance=instance,
        raise_on_error=False,
        run_config=config,
        tags={
            ASSET_PARTITION_RANGE_START_TAG: first,
            ASSET_PARTITION_RANGE_END_TAG: last,
        },
    )


#: How far back step 8's partitions start: past the demo's oldest shipment.
PARTITION_DAYS = 42


def partitioned_plan(made: Demo, start: str) -> Any:
    """Step 8's plan: the model, and its declaration with ``partitions``,
    stored with the load check on."""

    edit = PlanEdit(
        path=f"models/marts/{PARTITIONED_MODEL}.sql",
        new_content=PARTITIONED_SQL,
        kind=EditKind.MODEL_SQL,
    )
    declaration = {
        "model": PARTITIONED_MODEL,
        "description": "One row per shipment, added a day at a time.",
        "grain": ["shipment_id"],
        "columns": {"shipment_id": {"role": "key"}, "loaded_at": {"role": "time"}},
        "partitions": {"grain": "day", "start": start},
    }
    with DexEngine.from_repo(str(made.root)) as engine:
        return engine.plan(
            "a partitioned model of shipments",
            edits=[edit],
            declarations=[declaration],
            no_parse=False,
        )


@dataclass
class PartitionedRun:
    """One partitioned run, read from Dagster, dbt and the warehouse."""

    first: str
    last: str
    result: Any
    started: list[list[str]]
    dbt_args: list[dict[str, Any]]
    relation: str | None
    rows: int | None


@dataclass
class Partitioned:
    """Step 8: the plan, the range read from one clock, and the runs."""

    now: datetime
    start: str
    plan: Any
    macro: Any
    keys: list[str]
    definitions: Any

    @property
    def week(self) -> tuple[str, str]:
        return self.keys[-7], self.keys[-1]


def partitioned(made: Demo, now: datetime | None = None) -> Partitioned:
    """Step 8's plan applied and its definitions loaded, with the range and
    the week read from one clock: ``now``, or the wall clock where none is
    given. That same time is the create time :func:`run_partitions` gives
    each run, so the whole range a run is held to is the range selected
    here, whenever the run itself executes (#1927).

    A plan that writes a model's SQL withholds the ``dex_relations_exist``
    macro a partitioned run reads its relations through, and its warning names
    the route: apply it, then ``transform macro dex_relations_exist`` in a plan
    of its own (#1740). That second plan is applied here too."""

    from .partition_runs import assets_def

    now = now if now is not None else datetime.now(UTC)
    start = (now.date() - timedelta(days=PARTITION_DAYS)).isoformat()
    plan = partitioned_plan(made, start)
    apply(made, plan.plan_id)
    with DexEngine.from_repo(str(made.root)) as engine:
        macro = engine.macro(RELATIONS_MACRO)
    apply(made, macro.plan_id)
    loaded = definitions(made)
    definition = assets_def(loaded, PARTITIONED_MODEL).partitions_def
    keys = list(definition.get_partition_keys(current_time=now))
    return Partitioned(
        now=now, start=start, plan=plan, macro=macro, keys=keys, definitions=loaded
    )


def _created_at(patch: pytest.MonkeyPatch, at: datetime) -> None:
    """Give every run record read while a run executes the create time ``at``.

    Dagster stamps a run's ``create_timestamp`` from the wall clock when it
    creates the run, and ``check_first_build`` reads the whole range at that
    stamp (``run_started``). Step 8 selects its keys at one time, so its runs
    are created at that same time here: only the stamp on the record read
    back changes, and the full-range validation itself runs as it does in
    production (#1927)."""

    import dagster as dg

    read = dg.DagsterInstance.get_run_record_by_id

    def record(instance: Any, run_id: str) -> Any:
        found = read(instance, run_id)
        return None if found is None else found._replace(create_timestamp=at)

    patch.setattr(dg.DagsterInstance, "get_run_record_by_id", record)


def run_partitions(
    made: Demo,
    step: Partitioned,
    first: str,
    last: str,
    *,
    full_refresh: bool | None,
    created_at: datetime | None = None,
    instance: Any = None,
) -> PartitionedRun:
    """One run of the model over ``first`` to ``last``, on ``instance`` where
    one is given (else an ephemeral one), every dbt command line it started
    recorded. The run is created at ``created_at``, or at the step's clock
    where none is given: the time its keys were selected at (#1927).

    It is the one run Dagster launches for a backfill of the range under the
    assets' single-run backfill policy, which the test reads on the asset:
    the range tags on one ``execute_in_process``, as ``partition_runs.run``
    starts it. No daemon launches it."""

    from .harness import run_results
    from .partition_runs import dbt_args_since, record_invocations, run

    before = run_results(made.root)
    with pytest.MonkeyPatch.context() as patch:
        started = record_invocations(patch)
        _created_at(patch, step.now if created_at is None else created_at)
        if instance is None:
            result = run(
                step.definitions,
                PARTITIONED_MODEL,
                first,
                last,
                full_refresh=full_refresh,
            )
        else:
            result = _range_run(
                step.definitions, instance, first, last, full_refresh=full_refresh
            )
    relation = relations(made).get((DEPLOY_SCHEMA, PARTITIONED_MODEL))
    rows = None
    if relation is not None:
        ((rows,),) = query(
            made,
            f"select count(*) from {DEPLOY_SCHEMA}.{PARTITIONED_MODEL}",  # noqa: S608
        )
    return PartitionedRun(
        first=first,
        last=last,
        result=result,
        started=started,
        dbt_args=dbt_args_since(made.fixture, before),
        relation=relation,
        rows=rows,
    )
