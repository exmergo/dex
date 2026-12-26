"""Schedule derivation on long chains and large schema files (#1827)."""

from __future__ import annotations

import itertools
import random
from types import SimpleNamespace

import yaml

from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.transform import drafting

from .schedule_helpers import deadline, entry, graph, settings


def _recursive_triggered(models, children, planned):
    """The recursive walk #1814 shipped, kept as the reference answer."""

    memo: dict[str, bool] = {}
    below: dict[str, bool] = {}

    def any_below(name, seen):
        if name in below:
            return below[name]
        result = any(
            child not in seen
            and (on_cron(child, seen | {child}) or any_below(child, seen | {child}))
            for child in sorted(children.get(name, ()))
        )
        below[name] = result
        return result

    def on_cron(name, seen):
        if name in memo:
            return memo[name]
        plan = planned.get(name)
        if plan is not None and plan.trigger == "on_cron":
            result = True
        else:
            result = not any_below(name, seen)
        memo[name] = result
        return result

    return {name: on_cron(name, frozenset({name})) for name in sorted(models)}


def test_a_chain_of_two_thousand_undeclared_models_derives_without_recursion_error():
    names = [f"m{i:04d}" for i in range(2000)]
    models = {name: [] for name in names}
    models[names[-1]] = [deadline()]
    edges = list(itertools.pairwise(names))
    derivation = od.derive(graph(models, edges), settings(), None)
    assert entry(derivation, names[-1]).trigger == "on_cron"
    assert {entry(derivation, n).trigger for n in names[:-1]} == {"downstream"}


def test_the_iterative_walk_gives_the_recursive_answer_on_small_graphs_and_cycles():
    rng = random.Random(1827)  # noqa: S311 - a seeded graph generator
    for _ in range(300):
        names = [f"n{i}" for i in range(rng.randint(1, 9))]
        children: dict[str, set[str]] = {}
        for _edge in range(rng.randint(0, 14)):
            parent, child = rng.choice(names), rng.choice(names)
            if parent != child:
                children.setdefault(parent, set()).add(child)
        frozen = {k: frozenset(v) for k, v in children.items()}
        planned = {
            name: SimpleNamespace(trigger=rng.choice(["on_cron", None]))
            if rng.random() < 0.4
            else None
            for name in names
        }
        models = dict.fromkeys(names)
        assert od._triggered(models, frozen, planned) == _recursive_triggered(
            models, frozen, planned
        ), (frozen, planned)


def test_a_schema_file_of_many_models_is_parsed_once_across_their_lookups(
    monkeypatch,
):
    names = [f"model_{i}" for i in range(50)]
    files = {
        "models/schema.yml": yaml.safe_dump(
            {
                "version": 2,
                "models": [
                    {"name": n, "columns": [{"name": "id", "description": n}]}
                    for n in names
                ],
            }
        ),
        "dbt_project.yml": "name: demo\n",
    }
    calls = 0
    real = yaml.safe_load

    def counting(stream):
        nonlocal calls
        calls += 1
        return real(stream)

    monkeypatch.setattr(drafting.yaml, "safe_load", counting)
    first = drafting.read_declared(files, names[0])
    after_first = calls
    rest = [drafting.read_declared(files, n) for n in names[1:]]
    assert calls == after_first
    assert first["columns"]["id"]["description"] == names[0]
    assert [r["columns"]["id"]["description"] for r in rest] == names[1:]


def test_a_rewritten_schema_file_is_read_afresh_and_results_are_private_copies():
    files = {"models/schema.yml": "models:\n  - name: m\n    description: one\n"}
    first = drafting.read_declared(files, "m")
    first["description"] = "edited by the caller"
    assert drafting.read_declared(files, "m")["description"] == "one"
    files["models/schema.yml"] = "models:\n  - name: m\n    description: two\n"
    assert drafting.read_declared(files, "m")["description"] == "two"
    assert drafting.read_declared(files, "missing") == {}
